//! NW.18, P3: DT.53's node cases (`dt53_seed_l2.rs@08b6791`) on a row's
//! transport (vault `spec/items/NW.18.md`, section 5). The nine cases below
//! are DT.53's, copied line for line, with the row's transport given
//! explicitly (DT.53 clears the child's environment, `dt53_seed_l2.rs:180-196`,
//! so an inherited `MOIRAI_TRANSPORT` never reaches it) and two additions on
//! a row that has them: every node that starts is witnessed while it runs
//! (`Row::witness`: on Zenoh its token at the port it reported, under the id
//! it reported, the principal when governed), and every refusal must come
//! before any transport session opens (`Row::refused_before_session`: on
//! Zenoh, no `Zenoh transport in session` line in its output, the line
//! `ZenohTransport::open` prints, `zenoh_transport.rs:298-302@9d1485f`). The
//! refusal cases are registered apart from the started ones (spec section
//! 5). Every other condition is DT.53's. Checks print under the row's prefix.
//!
//! DT.171: re-pointed to the model store's node (GV.12). A seed file is taken
//! under `MOIRAI_GOVERNANCE=signed` with `MOIRAI_GOVERNANCE_GENESIS` (a genesis
//! file) where D took it with `GOV_GENESIS` (the genesis text); a seed file with
//! governance off is refused naming `MOIRAI_GOV_SEED_FILE` and `MOIRAI_GOVERNANCE`
//! (GV.12's Q.7 case) where D named `GOV_GENESIS`; and a signed node is started
//! with `REPLICA_ID` its key's id, which the model store requires, where D
//! replaced a display name by the principal. Each case still reads the reported
//! id as the seed file's principal.
#![allow(dead_code)]

use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::OnceLock,
    thread,
    time::{Duration, Instant, SystemTime},
};

use moirai_governance::{GenesisCertificate, Policy, ReplicaKeypair};
use serde_json::Value;

/// The node's seed in every case: a test seed, nobody's key.
const SEED_HEX: &str = "ac0b46f441098e59b25e5fec02a0019f19560a29b62b15247ad3a8b7b30e418b";
const REPLICA_ID: &str = "dt53-node";
/// How long a refusing node has to exit, and a starting one to report ports.
const LIMIT: Duration = Duration::from_secs(20);
/// The frees the probe must have inspected for its silence to count: a
/// refusing node frees about 68 blocks before it exits (the red proof).
const MIN_FREES: u64 = 32;

// -----------------------------------------------------------------------------
// Binaries and scratch
// -----------------------------------------------------------------------------

fn harness_error(context: &str, detail: impl std::fmt::Display) -> ! {
    let p = crate::row().prefix();
    println!("{p} HARNESS ERROR {context}: {detail}");
    panic!("{p} harness error in {context}: {detail}");
}

fn mtime(path: &Path) -> SystemTime {
    fs::metadata(path)
        .and_then(|m| m.modified())
        .unwrap_or_else(|e| harness_error("mtime", format!("{}: {e}", path.display())))
}

/// `model_node`: `MOIRAI_E2E_INTERP_NODE_BIN`, or the one this tree builds,
/// refused when it is older than the two sources the claim is about.
fn model_node() -> PathBuf {
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let path = match std::env::var("MOIRAI_E2E_INTERP_NODE_BIN") {
        Ok(raw) => PathBuf::from(raw),
        Err(_) => std::env::var("CARGO_TARGET_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| manifest.join("../target"))
            .join("debug/examples/model_node"),
    };
    if !path.is_file() {
        harness_error(
            "model_node",
            format!(
                "no binary at {}; build it first (cargo build -p moirai-interp --features network --example model_node)",
                path.display()
            ),
        );
    }
    let built = mtime(&path);
    for source in [
        manifest.join("examples/model_node.rs"),
        manifest.join("../moirai-governance/src/key.rs"),
    ] {
        if mtime(&source) > built {
            harness_error(
                "model_node",
                format!(
                    "{} is older than {}; rebuild it",
                    path.display(),
                    source.display()
                ),
            );
        }
    }
    path
}

/// A fresh scratch directory for one case, under this target's tmp.
fn scratch(case: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("nw18-dt53-{}", crate::row().name()))
        .join(format!("{case}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap_or_else(|e| harness_error("scratch", e));
    dir
}

/// The probe, compiled once per run from `tests/dt53/free_probe.c`.
fn probe_library() -> &'static Path {
    static BUILT: OnceLock<PathBuf> = OnceLock::new();
    BUILT.get_or_init(|| {
        let source = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/dt53/free_probe.c");
        let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("dt53");
        fs::create_dir_all(&dir).unwrap_or_else(|e| harness_error("probe", e));
        let out = dir.join(format!("libdt53probe-{}.so", std::process::id()));
        let ran = Command::new("cc")
            .args(["-shared", "-fPIC", "-O1", "-o"])
            .arg(&out)
            .arg(&source)
            .output()
            .unwrap_or_else(|e| harness_error("probe", format!("cc: {e}")));
        if !ran.status.success() {
            harness_error(
                "probe",
                format!(
                    "cc exited {:?}: {}",
                    ran.status,
                    String::from_utf8_lossy(&ran.stderr)
                ),
            );
        }
        out
    })
}

/// A signed genesis in `dir`, as `MOIRAI_GOVERNANCE_GENESIS` names it.
fn genesis_file(dir: &Path) -> String {
    let founder = ReplicaKeypair::from_seed(&[0x53; 32]);
    let genesis = GenesisCertificate::create(&founder, "dt53", Policy::default());
    let path = dir.join("genesis.json");
    let text = serde_json::to_string(genesis.signed()).expect("a genesis serializes");
    fs::write(&path, text).unwrap_or_else(|e| harness_error("genesis", e));
    path_string(&path)
}

fn principal() -> String {
    let mut seed = [0u8; 32];
    for (i, byte) in seed.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&SEED_HEX[2 * i..2 * i + 2], 16)
            .expect("the test seed is 64 lowercase hex characters");
    }
    ReplicaKeypair::from_seed(&seed).public().display_id()
}

/// The governed configuration of a node on a seed file: signed, the genesis,
/// and `REPLICA_ID` the seed's principal.
fn governed(dir: &Path, seed: &Path) -> Vec<(&'static str, String)> {
    vec![
        ("MOIRAI_GOV_SEED_FILE", path_string(seed)),
        ("MOIRAI_GOVERNANCE", "signed".into()),
        ("MOIRAI_GOVERNANCE_GENESIS", genesis_file(dir)),
        ("REPLICA_ID", principal()),
    ]
}

// -----------------------------------------------------------------------------
// One node
// -----------------------------------------------------------------------------

/// What one `model_node` did within `LIMIT`.
#[derive(Debug)]
enum Outcome {
    /// Exited by itself, with this code (`None`: by a signal).
    Exited(Option<i32>),
    /// Reported its ports: the report, and whether `/api/health` answered 200.
    Started(Value, bool),
    /// Neither, within `LIMIT`.
    Hung,
}

struct Ran {
    outcome: Outcome,
    log: String,
    /// NW.18: on Zenoh, the witness of a node that started, taken while it
    /// runs (its token at the port it reported, under the id it reported).
    witness: Option<Result<String, String>>,
}

/// Start `model_node` from an empty environment plus `env`, wait for it to
/// exit or to report its ports, then stop it.
fn run_node(dir: &Path, env: &[(&str, String)]) -> Ran {
    let ports = dir.join("ports.json");
    let log_path = dir.join("node.log");
    let out = fs::File::create(&log_path).unwrap_or_else(|e| harness_error("log", e));
    let err = out.try_clone().unwrap_or_else(|e| harness_error("log", e));
    let mut child = Command::new(model_node())
        .env_clear()
        .current_dir(dir)
        .env("REPLICA_ID", REPLICA_ID)
        .env("LISTEN_PORT", "0")
        .env("HTTP_PORT", "0")
        .env("HTTP_BIND_ADDR", "127.0.0.1")
        .env("PORTS_FILE", &ports)
        .env("RUST_BACKTRACE", "0")
        // NW.18: the row's transport, given explicitly (the environment is
        // cleared above, so nothing reaches the node unless named here).
        .envs(crate::row().env())
        .envs(env.iter().map(|(k, v)| (*k, v.as_str())))
        .stdin(Stdio::null())
        .stdout(Stdio::from(out))
        .stderr(Stdio::from(err))
        .spawn()
        .unwrap_or_else(|e| harness_error("spawn", e));
    let pid = u64::from(child.id());
    let mut witness = None;
    let deadline = Instant::now() + LIMIT;
    let outcome = loop {
        if let Some(status) = child
            .try_wait()
            .unwrap_or_else(|e| harness_error("wait", e))
        {
            break Outcome::Exited(status.code());
        }
        let report = fs::read_to_string(&ports)
            .ok()
            .and_then(|t| serde_json::from_str::<Value>(&t).ok())
            .filter(|v| v["pid"].as_u64() == Some(pid));
        if let Some(report) = report {
            let healthy = report["http_port"]
                .as_u64()
                .is_some_and(|port| health(port, Duration::from_secs(10)));
            witness = Some(crate::row().witness(&report));
            break Outcome::Started(report, healthy);
        }
        if Instant::now() > deadline {
            break Outcome::Hung;
        }
        thread::sleep(Duration::from_millis(50));
    };
    let _ = child.kill();
    let _ = child.wait();
    let log = fs::read_to_string(&log_path).unwrap_or_default();
    Ran {
        outcome,
        log,
        witness,
    }
}

fn health(port: u64, limit: Duration) -> bool {
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap_or_else(|e| harness_error("http client", e));
    let url = format!("http://127.0.0.1:{port}/api/health");
    let deadline = Instant::now() + limit;
    loop {
        if client
            .get(&url)
            .send()
            .is_ok_and(|r| r.status().as_u16() == 200)
        {
            return true;
        }
        if Instant::now() > deadline {
            return false;
        }
        thread::sleep(Duration::from_millis(100));
    }
}

fn check(id: &str, ok: bool, detail: impl std::fmt::Display) {
    let p = crate::row().prefix();
    println!(
        "{p} CHECK {id} {} {detail}",
        if ok { "PASS" } else { "FAIL" }
    );
    assert!(ok, "{p} {id}: {detail}");
}

fn tail(log: &str) -> String {
    let lines: Vec<&str> = log.lines().collect();
    lines[lines.len().saturating_sub(6)..].join(" | ")
}

fn seed_file(dir: &Path, bytes: &[u8]) -> PathBuf {
    let path = dir.join("node.seed");
    fs::write(&path, bytes).unwrap_or_else(|e| harness_error("seed file", e));
    path
}

fn path_string(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

// -----------------------------------------------------------------------------
// Claim 1: a seed file without a genesis
// -----------------------------------------------------------------------------

/// A node configured with `env` must refuse to start: exit non-zero within
/// `LIMIT`, name `MOIRAI_GOV_SEED_FILE` and governance off, never print the seed's text.
fn refuses(id: &str, env: &[(&str, String)], dir: &Path) {
    let ran = run_node(dir, env);
    let exited_non_zero = matches!(ran.outcome, Outcome::Exited(Some(code)) if code != 0);
    let names_genesis =
        ran.log.contains("MOIRAI_GOV_SEED_FILE") && ran.log.contains("MOIRAI_GOVERNANCE is off");
    let no_seed = !ran.log.contains(SEED_HEX);
    // NW.18: a refusal comes before any transport session opens.
    let no_session = crate::row().refused_before_session(&ran.log);
    check(
        id,
        exited_non_zero && names_genesis && no_seed && no_session,
        format!(
            "outcome {:?}; output names MOIRAI_GOV_SEED_FILE and MOIRAI_GOVERNANCE is off: {names_genesis}; output free of the seed's text: {no_seed}; no session opened: {no_session}; log: {}",
            ran.outcome,
            tail(&ran.log)
        ),
    );
}

#[test]
fn dt53_seed_file_without_genesis_refuses() {
    let dir = scratch("seed-no-genesis");
    let seed = seed_file(&dir, format!("{SEED_HEX}\n").as_bytes());
    refuses(
        "SEED-NO-GENESIS",
        &[("MOIRAI_GOV_SEED_FILE", path_string(&seed))],
        &dir,
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn dt53_seed_file_with_blank_genesis_refuses() {
    let dir = scratch("seed-blank-genesis");
    let seed = seed_file(&dir, format!("{SEED_HEX}\n").as_bytes());
    refuses(
        "SEED-BLANK-GENESIS",
        &[
            ("MOIRAI_GOV_SEED_FILE", path_string(&seed)),
            ("MOIRAI_GOVERNANCE_GENESIS", String::new()),
        ],
        &dir,
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn dt53_missing_seed_file_without_genesis_refuses() {
    let dir = scratch("missing-seed-no-genesis");
    refuses(
        "MISSING-SEED-NO-GENESIS",
        &[(
            "MOIRAI_GOV_SEED_FILE",
            path_string(&dir.join("no-such.seed")),
        )],
        &dir,
    );
    let _ = fs::remove_dir_all(&dir);
}

/// A node configured with `env` starts ungoverned, under `REPLICA_ID`.
fn starts_ungoverned(id: &str, env: &[(&str, String)], dir: &Path) {
    let ran = run_node(dir, env);
    let ok = match &ran.outcome {
        Outcome::Started(report, healthy) => *healthy && report["replica_id"] == REPLICA_ID,
        _ => false,
    };
    let witnessed = crate::row().witnessed(&ran.witness, REPLICA_ID);
    check(
        id,
        ok && witnessed.is_ok(),
        format!(
            "outcome {:?}; witness {witnessed:?}; log: {}",
            ran.outcome,
            tail(&ran.log)
        ),
    );
}

#[test]
fn dt53_neither_starts_ungoverned() {
    let dir = scratch("neither");
    starts_ungoverned("NEITHER", &[], &dir);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn dt53_empty_seed_file_var_starts_ungoverned() {
    let dir = scratch("empty-seed-var");
    starts_ungoverned(
        "EMPTY-SEED-VAR",
        &[
            ("MOIRAI_GOV_SEED_FILE", String::new()),
            ("MOIRAI_GOVERNANCE_GENESIS", String::new()),
        ],
        &dir,
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn dt53_seed_file_and_genesis_start_governed() {
    let dir = scratch("both");
    let seed = seed_file(&dir, format!("{SEED_HEX}\n").as_bytes());
    let ran = run_node(&dir, &governed(&dir, &seed));
    let want = principal();
    let ok = match &ran.outcome {
        Outcome::Started(report, healthy) => *healthy && report["replica_id"] == want.as_str(),
        _ => false,
    };
    let witnessed = crate::row().witnessed(&ran.witness, &want);
    check(
        "BOTH",
        ok && witnessed.is_ok(),
        format!(
            "outcome {:?}; principal {want}; witness {witnessed:?}; log: {}",
            ran.outcome,
            tail(&ran.log)
        ),
    );
    let _ = fs::remove_dir_all(&dir);
}

// -----------------------------------------------------------------------------
// Claim 2: the seed file's text, after the node read it
// -----------------------------------------------------------------------------

/// What the probe reported for one process.
struct Probe {
    loaded: bool,
    /// The most frees inspected, by the last `TICK` or the `EXIT` line.
    frees: u64,
    exit_line: Option<String>,
    text_hits: Vec<String>,
    raw_hits: Vec<String>,
}

fn read_probe(path: &Path) -> Probe {
    let text = fs::read_to_string(path).unwrap_or_default();
    let lines: Vec<&str> = text.lines().collect();
    Probe {
        loaded: lines.iter().any(|l| *l == "LOADED text=64 raw=32"),
        frees: lines
            .iter()
            .filter_map(|l| {
                l.strip_prefix("TICK ").or_else(|| {
                    l.strip_prefix("EXIT frees=")
                        .and_then(|rest| rest.split_whitespace().next())
                })
            })
            .filter_map(|n| n.trim().parse::<u64>().ok())
            .max()
            .unwrap_or(0),
        exit_line: lines
            .iter()
            .find(|l| l.starts_with("EXIT "))
            .map(|l| l.to_string()),
        text_hits: lines
            .iter()
            .filter(|l| l.starts_with("HIT text"))
            .map(|l| l.to_string())
            .collect(),
        raw_hits: lines
            .iter()
            .filter(|l| l.starts_with("HIT raw"))
            .map(|l| l.to_string())
            .collect(),
    }
}

/// Run a governed node on a seed file holding `content` under the probe;
/// `starts` says whether it must start (as the seed's principal) or refuse.
fn wiped(id: &str, case: &str, content: &[u8], starts: bool) {
    let dir = scratch(case);
    let seed = seed_file(&dir, content);
    let pattern = dir.join("probe.pattern");
    fs::write(&pattern, SEED_HEX).unwrap_or_else(|e| harness_error("pattern", e));
    let report = dir.join("probe.out");
    let mut env = governed(&dir, &seed);
    env.extend([
        ("LD_PRELOAD", path_string(probe_library())),
        ("DT53_PROBE_PATTERN", path_string(&pattern)),
        ("DT53_PROBE_OUT", path_string(&report)),
    ]);
    let ran = run_node(&dir, &env);
    let probe = read_probe(&report);
    let as_expected = if starts {
        let want = principal();
        matches!(&ran.outcome, Outcome::Started(r, true) if r["replica_id"] == want.as_str())
            && crate::row().witnessed(&ran.witness, &want).is_ok()
    } else {
        matches!(ran.outcome, Outcome::Exited(Some(code)) if code != 0)
            && crate::row().refused_before_session(&ran.log)
    };
    let running = probe.loaded && probe.frees >= MIN_FREES;
    let clean = probe.text_hits.is_empty() && probe.raw_hits.is_empty();
    let detail = format!(
        "node {} as expected ({:?}; witness {:?}); probe loaded {}, at least {} frees inspected, exit line {:?}; {} text hit(s) {:?}, {} raw hit(s) {:?}; log: {}",
        if starts {
            "started governed"
        } else {
            "refused"
        },
        ran.outcome,
        ran.witness,
        probe.loaded,
        probe.frees,
        probe.exit_line,
        probe.text_hits.len(),
        probe.text_hits.iter().take(3).collect::<Vec<_>>(),
        probe.raw_hits.len(),
        probe.raw_hits.iter().take(3).collect::<Vec<_>>(),
        tail(&ran.log),
    );
    if !running {
        harness_error(id, format!("the probe was not seen running: {detail}"));
    }
    check(id, as_expected && clean, detail);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn dt53_wipe_accepted_seed() {
    wiped(
        "WIPE-ACCEPTED",
        "wipe-accepted",
        format!("{SEED_HEX}\n").as_bytes(),
        true,
    );
}

#[test]
fn dt53_wipe_malformed_seed() {
    wiped(
        "WIPE-MALFORMED",
        "wipe-malformed",
        format!("{SEED_HEX}\n\n").as_bytes(),
        false,
    );
}

#[test]
fn dt53_wipe_non_utf8_seed() {
    let mut content = SEED_HEX.as_bytes().to_vec();
    content.extend_from_slice(&[0xff, b'\n']);
    wiped("WIPE-NON-UTF8", "wipe-non-utf8", &content, false);
}

// -----------------------------------------------------------------------------
// NW.18: the row
// -----------------------------------------------------------------------------

/// What a row runs DT.53's cases on; each target defines `crate::row()`.
pub trait Row: Sync {
    fn name(&self) -> &'static str;
    fn prefix(&self) -> &'static str;
    /// The transport variables every node of the row is given.
    fn env(&self) -> Vec<(String, String)>;
    /// The witness of a started node, taken while it runs, from its report.
    fn witness(&self, report: &Value) -> Result<String, String>;
    /// Whether a witness taken shows the node under `expected`.
    fn witnessed(
        &self,
        witness: &Option<Result<String, String>>,
        expected: &str,
    ) -> Result<String, String>;
    /// Whether a refusing node's output shows no transport session opened.
    fn refused_before_session(&self, log: &str) -> bool;
}

/// The TCP row: DT.53 as it is, `MOIRAI_TRANSPORT` unset.
pub struct TcpRow;

impl Row for TcpRow {
    fn name(&self) -> &'static str {
        "tcp"
    }
    fn prefix(&self) -> &'static str {
        "NW.18 TCP DT.53"
    }
    fn env(&self) -> Vec<(String, String)> {
        // NW.20 pin P-14 (vault spec/items/NW.20.md, section 4): the TCP row
        // of the pair whose Zenoh row names its transport.
        vec![("MOIRAI_TRANSPORT".into(), "tcp".into())]
    }
    fn witness(&self, _report: &Value) -> Result<String, String> {
        Ok("tcp: nothing to witness".into())
    }
    fn witnessed(
        &self,
        _w: &Option<Result<String, String>>,
        _expected: &str,
    ) -> Result<String, String> {
        Ok("tcp".into())
    }
    fn refused_before_session(&self, _log: &str) -> bool {
        true
    }
}

/// The line `ZenohTransport::open` prints once a session is open.
pub const ZENOH_SESSION_LINE: &str = "Zenoh transport in session";
