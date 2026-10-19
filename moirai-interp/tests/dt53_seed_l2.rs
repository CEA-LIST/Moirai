//! DT.53 oracle, the node half (vault `spec/items/DT.53.md`, claims 1 and 2):
//! one real `model_node` process per case, on loopback ports the kernel
//! picks, every outcome read from the process (exit code, log, ports report,
//! `GET /api/health`) and, for claim 2, from an LD_PRELOAD probe
//! (`tests/dt53/free_probe.c`) that reads every heap block the process hands
//! back to glibc.
//!
//! Claim 1, a seed file and no genesis:
//! - `dt53_seed_file_without_genesis_refuses`: `MOIRAI_GOV_SEED_FILE` names a
//!   valid seed file and `GOV_GENESIS` is unset; `..._blank_genesis_...`: it
//!   is `""`, as Compose passes an unset variable; `..._missing_seed_file_...`:
//!   the file does not exist. Each exits non-zero within 20 s, its output
//!   names `GOV_GENESIS` and never the seed's text, and it never reports
//!   ports (it did not start).
//! - Unchanged: `dt53_neither_starts_ungoverned` and
//!   `dt53_empty_seed_file_var_starts_ungoverned` (`MOIRAI_GOV_SEED_FILE=""`)
//!   start under their `REPLICA_ID` and answer `/api/health`;
//!   `dt53_seed_file_and_genesis_start_governed` starts as the seed's
//!   principal.
//!
//! Claim 2, the seed file's text after the node read it, with a genesis:
//! - `dt53_wipe_accepted_seed`: a valid seed file; the node starts governed.
//! - `dt53_wipe_malformed_seed`: the 64 characters and two newlines; refused.
//! - `dt53_wipe_non_utf8_seed`: the 64 characters, a 0xff byte and a newline;
//!   refused.
//!   In each, no block handed back to glibc (free, or a realloc that moves)
//!   still holds a 16-character quarter of the text (`HIT text`) or an 8-byte
//!   quarter of the bytes it decodes to (`HIT raw`), and the probe was seen
//!   running (`LOADED`, and at least `MIN_FREES` frees inspected by its
//!   `TICK` or `EXIT` line).
//!
//! ```bash
//! nice -n 10 cargo build -j 2 -p moirai-interp --features network --example model_node
//! nice -n 10 cargo test -j 2 -p moirai-interp --features network --test dt53_seed_l2 -- --test-threads=1
//! ```
#![cfg(feature = "network")]

use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::OnceLock,
    thread,
    time::{Duration, Instant, SystemTime},
};

use moirai_network::governance::{GenesisCertificate, Policy, ReplicaKeypair};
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
    println!("DT.53 HARNESS ERROR {context}: {detail}");
    panic!("DT.53 harness error in {context}: {detail}");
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
        .join("dt53")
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
                format!("cc exited {:?}: {}", ran.status, String::from_utf8_lossy(&ran.stderr)),
            );
        }
        out
    })
}

fn genesis_json() -> String {
    let founder = ReplicaKeypair::from_seed(&[0x53; 32]);
    let genesis = GenesisCertificate::create(&founder, "dt53", Policy::default());
    serde_json::to_string(genesis.signed()).expect("a genesis serializes")
}

fn principal() -> String {
    ReplicaKeypair::from_seed_hex(SEED_HEX)
        .expect("the test seed is 64 lowercase hex characters")
        .public()
        .display_id()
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
        .envs(env.iter().map(|(k, v)| (*k, v.as_str())))
        .stdin(Stdio::null())
        .stdout(Stdio::from(out))
        .stderr(Stdio::from(err))
        .spawn()
        .unwrap_or_else(|e| harness_error("spawn", e));
    let pid = u64::from(child.id());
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
    Ran { outcome, log }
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
    println!(
        "DT.53 CHECK {id} {} {detail}",
        if ok { "PASS" } else { "FAIL" }
    );
    assert!(ok, "DT.53 {id}: {detail}");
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
/// `LIMIT`, name `GOV_GENESIS`, never print the seed's text.
fn refuses(id: &str, env: &[(&str, String)], dir: &Path) {
    let ran = run_node(dir, env);
    let exited_non_zero = matches!(ran.outcome, Outcome::Exited(Some(code)) if code != 0);
    let names_genesis = ran.log.contains("GOV_GENESIS");
    let no_seed = !ran.log.contains(SEED_HEX);
    check(
        id,
        exited_non_zero && names_genesis && no_seed,
        format!(
            "outcome {:?}; output names GOV_GENESIS: {names_genesis}; output free of the seed's text: {no_seed}; log: {}",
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
            ("GOV_GENESIS", String::new()),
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
    check(
        id,
        ok,
        format!("outcome {:?}; log: {}", ran.outcome, tail(&ran.log)),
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
            ("GOV_GENESIS", String::new()),
        ],
        &dir,
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn dt53_seed_file_and_genesis_start_governed() {
    let dir = scratch("both");
    let seed = seed_file(&dir, format!("{SEED_HEX}\n").as_bytes());
    let ran = run_node(
        &dir,
        &[
            ("MOIRAI_GOV_SEED_FILE", path_string(&seed)),
            ("GOV_GENESIS", genesis_json()),
        ],
    );
    let want = principal();
    let ok = match &ran.outcome {
        Outcome::Started(report, healthy) => *healthy && report["replica_id"] == want.as_str(),
        _ => false,
    };
    check(
        "BOTH",
        ok,
        format!(
            "outcome {:?}; principal {want}; log: {}",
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
    let ran = run_node(
        &dir,
        &[
            ("MOIRAI_GOV_SEED_FILE", path_string(&seed)),
            ("GOV_GENESIS", genesis_json()),
            ("LD_PRELOAD", path_string(probe_library())),
            ("DT53_PROBE_PATTERN", path_string(&pattern)),
            ("DT53_PROBE_OUT", path_string(&report)),
        ],
    );
    let probe = read_probe(&report);
    let as_expected = if starts {
        let want = principal();
        matches!(&ran.outcome, Outcome::Started(r, true) if r["replica_id"] == want.as_str())
    } else {
        matches!(ran.outcome, Outcome::Exited(Some(code)) if code != 0)
    };
    let running = probe.loaded && probe.frees >= MIN_FREES;
    let clean = probe.text_hits.is_empty() && probe.raw_hits.is_empty();
    let detail = format!(
        "node {} as expected ({:?}); probe loaded {}, at least {} frees inspected, exit line {:?}; {} text hit(s) {:?}, {} raw hit(s) {:?}; log: {}",
        if starts { "started governed" } else { "refused" },
        ran.outcome,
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
