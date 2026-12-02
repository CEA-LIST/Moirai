//! GV.12 oracle (vault `spec/items/GV.12.md`): `model_node` takes its signing
//! seed from `MOIRAI_GOV_SEED_FILE` in the form the Detune launcher mounts
//! (`gov-mint keygen`: 64 lowercase hex characters, at most one newline; the
//! key is `ReplicaKeypair::from_seed` of the 32 bytes). DT.53's node oracle
//! (`moirai-interp/tests/dt53_seed_l2.rs` and `tests/dt53/free_probe.c` at
//! archive/detune-integration-d300ea1 in repos/moirai-detune) re-pointed to the
//! model store: the genesis is `MOIRAI_GOVERNANCE=signed` with
//! `MOIRAI_GOVERNANCE_GENESIS`, and the node answers to its key's id.
//!
//! One real `model_node` per case on loopback ports the kernel picks, every
//! outcome read from the process (exit code, log, ports report,
//! `GET /api/health`) and, for the wipe cases, from an LD_PRELOAD probe that
//! reads every heap block the process hands back to glibc.
//!
//! ```bash
//! nice -n 10 cargo build -j 2 -p moirai-interp --features network --example model_node
//! nice -n 10 cargo test -j 2 -p moirai-interp --features network --test gv12_seed_file -- --test-threads=1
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

use moirai_governance::{GenesisCertificate, Policy, ReplicaKeypair};
use serde_json::Value;

/// The node's seed in every case: a test seed, nobody's key.
const SEED_HEX: &str = "fca3fd39e7231e18139a9b54fb3cb4cba0c6704891de24b67f4c8e1c200a53a2";
/// The phrase of the `MOIRAI_GOV_SEED` cases (a test phrase).
const PHRASE: &str = "gv12-phrase";
/// How long a refusing node has to exit, and a starting one to report ports.
const LIMIT: Duration = Duration::from_secs(20);
/// The frees the probe must have inspected for its silence to count.
const MIN_FREES: u64 = 32;

fn harness_error(context: &str, detail: impl std::fmt::Display) -> ! {
    println!("GV.12 HARNESS ERROR {context}: {detail}");
    panic!("GV.12 harness error in {context}: {detail}");
}

fn mtime(path: &Path) -> SystemTime {
    fs::metadata(path)
        .and_then(|m| m.modified())
        .unwrap_or_else(|e| harness_error("mtime", format!("{}: {e}", path.display())))
}

/// `model_node`: `MOIRAI_E2E_INTERP_NODE_BIN`, or the one this target builds,
/// refused when it is older than the sources the claim is about.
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
        .join("gv12")
        .join(format!("{case}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap_or_else(|e| harness_error("scratch", e));
    dir
}

/// The probe, compiled once per run from `tests/gv12/free_probe.c`.
fn probe_library() -> &'static Path {
    static BUILT: OnceLock<PathBuf> = OnceLock::new();
    BUILT.get_or_init(|| {
        let source = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/gv12/free_probe.c");
        let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("gv12");
        fs::create_dir_all(&dir).unwrap_or_else(|e| harness_error("probe", e));
        let out = dir.join(format!("libgv12probe-{}.so", std::process::id()));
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

/// The 32 bytes `SEED_HEX` writes, decoded here, not by the code under test.
fn seed_bytes() -> [u8; 32] {
    let mut out = [0u8; 32];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&SEED_HEX[2 * i..2 * i + 2], 16).expect("the test seed is hex");
    }
    out
}

fn file_key() -> ReplicaKeypair {
    ReplicaKeypair::from_seed(&seed_bytes())
}

/// The id the seed file's key answers to.
fn principal() -> String {
    file_key().public().display_id()
}

/// A signed genesis founded by the seed file's key, written where the node reads it.
fn genesis_file(dir: &Path) -> PathBuf {
    let genesis = GenesisCertificate::create(&file_key(), "gv12", Policy::default());
    let path = dir.join("genesis.json");
    fs::write(
        &path,
        serde_json::to_string(genesis.signed()).expect("a genesis serializes"),
    )
    .unwrap_or_else(|e| harness_error("genesis", e));
    path
}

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
fn run_node(dir: &Path, replica_id: &str, env: &[(&str, String)]) -> Ran {
    let ports = dir.join("ports.json");
    let log_path = dir.join("node.log");
    let out = fs::File::create(&log_path).unwrap_or_else(|e| harness_error("log", e));
    let err = out.try_clone().unwrap_or_else(|e| harness_error("log", e));
    let mut child = Command::new(model_node())
        .env_clear()
        .current_dir(dir)
        .env("REPLICA_ID", replica_id)
        .env("MOIRAI_TRANSPORT", "tcp")
        .env("HOSTNAME", "127.0.0.1")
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
        "GV.12 CHECK {id} {} {detail}",
        if ok { "PASS" } else { "FAIL" }
    );
    assert!(ok, "GV.12 {id}: {detail}");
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

fn s(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

/// No 16-character quarter of the seed's text anywhere in the output.
fn free_of_seed(log: &str) -> bool {
    SEED_HEX
        .as_bytes()
        .chunks(16)
        .all(|q| !log.contains(std::str::from_utf8(q).unwrap()))
}

/// Exit non-zero within `LIMIT`, one output line holding every word of
/// `words` (`MOIRAI_GOV_SEED` counted only where it is not the start of
/// `MOIRAI_GOV_SEED_FILE`), and no quarter of the seed's text in the output.
fn refuses(id: &str, dir: &Path, replica_id: &str, env: &[(&str, String)], words: &[&str]) {
    let ran = run_node(dir, replica_id, env);
    let exited = matches!(ran.outcome, Outcome::Exited(Some(code)) if code != 0);
    let named = ran.log.lines().any(|line| {
        let bare = line.replace("MOIRAI_GOV_SEED_FILE", "");
        words.iter().all(|w| match *w {
            "MOIRAI_GOV_SEED" => bare.contains(w),
            w => line.contains(w),
        })
    });
    let clean = free_of_seed(&ran.log);
    check(
        id,
        exited && named && clean,
        format!(
            "outcome {:?}; one line names {words:?}: {named}; output free of the seed's text: {clean}; log: {}",
            ran.outcome,
            tail(&ran.log)
        ),
    );
    let _ = fs::remove_dir_all(dir);
}

/// Starts, reports `want` as its id, answers `/api/health`.
fn starts(id: &str, dir: &Path, want: &str, env: &[(&str, String)]) {
    let ran = run_node(dir, want, env);
    let ok = matches!(&ran.outcome, Outcome::Started(r, true) if r["replica_id"] == want);
    let clean = free_of_seed(&ran.log);
    check(
        id,
        ok && clean,
        format!(
            "outcome {:?}; output free of the seed's text: {clean}; log: {}",
            ran.outcome,
            tail(&ran.log)
        ),
    );
    let _ = fs::remove_dir_all(dir);
}

fn signed(dir: &Path, seed: Option<&Path>) -> Vec<(&'static str, String)> {
    let mut env = vec![
        ("MOIRAI_GOVERNANCE", "signed".to_owned()),
        ("MOIRAI_GOVERNANCE_GENESIS", s(&genesis_file(dir))),
    ];
    if let Some(seed) = seed {
        env.push(("MOIRAI_GOV_SEED_FILE", s(seed)));
    }
    env
}

// -----------------------------------------------------------------------------
// Accepted: the launcher's form, under signed
// -----------------------------------------------------------------------------

#[test]
fn gv12_seed_file_with_newline_starts_as_its_key() {
    let dir = scratch("accept-newline");
    let seed = seed_file(&dir, format!("{SEED_HEX}\n").as_bytes());
    starts(
        "ACCEPT-NEWLINE",
        &dir,
        &principal(),
        &signed(&dir, Some(&seed)),
    );
}

#[test]
fn gv12_seed_file_without_newline_starts_as_its_key() {
    let dir = scratch("accept-bare");
    let seed = seed_file(&dir, SEED_HEX.as_bytes());
    starts(
        "ACCEPT-BARE",
        &dir,
        &principal(),
        &signed(&dir, Some(&seed)),
    );
}

// -----------------------------------------------------------------------------
// Refused: both variables, a missing, unreadable or malformed file, off
// -----------------------------------------------------------------------------

#[test]
fn gv12_seed_and_seed_file_both_set_refuse() {
    let dir = scratch("both");
    let seed = seed_file(&dir, format!("{SEED_HEX}\n").as_bytes());
    let mut env = signed(&dir, Some(&seed));
    env.push(("MOIRAI_GOV_SEED", PHRASE.to_owned()));
    refuses(
        "BOTH-SET",
        &dir,
        &principal(),
        &env,
        &["MOIRAI_GOV_SEED_FILE", "MOIRAI_GOV_SEED"],
    );
}

#[test]
fn gv12_missing_seed_file_refuses_naming_it() {
    let dir = scratch("missing");
    let seed = dir.join("no-such.seed");
    let path = s(&seed);
    refuses(
        "MISSING",
        &dir,
        &principal(),
        &signed(&dir, Some(&seed)),
        &["MOIRAI_GOV_SEED_FILE", &path],
    );
}

#[test]
fn gv12_unreadable_seed_file_refuses_naming_it() {
    let dir = scratch("unreadable");
    let seed = dir.join("a-directory.seed");
    fs::create_dir_all(&seed).unwrap_or_else(|e| harness_error("seed dir", e));
    let path = s(&seed);
    refuses(
        "UNREADABLE",
        &dir,
        &principal(),
        &signed(&dir, Some(&seed)),
        &["MOIRAI_GOV_SEED_FILE", &path],
    );
}

fn malformed(id: &str, case: &str, content: &[u8]) {
    let dir = scratch(case);
    let seed = seed_file(&dir, content);
    let path = s(&seed);
    refuses(
        id,
        &dir,
        &principal(),
        &signed(&dir, Some(&seed)),
        &["MOIRAI_GOV_SEED_FILE", &path],
    );
}

#[test]
fn gv12_malformed_seed_files_refuse_naming_them() {
    malformed("MALFORMED-SHORT", "short", &SEED_HEX.as_bytes()[..63]);
    malformed(
        "MALFORMED-UPPER",
        "upper",
        SEED_HEX.to_uppercase().as_bytes(),
    );
    malformed(
        "MALFORMED-TWO-NEWLINES",
        "two-newlines",
        format!("{SEED_HEX}\n\n").as_bytes(),
    );
    malformed(
        "MALFORMED-PHRASE",
        "phrase",
        format!("{PHRASE}\n").as_bytes(),
    );
    let mut non_utf8 = SEED_HEX.as_bytes().to_vec();
    non_utf8.extend_from_slice(&[0xff, b'\n']);
    malformed("MALFORMED-NON-UTF8", "non-utf8", &non_utf8);
}

/// Off holds no genesis: a seed file there is a configuration error (DT.53's
/// seed file without a genesis), not a key silently left unused.
#[test]
fn gv12_seed_file_while_off_refuses() {
    let dir = scratch("off");
    let seed = seed_file(&dir, format!("{SEED_HEX}\n").as_bytes());
    refuses(
        "OFF",
        &dir,
        "gv12-off",
        &[("MOIRAI_GOV_SEED_FILE", s(&seed))],
        &["MOIRAI_GOV_SEED_FILE"],
    );
}

// -----------------------------------------------------------------------------
// Unchanged: off without the file, MOIRAI_GOV_SEED alone
// -----------------------------------------------------------------------------

#[test]
fn gv12_empty_seed_file_var_while_off_starts_ungoverned() {
    let dir = scratch("off-empty");
    starts(
        "OFF-EMPTY",
        &dir,
        "gv12-off",
        &[("MOIRAI_GOV_SEED_FILE", String::new())],
    );
}

#[test]
fn gv12_seed_phrase_alone_still_starts_signed() {
    let dir = scratch("phrase");
    let genesis = GenesisCertificate::create(
        &ReplicaKeypair::from_phrase(PHRASE),
        "gv12",
        Policy::default(),
    );
    let path = dir.join("genesis.json");
    fs::write(
        &path,
        serde_json::to_string(genesis.signed()).expect("a genesis serializes"),
    )
    .unwrap_or_else(|e| harness_error("genesis", e));
    let id = ReplicaKeypair::from_phrase(PHRASE).public().display_id();
    starts(
        "PHRASE-ALONE",
        &dir,
        &id,
        &[
            ("MOIRAI_GOVERNANCE", "signed".to_owned()),
            ("MOIRAI_GOVERNANCE_GENESIS", s(&path)),
            ("MOIRAI_GOV_SEED", PHRASE.to_owned()),
        ],
    );
}

// -----------------------------------------------------------------------------
// The wipe: the file's text and the bytes it decodes to, after the node read it
// -----------------------------------------------------------------------------

struct Probe {
    loaded: bool,
    frees: u64,
    exit_line: Option<String>,
    text_hits: Vec<String>,
    raw_hits: Vec<String>,
}

fn read_probe(path: &Path) -> Probe {
    let text = fs::read_to_string(path).unwrap_or_default();
    let lines: Vec<&str> = text.lines().collect();
    let hits = |kind: &str| {
        lines
            .iter()
            .filter(|l| l.starts_with(kind))
            .map(|l| l.to_string())
            .collect()
    };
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
        text_hits: hits("HIT text"),
        raw_hits: hits("HIT raw"),
    }
}

/// A signed node on a seed file holding `content`, under the probe: it starts
/// as the file's key (`starts`) or refuses naming `MOIRAI_GOV_SEED_FILE`, and
/// no block it hands back to glibc still holds a quarter of the text or of
/// the 32 bytes it decodes to.
fn wiped(id: &str, case: &str, content: &[u8], starts: bool) {
    let dir = scratch(case);
    let seed = seed_file(&dir, content);
    let pattern = dir.join("probe.pattern");
    fs::write(&pattern, SEED_HEX).unwrap_or_else(|e| harness_error("pattern", e));
    let report = dir.join("probe.out");
    let mut env = signed(&dir, Some(&seed));
    env.push(("LD_PRELOAD", s(probe_library())));
    env.push(("GV12_PROBE_PATTERN", s(&pattern)));
    env.push(("GV12_PROBE_OUT", s(&report)));
    let want = principal();
    let ran = run_node(&dir, &want, &env);
    let probe = read_probe(&report);
    let as_expected = if starts {
        matches!(&ran.outcome, Outcome::Started(r, true) if r["replica_id"] == want.as_str())
    } else {
        matches!(ran.outcome, Outcome::Exited(Some(code)) if code != 0)
            && ran.log.contains("MOIRAI_GOV_SEED_FILE")
    };
    let running = probe.loaded && probe.frees >= MIN_FREES;
    let clean = probe.text_hits.is_empty() && probe.raw_hits.is_empty();
    let detail = format!(
        "node {} as expected ({:?}); probe loaded {}, at least {} frees inspected, exit line {:?}; {} text hit(s) {:?}, {} raw hit(s) {:?}; log: {}",
        if starts {
            "started"
        } else {
            "refused naming MOIRAI_GOV_SEED_FILE"
        },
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
fn gv12_wipe_accepted_seed() {
    wiped(
        "WIPE-ACCEPTED",
        "wipe-accepted",
        format!("{SEED_HEX}\n").as_bytes(),
        true,
    );
}

#[test]
fn gv12_wipe_malformed_seed() {
    wiped(
        "WIPE-MALFORMED",
        "wipe-malformed",
        format!("{SEED_HEX}\n\n").as_bytes(),
        false,
    );
}

#[test]
fn gv12_wipe_non_utf8_seed() {
    let mut content = SEED_HEX.as_bytes().to_vec();
    content.extend_from_slice(&[0xff, b'\n']);
    wiped("WIPE-NON-UTF8", "wipe-non-utf8", &content, false);
}
