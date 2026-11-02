//! DT.57 oracle, points 1 and 2 (vault `spec/items/DT.57.md`): the admin
//! seed file `MOIRAI_GOV_ADMIN_SEED_FILE` read at start by `model_node`, one
//! real process per case, on loopback ports the kernel picks, over TCP. Every
//! outcome is read from the process: exit code, output, ports report,
//! `GET /api/health`.
//!
//! Point 1, the variable set and no governance genesis:
//! - NG-unset: a valid private seed file, `GOV_GENESIS` unset.
//! - NG-blank: the same, `GOV_GENESIS=""` (as Compose passes an unset one).
//! - NG-missing: the variable names a file that does not exist, no genesis.
//!   Each must exit non-zero within 20 s, never report ports, and name
//!   `MOIRAI_GOV_ADMIN_SEED_FILE` in its output.
//! - NG-empty (unchanged): `MOIRAI_GOV_ADMIN_SEED_FILE=""` and no genesis
//!   starts ungoverned under `REPLICA_ID`.
//!
//! Point 2, a seed file other users can read, with a genesis:
//! - SG-0640 and SG-0604: exit non-zero within 20 s, no ports, and the output
//!   names the variable, the file's path, the words `private regular file`
//!   and `0600`.
//! - GV-valid (unchanged): the same seed at mode 0600 starts governed.
//!
//! The `-secret` checks: the output carries no spelling of the seed (hex in
//! either case, either half of the hex, standard and URL-safe base64, the
//! byte array). The seed is drawn from `/dev/urandom` per case, written to
//! scratch, never printed.
//!
//! ```bash
//! nice -n 10 cargo build -j 2 -p moirai-interp --features network --example model_node
//! nice -n 10 cargo test -j 2 -p moirai-interp --features network --test dt57_admin_seed_start_l2 -- --test-threads=1 --show-output
//! ```
#![cfg(feature = "network")]

use std::{
    fs,
    io::Read as _,
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant, SystemTime},
};

use base64::Engine as _;
use moirai_network::governance::{GenesisCertificate, Policy, ReplicaKeypair};
use serde_json::Value;

const VAR: &str = "MOIRAI_GOV_ADMIN_SEED_FILE";
const REPLICA_ID: &str = "dt57-node";
/// How long a refusing node has to exit, and a starting one to report ports.
const LIMIT: Duration = Duration::from_secs(20);

// -----------------------------------------------------------------------------
// Harness
// -----------------------------------------------------------------------------

fn harness_error(context: &str, detail: impl std::fmt::Display) -> ! {
    println!("DT.57 HARNESS ERROR {context}: {detail}");
    panic!("DT.57 harness error in {context}: {detail}");
}

/// The checks of one case: each prints one line
/// `DT.57 CHECK <case> <id> PASS|FAIL <detail>`; `finish` fails the test if
/// any failed, after every line is printed.
struct Checks {
    case: &'static str,
    failed: Vec<String>,
    passed: usize,
}

impl Checks {
    fn new(case: &'static str) -> Self {
        Self {
            case,
            failed: Vec::new(),
            passed: 0,
        }
    }

    fn check(&mut self, id: &str, ok: bool, detail: impl std::fmt::Display) {
        println!(
            "DT.57 CHECK {} {id} {} {detail}",
            self.case,
            if ok { "PASS" } else { "FAIL" }
        );
        if ok {
            self.passed += 1;
        } else {
            self.failed.push(id.to_owned());
        }
    }

    fn finish(self) {
        let verdict = if self.failed.is_empty() { "PASS" } else { "FAIL" };
        println!(
            "DT.57 CASE {}: {verdict} ({} passed, failed: {:?})",
            self.case, self.passed, self.failed
        );
        assert!(self.failed.is_empty(), "DT.57 {}: {:?}", self.case, self.failed);
    }
}

fn mtime(path: &Path) -> SystemTime {
    fs::metadata(path)
        .and_then(|m| m.modified())
        .unwrap_or_else(|e| harness_error("mtime", format!("{}: {e}", path.display())))
}

/// `model_node`: `MOIRAI_E2E_INTERP_NODE_BIN`, or the one this target holds,
/// refused when it is older than `model_node.rs`.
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
    let source = manifest.join("examples/model_node.rs");
    if mtime(&source) > mtime(&path) {
        harness_error(
            "model_node",
            format!("{} is older than {}; rebuild it", path.display(), source.display()),
        );
    }
    path
}

/// A fresh scratch directory for one case: under `DT57_SCRATCH` when set,
/// else under this target's tmp.
fn scratch(case: &str) -> PathBuf {
    let root = std::env::var("DT57_SCRATCH")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("dt57"));
    let dir = root.join(format!("{case}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap_or_else(|e| harness_error("scratch", e));
    dir
}

/// 32 fresh bytes from the kernel: this case's seed, nobody's key.
fn fresh_seed() -> [u8; 32] {
    let mut bytes = [0u8; 32];
    fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut bytes))
        .unwrap_or_else(|e| harness_error("seed", e));
    bytes
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Every spelling of `seed` the output is scanned for.
fn spellings(seed: &[u8; 32]) -> Vec<String> {
    let lower = hex(seed);
    let trim = |s: String| s.trim_end_matches('=').to_owned();
    vec![
        lower.to_uppercase(),
        lower[..32].to_owned(),
        lower[32..].to_owned(),
        lower[..32].to_uppercase(),
        lower[32..].to_uppercase(),
        trim(base64::engine::general_purpose::STANDARD.encode(seed)),
        trim(base64::engine::general_purpose::URL_SAFE.encode(seed)),
        format!("{seed:?}"),
        format!("{:?}", seed.to_vec()),
        lower,
    ]
}

/// Which spellings of `seed` `log` carries, by position only, never the text.
fn leaks(log: &str, seed: &[u8; 32]) -> Vec<usize> {
    spellings(seed)
        .iter()
        .enumerate()
        .filter(|(_, s)| log.contains(s.as_str()))
        .map(|(i, _)| i)
        .collect()
}

/// The seed file in `gov-mint keygen`'s form (64 lowercase hex and one
/// newline), at `mode`.
fn seed_file(dir: &Path, seed: &[u8; 32], mode: u32) -> PathBuf {
    let path = dir.join("admin.seed");
    fs::write(&path, format!("{}\n", hex(seed))).unwrap_or_else(|e| harness_error("seed file", e));
    fs::set_permissions(&path, fs::Permissions::from_mode(mode))
        .unwrap_or_else(|e| harness_error("seed file mode", e));
    path
}

/// A genesis founded by the admin key the seed gives.
fn genesis_json(seed: &[u8; 32]) -> String {
    let founder = ReplicaKeypair::from_seed(seed);
    let genesis = GenesisCertificate::create(&founder, "dt57", Policy::default());
    serde_json::to_string(genesis.signed()).unwrap_or_else(|e| harness_error("genesis", e))
}

fn path_string(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

// -----------------------------------------------------------------------------
// One node
// -----------------------------------------------------------------------------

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
/// exit or to report its ports, then stop it (by its own handle).
fn run_node(dir: &Path, env: &[(&str, String)]) -> Ran {
    let ports = dir.join("ports.json");
    let log_path = dir.join("node.log");
    let out = fs::File::create(&log_path).unwrap_or_else(|e| harness_error("log", e));
    let err = out.try_clone().unwrap_or_else(|e| harness_error("log", e));
    let mut child = Command::new(model_node())
        .env_clear()
        .current_dir(dir)
        .env("REPLICA_ID", REPLICA_ID)
        .env("MOIRAI_TRANSPORT", "tcp")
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
        if let Some(status) = child.try_wait().unwrap_or_else(|e| harness_error("wait", e)) {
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
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap_or_else(|e| harness_error("http client", e));
    let url = format!("http://127.0.0.1:{port}/api/health");
    let deadline = Instant::now() + limit;
    loop {
        if client.get(&url).send().is_ok_and(|r| r.status().as_u16() == 200) {
            return true;
        }
        if Instant::now() > deadline {
            return false;
        }
        thread::sleep(Duration::from_millis(100));
    }
}

/// The last lines of the output, for a check's detail: the seed's spellings
/// are cut out first, so a leak is reported and never printed.
fn tail(log: &str, seed: Option<&[u8; 32]>) -> String {
    let mut text = log.to_owned();
    if let Some(seed) = seed {
        for s in spellings(seed) {
            text = text.replace(&s, "<seed>");
        }
    }
    let lines: Vec<&str> = text.lines().collect();
    lines[lines.len().saturating_sub(6)..].join(" | ")
}

fn exited_non_zero(ran: &Ran) -> bool {
    matches!(ran.outcome, Outcome::Exited(Some(code)) if code != 0)
}

// -----------------------------------------------------------------------------
// Point 1: the admin seed variable and no genesis
// -----------------------------------------------------------------------------

/// Refused at start: non-zero exit within `LIMIT`, no ports, the variable
/// named. With a seed, a second check that no spelling of it was printed.
fn refused_without_genesis(
    c: &mut Checks,
    id: &str,
    dir: &Path,
    env: &[(&str, String)],
    seed: Option<&[u8; 32]>,
) {
    let ran = run_node(dir, env);
    let names = ran.log.contains(VAR);
    c.check(
        id,
        exited_non_zero(&ran) && names,
        format!(
            "outcome {:?}; output names {VAR}: {names}; log: {}",
            ran.outcome,
            tail(&ran.log, seed)
        ),
    );
    if let Some(seed) = seed {
        let leaked = leaks(&ran.log, seed);
        c.check(
            &format!("{id}-secret"),
            leaked.is_empty(),
            format!("spellings of the seed in the output (by index): {leaked:?}"),
        );
    }
}

#[test]
fn dt57_admin_seed_without_genesis() {
    let mut c = Checks::new("NOGENESIS");

    let dir = scratch("ng-unset");
    let seed = fresh_seed();
    let file = seed_file(&dir, &seed, 0o600);
    refused_without_genesis(&mut c, "NG-unset", &dir, &[(VAR, path_string(&file))], Some(&seed));
    let _ = fs::remove_dir_all(&dir);

    let dir = scratch("ng-blank");
    let seed = fresh_seed();
    let file = seed_file(&dir, &seed, 0o600);
    refused_without_genesis(
        &mut c,
        "NG-blank",
        &dir,
        &[(VAR, path_string(&file)), ("GOV_GENESIS", String::new())],
        Some(&seed),
    );
    let _ = fs::remove_dir_all(&dir);

    let dir = scratch("ng-missing");
    refused_without_genesis(
        &mut c,
        "NG-missing",
        &dir,
        &[(VAR, path_string(&dir.join("no-such.seed")))],
        None,
    );
    let _ = fs::remove_dir_all(&dir);

    // Unchanged: an empty variable is no admin seed, and with no genesis the
    // node starts ungoverned under its REPLICA_ID.
    let dir = scratch("ng-empty");
    let ran = run_node(&dir, &[(VAR, String::new())]);
    let ok = match &ran.outcome {
        Outcome::Started(report, healthy) => *healthy && report["replica_id"] == REPLICA_ID,
        _ => false,
    };
    c.check(
        "NG-empty",
        ok,
        format!("outcome {:?}; log: {}", ran.outcome, tail(&ran.log, None)),
    );
    let _ = fs::remove_dir_all(&dir);

    c.finish();
}

// -----------------------------------------------------------------------------
// Point 2: a seed file other users can read, with a genesis
// -----------------------------------------------------------------------------

/// Refused at start, and the refusal says why: the variable, the file's path,
/// `private regular file` and `0600`. A second check scans for the seed.
fn refused_shared(c: &mut Checks, id: &str, mode: u32) {
    let dir = scratch(&format!("sg-{mode:o}"));
    let seed = fresh_seed();
    let file = seed_file(&dir, &seed, mode);
    let path = path_string(&file);
    let ran = run_node(&dir, &[(VAR, path.clone()), ("GOV_GENESIS", genesis_json(&seed))]);
    let names_var = ran.log.contains(VAR);
    let names_path = ran.log.contains(&path);
    let says_private = ran.log.contains("private regular file");
    let says_mode = ran.log.contains("0600");
    c.check(
        id,
        exited_non_zero(&ran) && names_var && names_path && says_private && says_mode,
        format!(
            "outcome {:?}; names {VAR}: {names_var}; names the path: {names_path}; \
             says 'private regular file': {says_private}; says '0600': {says_mode}; log: {}",
            ran.outcome,
            tail(&ran.log, Some(&seed))
        ),
    );
    let leaked = leaks(&ran.log, &seed);
    c.check(
        &format!("{id}-secret"),
        leaked.is_empty(),
        format!("spellings of the seed in the output (by index): {leaked:?}"),
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn dt57_admin_seed_shared_file() {
    let mut c = Checks::new("SHARED");

    // Unchanged: the same seed file, private, starts governed.
    let dir = scratch("gv-valid");
    let seed = fresh_seed();
    let file = seed_file(&dir, &seed, 0o600);
    let ran = run_node(&dir, &[(VAR, path_string(&file)), ("GOV_GENESIS", genesis_json(&seed))]);
    let started = match &ran.outcome {
        Outcome::Started(report, healthy) => *healthy && report["replica_id"] != REPLICA_ID,
        _ => false,
    };
    let leaked = leaks(&ran.log, &seed);
    c.check(
        "GV-valid",
        started && leaked.is_empty(),
        format!(
            "outcome {:?}; seed spellings in the output (by index): {leaked:?}; log: {}",
            ran.outcome,
            tail(&ran.log, Some(&seed))
        ),
    );
    let _ = fs::remove_dir_all(&dir);

    refused_shared(&mut c, "SG-0640", 0o640);
    refused_shared(&mut c, "SG-0604", 0o604);

    c.finish();
}
