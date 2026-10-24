//! DT.15 oracle harness: the governed stack on the Detune demo infrastructure
//! (vault `spec/items/DT.15.md`; note 25 v2 row DT.15 with sections 1.3 and
//! 2.5; note 28 revision 3 section 4; DT.21's R1 and R2 in docker form).
//!
//! Oracle code, written by the validator before any implementation. Every
//! replica under test is a `model_node` container of `moirai-json-crdt-detune:test`
//! started by `docker/compose/stack_interpreter.sh` with the governed demo
//! env file of `repos/json-editor-detune/demo/`; every assertion goes through
//! a node's HTTP port on 127.0.0.1, `docker inspect`, `docker logs` or the
//! relay's own `/health`. Governance is signed offline by `gov-mint` with
//! K_admin's seed file, which no container is given, and submitted by
//! `gov-submit`.
//!
//! The one container that is not `model_node` is dt-xavier's writer (see the
//! spec, F1): under R1m-f-p an honest dt-xavier `model_node` refuses its own
//! first write, so the members' admission check is reached only by a writer
//! without the readiness guard. The writer is this test binary, run inside a
//! container of the same image with its own seed file, and it is not under
//! test.
//!
//! Every check prints `DT.15 CHECK <case> <id> PASS|FAIL <detail>`. The ids
//! of each case are registered in advance and a check that a failed step
//! keeps from running is failed by name, so the number of CHECK lines never
//! depends on what failed. A fault of the harness itself is a
//! `DT.15 HARNESS ERROR` panic, never a counted check. Nothing here prints or
//! logs a seed: seeds are read only to be compared, as bytes, with what a
//! container was given or wrote.

#![allow(dead_code)]

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Display,
    fs,
    io::{Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use serde_json::{Value, json};

pub use crate::dt14_common::{
    JO_AFTER, JO_EARLY, Json, X_MARK, has_role, held_count, json_digest, lists_invited, now_ms,
    wait_for,
};

// -----------------------------------------------------------------------------
// Checks
// -----------------------------------------------------------------------------

pub fn harness_error(context: &str, detail: impl Display) -> ! {
    panic!("DT.15 HARNESS ERROR {context}: {detail}")
}

/// The checks of one case. Every id the case may print is registered at
/// construction; [`Checks::finish`] fails by name every id that did not run.
pub struct Checks {
    case: String,
    registered: Vec<String>,
    done: BTreeSet<String>,
    failed: Vec<String>,
    passed: usize,
}

impl Checks {
    pub fn new(case: &str, registered: &[&str]) -> Self {
        println!("DT.15 CASE {case}: begin ({} checks)", registered.len());
        Self {
            case: case.to_owned(),
            registered: registered.iter().map(|s| s.to_string()).collect(),
            done: BTreeSet::new(),
            failed: Vec::new(),
            passed: 0,
        }
    }

    pub fn check(&mut self, id: &str, ok: bool, detail: impl Display) -> bool {
        if !self.registered.iter().any(|r| r == id) {
            harness_error(
                "checks",
                format!("{id} is not a registered check of {}", self.case),
            );
        }
        if !self.done.insert(id.to_owned()) {
            harness_error("checks", format!("{id} checked twice in {}", self.case));
        }
        let detail = detail.to_string().replace('\n', " | ");
        let detail: String = detail.chars().take(1200).collect();
        if ok {
            self.passed += 1;
            println!("DT.15 CHECK {} {id} PASS {detail}", self.case);
        } else {
            self.failed.push(id.to_owned());
            println!("DT.15 CHECK {} {id} FAIL {detail}", self.case);
        }
        ok
    }

    pub fn report(&self, id: &str, detail: impl Display) {
        let detail = detail.to_string().replace('\n', " | ");
        let detail: String = detail.chars().take(1500).collect();
        println!("DT.15 REPORT {} {id} {detail}", self.case);
    }

    pub fn is_done(&self, id: &str) -> bool {
        self.done.contains(id)
    }

    /// Fail by name every registered id that has not run, then print the
    /// case's verdict. Answers whether every check passed.
    pub fn finish(mut self, blocked: Option<String>) -> bool {
        let why = blocked.unwrap_or_else(|| "the scenario ended before this step".to_owned());
        let missing: Vec<String> = self
            .registered
            .iter()
            .filter(|id| !self.done.contains(*id))
            .cloned()
            .collect();
        for id in missing {
            self.check(&id, false, format!("not reached: {why}"));
        }
        if self.failed.is_empty() {
            println!("DT.15 CASE {}: PASS ({} checks)", self.case, self.passed);
            true
        } else {
            println!(
                "DT.15 CASE {}: FAIL ({} of {} checks failed: {})",
                self.case,
                self.failed.len(),
                self.failed.len() + self.passed,
                self.failed.join(" ")
            );
            false
        }
    }
}

// -----------------------------------------------------------------------------
// The run's configuration, set by tests/dt15/oracle.sh
// -----------------------------------------------------------------------------

/// The demo's names (note 25 section 1.3, note 28 section 4.1).
pub const ALICE: &str = "dt-alice";
pub const BOB: &str = "dt-bob";
pub const CAROL: &str = "dt-carol";
pub const JO: &str = "dt-jo";
pub const XAVIER: &str = "dt-xavier";
pub const ADMIN: &str = "admin";
pub const BOOTNODE: &str = "dt-bootnode";
pub const RELAY: &str = "dt-relay";
pub const STACK_NET: &str = "detune_stack";
pub const ISLAND: &str = "detune_island";
pub const INFRA_PROJECT: &str = "detune-infra";
pub const IMAGE_TAG: &str = "moirai-json-crdt-detune:test";
/// The default log every replica of the stack hosts (replica.yml's default).
pub const DEFAULT_LOG: &str = "1a7e9be511a7e9be511a7e9be511a7e9";
/// The host port of the test forwarder in front of dt-carol (note 28 4.6, R2).
pub const GATE_PORT: u16 = 18183;
/// The governance session labels: one session for R1, one for the main run.
pub const LABEL_R1: &str = "detune-f1-r1";
pub const LABEL_MAIN: &str = "detune-f1";

pub fn port_of(name: &str) -> u16 {
    match name {
        ALICE => 8181,
        BOB => 8182,
        CAROL => 8183,
        JO => 8184,
        XAVIER => 8185,
        other => harness_error("port_of", format!("no port for {other}")),
    }
}

pub fn base_of(name: &str) -> String {
    format!("http://127.0.0.1:{}", port_of(name))
}

fn env_path(name: &str) -> PathBuf {
    match std::env::var(name) {
        Ok(raw) if !raw.trim().is_empty() => PathBuf::from(raw),
        _ => harness_error(
            "configuration",
            format!("{name} is not set (run tests/dt15/oracle.sh)"),
        ),
    }
}

fn env_text(name: &str, default: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| default.to_owned())
}

/// What `tests/dt15/oracle.sh` hands the scenario. The values that shape the
/// topology and the keys are lines of `oracle.sh` itself, registered with its
/// sha256 in the spec; the control arms of the spec edit them in scratch
/// copies, never in the tree.
pub struct Config {
    /// `repos/moirai-detune/docker/compose/stack_interpreter.sh`.
    pub stack: PathBuf,
    /// `repos/json-editor-detune/demo/detune-governed.env`.
    pub env_file: PathBuf,
    /// The operator directory (mode 0700) and this run's key directory in it.
    pub opdir: PathBuf,
    pub keydir: PathBuf,
    /// Public evidence: operations, registry, tool outputs, logs.
    pub evidence: PathBuf,
    pub gov_mint: PathBuf,
    pub gov_submit: PathBuf,
    /// dt-xavier's writer (`tests/dt15_xavier_writer.rs`), bind-mounted into
    /// its container.
    pub writer_bin: PathBuf,
    /// The image id `oracle.sh` built and checked; every container must run it.
    pub image_id: String,
    /// The image reference the stack runs (the env file's `MOIRAI_IMAGE`).
    pub image_ref: String,
    /// The network dt-carol is started on.
    pub carol_network: String,
    /// Whether the replicas are given the session's governance.
    pub governed: bool,
    /// Which seed file each replica is given, by name (`<name>.seed`), and
    /// whether it is given one at all.
    pub seed_of: BTreeMap<String, Option<String>>,
}

impl Config {
    pub fn from_env() -> Self {
        let mut seed_of = BTreeMap::new();
        for name in [ALICE, BOB, CAROL, JO, XAVIER] {
            let var = format!(
                "DT15_SEED_{}",
                name.trim_start_matches("dt-").to_uppercase()
            );
            let given = env_text(&var, name);
            seed_of.insert(
                name.to_owned(),
                if given == "none" { None } else { Some(given) },
            );
        }
        Self {
            stack: env_path("DT15_STACK"),
            env_file: env_path("DT15_ENV_FILE"),
            opdir: env_path("DT15_OPDIR"),
            keydir: env_path("DT15_KEYDIR"),
            evidence: env_path("DT15_EVIDENCE"),
            gov_mint: env_path("DT15_GOV_MINT"),
            gov_submit: env_path("DT15_GOV_SUBMIT"),
            writer_bin: env_path("DT15_WRITER_BIN"),
            image_id: env_text("DT15_IMAGE_ID", ""),
            image_ref: env_text("DT15_IMAGE_REF", IMAGE_TAG),
            carol_network: env_text("DT15_CAROL_NETWORK", ISLAND),
            governed: env_text("DT15_GOVERNED", "1") == "1",
            seed_of,
        }
    }

    /// The seed file a replica is given, or `None`.
    pub fn seed_file(&self, name: &str) -> Option<PathBuf> {
        self.seed_of
            .get(name)
            .cloned()
            .flatten()
            .map(|file| self.keydir.join(format!("{file}.seed")))
    }

    pub fn network_of(&self, name: &str) -> String {
        if name == CAROL {
            self.carol_network.clone()
        } else {
            STACK_NET.to_owned()
        }
    }
}

// -----------------------------------------------------------------------------
// Processes
// -----------------------------------------------------------------------------

pub struct Ran {
    pub code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
}

impl Ran {
    pub fn ok(&self) -> bool {
        self.code == Some(0)
    }

    pub fn last_line(&self) -> String {
        self.stdout
            .lines()
            .rev()
            .find(|l| !l.trim().is_empty())
            .unwrap_or("")
            .trim()
            .to_owned()
    }

    pub fn both(&self) -> String {
        format!("{}{}", self.stdout, self.stderr)
    }
}

/// Run `command` to completion, at most `limit`; killed past it.
pub fn run(mut command: Command, limit: Duration) -> Ran {
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(e) => {
            return Ran {
                code: None,
                stdout: String::new(),
                stderr: format!("spawn failed: {e}"),
            };
        }
    };
    let mut out = child.stdout.take().expect("piped");
    let mut err = child.stderr.take().expect("piped");
    let o = thread::spawn(move || {
        let mut s = String::new();
        let _ = out.read_to_string(&mut s);
        s
    });
    let e = thread::spawn(move || {
        let mut s = String::new();
        let _ = err.read_to_string(&mut s);
        s
    });
    let deadline = Instant::now() + limit;
    let code = loop {
        if let Ok(Some(status)) = child.try_wait() {
            break status.code();
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            break None;
        }
        thread::sleep(Duration::from_millis(20));
    };
    Ran {
        code,
        stdout: o.join().unwrap_or_default(),
        stderr: e.join().unwrap_or_default(),
    }
}

fn cmd(program: &str, args: &[&str]) -> Command {
    let mut c = Command::new(program);
    c.args(args);
    c
}

pub fn docker(args: &[&str], limit: Duration) -> Ran {
    run(cmd("docker", args), limit)
}

/// Append a block to an evidence file.
pub fn append(path: &Path, text: &str) {
    let mut f = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap_or_else(|e| harness_error("evidence", format!("{}: {e}", path.display())));
    let _ = f.write_all(text.as_bytes());
    if !text.ends_with('\n') {
        let _ = f.write_all(b"\n");
    }
}

pub fn write_text(path: &Path, text: &str) {
    fs::write(path, text)
        .unwrap_or_else(|e| harness_error("evidence", format!("{}: {e}", path.display())));
}

// -----------------------------------------------------------------------------
// The stack script, always with the governed demo env file sourced
// -----------------------------------------------------------------------------

/// `stack_interpreter.sh <args>` in a clean environment with the demo env
/// file sourced (`set -a`), then `extra` set on top; its output goes to the
/// evidence file `stack.log`.
pub fn stack(cfg: &Config, extra: &[(String, String)], args: &[&str], limit: Duration) -> Ran {
    let mut c = Command::new("env");
    c.arg("-i")
        .arg(format!(
            "PATH={}",
            std::env::var("PATH").unwrap_or_default()
        ))
        .arg(format!(
            "HOME={}",
            std::env::var("HOME").unwrap_or_default()
        ))
        .arg("bash")
        .arg("-c")
        .arg(r#"set -a; . "$0" || exit 97; set +a; exec env "$@""#)
        .arg(&cfg.env_file);
    // NW.20 pin P-04 (vault spec/items/NW.20.md, section 4): DT.15's routes,
    // relay and bootnode are TCP's, so the stack script is told TCP whatever
    // the binary's default.
    c.arg("MOIRAI_TRANSPORT=tcp");
    for (k, v) in extra {
        c.arg(format!("{k}={v}"));
    }
    c.arg(&cfg.stack);
    c.args(args);
    let ran = run(c, limit);
    append(
        &cfg.evidence.join("stack.log"),
        &format!(
            "--- {} stack {} (extra {:?}) exit {:?}\n{}{}",
            now_ms(),
            args.join(" "),
            extra.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>(),
            ran.code,
            ran.stdout,
            ran.stderr
        ),
    );
    ran
}

/// The governance a replica is started with: the genesis and operations
/// files, public.
#[derive(Clone)]
pub struct GovFiles {
    pub genesis: PathBuf,
    pub ops: PathBuf,
}

/// `up NAME --port 127.0.0.1:P [--seed-file F]` with `GOV_GENESIS_FILE` and
/// `GOV_OPS_FILE`, through the registered interface of the spec (section 2,
/// I4); dt-carol with `MOIRAI_STACK_NETWORK` set to the configured network.
pub fn up(cfg: &Config, name: &str, gov: Option<&GovFiles>) -> Ran {
    let mut extra: Vec<(String, String)> = Vec::new();
    if name == CAROL {
        extra.push(("MOIRAI_STACK_NETWORK".into(), cfg.carol_network.clone()));
    }
    let port = format!("127.0.0.1:{}", port_of(name));
    let seed = cfg.seed_file(name);
    let mut args: Vec<String> = vec!["up".into(), name.into(), "--port".into(), port];
    if let (true, Some(gov)) = (cfg.governed, gov) {
        extra.push(("GOV_GENESIS_FILE".into(), gov.genesis.display().to_string()));
        extra.push(("GOV_OPS_FILE".into(), gov.ops.display().to_string()));
        if let Some(seed) = seed {
            args.push("--seed-file".into());
            args.push(seed.display().to_string());
        }
    }
    let refs: Vec<&str> = args.iter().map(String::as_str).collect();
    stack(cfg, &extra, &refs, Duration::from_secs(180))
}

/// `down NAME` through the stack script, then `docker rm -f NAME` if the
/// container is still there (reported by the caller).
pub fn down(cfg: &Config, name: &str) -> (Ran, bool) {
    let mut extra: Vec<(String, String)> = Vec::new();
    if name == CAROL {
        extra.push(("MOIRAI_STACK_NETWORK".into(), cfg.carol_network.clone()));
    }
    let ran = stack(cfg, &extra, &["down", name], Duration::from_secs(120));
    let left = container_exists(name);
    if left {
        let _ = docker(&["rm", "-f", name], Duration::from_secs(60));
    }
    (ran, left)
}

// -----------------------------------------------------------------------------
// Docker
// -----------------------------------------------------------------------------

pub fn container_exists(name: &str) -> bool {
    docker(&["container", "inspect", name], Duration::from_secs(20)).ok()
}

pub fn inspect(name: &str) -> Option<Value> {
    let ran = docker(&["container", "inspect", name], Duration::from_secs(20));
    if !ran.ok() {
        return None;
    }
    serde_json::from_str::<Value>(&ran.stdout)
        .ok()
        .and_then(|v| v.as_array().and_then(|a| a.first().cloned()))
}

/// The inspect output as text, for the seed scan.
pub fn inspect_text(name: &str) -> String {
    docker(&["container", "inspect", name], Duration::from_secs(20)).stdout
}

pub fn networks_of(name: &str) -> Vec<String> {
    inspect(name)
        .and_then(|v| {
            v["NetworkSettings"]["Networks"]
                .as_object()
                .map(|m| m.keys().cloned().collect::<Vec<_>>())
        })
        .unwrap_or_default()
}

pub fn image_of(name: &str) -> String {
    inspect(name)
        .and_then(|v| v["Image"].as_str().map(str::to_owned))
        .unwrap_or_default()
}

pub fn project_of(name: &str) -> String {
    inspect(name)
        .and_then(|v| {
            v["Config"]["Labels"]["com.docker.compose.project"]
                .as_str()
                .map(str::to_owned)
        })
        .unwrap_or_default()
}

pub fn running(name: &str) -> bool {
    inspect(name).is_some_and(|v| v["State"]["Running"] == json!(true))
}

pub fn paused(name: &str) -> bool {
    inspect(name).is_some_and(|v| v["State"]["Paused"] == json!(true))
}

/// Bind mounts as `(source, destination, read_write)`.
pub fn binds_of(name: &str) -> Vec<(String, String, bool)> {
    inspect(name)
        .and_then(|v| {
            v["Mounts"].as_array().map(|mounts| {
                mounts
                    .iter()
                    .filter(|m| m["Type"] == json!("bind"))
                    .map(|m| {
                        (
                            m["Source"].as_str().unwrap_or("").to_owned(),
                            m["Destination"].as_str().unwrap_or("").to_owned(),
                            m["RW"].as_bool().unwrap_or(true),
                        )
                    })
                    .collect()
            })
        })
        .unwrap_or_default()
}

pub fn members_of_network(network: &str) -> Vec<String> {
    let ran = docker(
        &[
            "network",
            "inspect",
            network,
            "--format",
            "{{range .Containers}}{{.Name}} {{end}}",
        ],
        Duration::from_secs(20),
    );
    let mut names: Vec<String> = ran.stdout.split_whitespace().map(str::to_owned).collect();
    names.sort();
    names
}

/// A container's logs, each line stamped by Docker.
pub fn logs_of(name: &str) -> String {
    docker(&["logs", "-t", name], Duration::from_secs(60)).both()
}

pub fn docker_port(name: &str) -> String {
    docker(&["port", name], Duration::from_secs(20))
        .stdout
        .trim()
        .to_owned()
}

/// `ss -ltnH ( sport = :p )`: the local addresses listening on `p`.
pub fn listeners_on(port: u16) -> Vec<String> {
    let ran = run(
        cmd("ss", &["-ltnH", &format!("( sport = :{port} )")]),
        Duration::from_secs(10),
    );
    let mut out: Vec<String> = ran
        .stdout
        .lines()
        .filter_map(|l| l.split_whitespace().nth(3).map(str::to_owned))
        .collect();
    out.sort();
    out.dedup();
    out
}

/// The host's IPv4 addresses other than loopback.
pub fn other_addresses() -> Vec<String> {
    let ran = run(
        cmd("ip", &["-4", "-o", "addr", "show"]),
        Duration::from_secs(10),
    );
    ran.stdout
        .lines()
        .filter_map(|l| {
            let mut parts = l.split_whitespace();
            while let Some(p) = parts.next() {
                if p == "inet" {
                    return parts
                        .next()
                        .map(|a| a.split('/').next().unwrap_or("").to_owned());
                }
            }
            None
        })
        .filter(|a| !a.starts_with("127."))
        .collect()
}

/// Whether an HTTP GET to `addr:port/api/health` gets any answer within 2 s.
pub fn answers_http(addr: &str, port: u16) -> bool {
    let Ok(sock) = format!("{addr}:{port}").parse() else {
        return false;
    };
    let Ok(mut s) = TcpStream::connect_timeout(&sock, Duration::from_secs(2)) else {
        return false;
    };
    let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = s.write_all(b"GET /api/health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
    let mut buf = [0u8; 64];
    matches!(s.read(&mut buf), Ok(n) if n > 0)
}

// -----------------------------------------------------------------------------
// HTTP
// -----------------------------------------------------------------------------

pub struct Http {
    client: reqwest::blocking::Client,
}

impl Default for Http {
    fn default() -> Self {
        Self::new()
    }
}

impl Http {
    pub fn new() -> Self {
        Self {
            client: reqwest::blocking::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap_or_else(|e| harness_error("http client", e)),
        }
    }

    pub fn get_text(&self, base: &str, path: &str) -> Result<(u16, String), String> {
        let response = self
            .client
            .get(format!("{base}{path}"))
            .send()
            .map_err(|e| e.to_string())?;
        let status = response.status().as_u16();
        let text = response.text().map_err(|e| e.to_string())?;
        Ok((status, text))
    }

    pub fn get(&self, base: &str, path: &str) -> Result<(u16, Value), String> {
        let (status, text) = self.get_text(base, path)?;
        Ok((status, serde_json::from_str(&text).unwrap_or(Value::Null)))
    }

    /// A POST with no credential of any kind.
    pub fn post(&self, base: &str, path: &str, body: &str) -> Result<(u16, Value), String> {
        let response = self
            .client
            .post(format!("{base}{path}"))
            .header("Content-Type", "application/json")
            .body(body.to_owned())
            .send()
            .map_err(|e| e.to_string())?;
        let status = response.status().as_u16();
        let text = response.text().map_err(|e| e.to_string())?;
        Ok((
            status,
            serde_json::from_str(&text).unwrap_or(Value::String(text)),
        ))
    }

    pub fn view(&self, base: &str) -> Option<Value> {
        match self.get(base, "/api/governance") {
            Ok((200, body)) => Some(body),
            _ => None,
        }
    }

    pub fn view_status(&self, base: &str) -> u16 {
        self.get(base, "/api/governance")
            .map(|(s, _)| s)
            .unwrap_or(0)
    }

    /// `GET /api/governance/ops/{hash}`'s receipt and authority.
    pub fn op_receipt(&self, base: &str, hash: &str) -> (String, String) {
        match self.get(base, &format!("/api/governance/ops/{hash}")) {
            Ok((200, body)) => (
                body["receipt"].as_str().unwrap_or("?").to_owned(),
                body["authority"].as_str().unwrap_or("").to_owned(),
            ),
            Ok((status, body)) => (format!("http {status}"), body.to_string()),
            Err(e) => ("error".into(), e),
        }
    }

    pub fn state_text(&self, base: &str, f1: &str) -> Option<String> {
        match self.get_text(base, &format!("/api/model/{f1}/state")) {
            Ok((200, text)) => Some(text),
            _ => None,
        }
    }

    pub fn state(&self, base: &str, f1: &str) -> Option<Value> {
        self.state_text(base, f1)
            .and_then(|t| serde_json::from_str(&t).ok())
    }

    pub fn model_metrics(&self, base: &str, f1: &str) -> Option<Value> {
        match self.get(base, &format!("/api/model/{f1}/metrics")) {
            Ok((200, body)) => Some(body),
            _ => None,
        }
    }

    pub fn node_metrics(&self, base: &str) -> Option<Value> {
        match self.get(base, "/api/metrics") {
            Ok((200, body)) => Some(body),
            _ => None,
        }
    }

    /// Create (`model` none) or join a model under `digest`; answers its id.
    pub fn register(
        &self,
        base: &str,
        model: Option<&str>,
        digest: &str,
    ) -> Result<String, String> {
        let body = match model {
            Some(id) => json!({ "model_id": id, "metamodel_id": digest }),
            None => json!({ "metamodel_id": digest }),
        };
        let (status, answer) = self.post(base, "/api/models", &body.to_string())?;
        if !(200..300).contains(&status) {
            return Err(format!("{base} answered {status}: {answer}"));
        }
        answer["model_id"]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| format!("{base} named no model id: {answer}"))
    }

    /// Submit one operation to a model; the node's answer as it is.
    pub fn write_raw(
        &self,
        base: &str,
        f1: &str,
        op: &moirai_interp::ModelOp,
    ) -> Result<(u16, Value), String> {
        let body = serde_json::to_string(op).map_err(|e| e.to_string())?;
        self.post(base, &format!("/api/model/{f1}/op"), &body)
    }

    /// `Ok` only when answered `success: true`.
    pub fn write(&self, base: &str, f1: &str, op: &moirai_interp::ModelOp) -> Result<(), String> {
        let (status, answer) = self.write_raw(base, f1, op)?;
        if status == 200 && answer["success"] == json!(true) {
            Ok(())
        } else {
            Err(format!("{base} answered {status}: {answer}"))
        }
    }

    pub fn healthy(&self, base: &str) -> bool {
        matches!(self.get(base, "/api/health"), Ok((200, _)))
    }
}

/// Whether a document holds `key` as a string.
pub fn holds(doc: &Value, key: &str) -> bool {
    doc.get(key).is_some_and(|v| v.is_string())
}

/// The keys of `stable_version` in a model's or the node's metrics.
pub fn denominator(metrics: &Value) -> BTreeSet<String> {
    metrics["stable_version"]
        .as_object()
        .map(|m| m.keys().cloned().collect())
        .unwrap_or_default()
}

/// A route a node's `/api/metrics` reports for `peer`, or `absent`.
pub fn route(metrics: &Value, peer: &str) -> String {
    metrics["routes"][peer]
        .as_str()
        .unwrap_or("absent")
        .to_owned()
}

/// Whether a node's `/api/metrics` shows no live route at all: `peer_count`
/// 0 and no route reading `direct` or `relayed`.
pub fn no_live_route(metrics: &Value) -> bool {
    metrics["peer_count"].as_u64() == Some(0)
        && metrics["routes"].as_object().is_none_or(|routes| {
            routes
                .values()
                .all(|r| r != &json!("direct") && r != &json!("relayed"))
        })
}

/// The members of a view as principal to role.
pub fn roles(view: &Value) -> BTreeMap<String, String> {
    view["members"]
        .as_array()
        .map(|members| {
            members
                .iter()
                .filter_map(|m| {
                    Some((
                        m["principal"].as_str()?.to_owned(),
                        m["role"].as_str()?.to_owned(),
                    ))
                })
                .collect()
        })
        .unwrap_or_default()
}

pub fn invited(view: &Value) -> BTreeSet<String> {
    view["invited"]
        .as_array()
        .map(|items| {
            items
                .iter()
                .filter_map(|i| {
                    i["principal"]
                        .as_str()
                        .or_else(|| i.as_str())
                        .map(str::to_owned)
                })
                .collect()
        })
        .unwrap_or_default()
}

pub fn heads(view: &Value) -> Vec<String> {
    let mut h: Vec<String> = view["heads"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|x| x.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    h.sort();
    h
}

// -----------------------------------------------------------------------------
// Keys: gov-mint offline, seed files compared and never printed
// -----------------------------------------------------------------------------

/// `gov-mint <args>` inside a network namespace with no route out, with the
/// key directory and the evidence directory writable, at most 20 s.
pub fn mint(cfg: &Config, args: &[&str]) -> Ran {
    let keys = cfg.keydir.display().to_string();
    let ev = cfg.evidence.display().to_string();
    let mut c = Command::new("bwrap");
    c.args(["--unshare-net", "--die-with-parent", "--ro-bind", "/", "/"])
        .args(["--bind", &keys, &keys, "--bind", &ev, &ev])
        .args(["--dev", "/dev", "--proc", "/proc", "--chdir", &ev])
        .arg(&cfg.gov_mint)
        .args(args);
    let ran = run(c, Duration::from_secs(20));
    append(
        &cfg.evidence.join("gov-mint.log"),
        &format!(
            "--- gov-mint {} exit {:?}\n{}{}",
            args.join(" "),
            ran.code,
            ran.stdout,
            ran.stderr
        ),
    );
    ran
}

/// The text of a seed file, trimmed: 64 lowercase hex characters when it is
/// well formed. Never printed; compared only.
pub fn seed_text(path: &Path) -> Option<String> {
    fs::read_to_string(path).ok().map(|t| t.trim().to_owned())
}

/// Whether `haystack` contains any of `seeds`, in either case; answers the
/// names of the seeds found, never their content.
pub fn seeds_in(haystack: &str, seeds: &BTreeMap<String, String>) -> Vec<String> {
    let lower = haystack.to_lowercase();
    seeds
        .iter()
        .filter(|(_, s)| s.len() == 64 && lower.contains(s.as_str()))
        .map(|(name, _)| name.clone())
        .collect()
}

/// Mode, owner and size of a path.
pub fn mode_of(path: &Path) -> Option<(u32, u32, u64)> {
    fs::metadata(path)
        .ok()
        .map(|m| (m.permissions().mode() & 0o7777, m.uid(), m.len()))
}

pub fn my_uid() -> u32 {
    fs::metadata("/proc/self")
        .map(|m| m.uid())
        .unwrap_or(u32::MAX)
}

pub fn is_hex64(text: &str) -> bool {
    text.len() == 64
        && text
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// The hash `gov-mint` printed for an operation file, checked against the file.
pub fn op_hash(ran: &Ran) -> Option<String> {
    let line = ran.last_line();
    is_hex64(&line).then_some(line)
}

pub fn read_json(path: &Path) -> Option<Value> {
    fs::read_to_string(path)
        .ok()
        .and_then(|t| serde_json::from_str(&t).ok())
}

// -----------------------------------------------------------------------------
// gov-submit, in the background
// -----------------------------------------------------------------------------

/// A `gov-submit` run whose stdout goes to a file in the evidence directory.
pub struct Submit {
    child: Option<Child>,
    pub out: PathBuf,
    pub started: u64,
}

impl Submit {
    pub fn start(
        cfg: &Config,
        name: &str,
        op: &Path,
        chain: &Path,
        targets: &[String],
    ) -> Result<Self, String> {
        let out = cfg.evidence.join(format!("gov-submit-{name}.jsonl"));
        let err = cfg.evidence.join(format!("gov-submit-{name}.stderr"));
        let mut c = Command::new(&cfg.gov_submit);
        c.arg("--op").arg(op).arg("--chain").arg(chain);
        for t in targets {
            c.arg("--target").arg(t);
        }
        c.stdin(Stdio::null())
            .stdout(fs::File::create(&out).map_err(|e| e.to_string())?)
            .stderr(fs::File::create(&err).map_err(|e| e.to_string())?);
        let started = now_ms();
        let child = c.spawn().map_err(|e| format!("gov-submit: {e}"))?;
        Ok(Self {
            child: Some(child),
            out,
            started,
        })
    }

    pub fn lines(&self) -> Vec<Value> {
        fs::read_to_string(&self.out)
            .unwrap_or_default()
            .lines()
            .filter_map(|l| serde_json::from_str(l).ok())
            .collect()
    }

    /// The `done` line of a target, if it has settled.
    pub fn done(&self, target: &str) -> Option<Value> {
        self.lines()
            .into_iter()
            .find(|l| l["event"] == json!("done") && l["target"] == json!(target))
    }

    pub fn attempts(&self, target: &str) -> Vec<Value> {
        self.lines()
            .into_iter()
            .filter(|l| l["event"] == json!("attempt") && l["target"] == json!(target))
            .collect()
    }

    /// Its exit code once it has exited, waiting at most `limit`; killed and
    /// `None` past it.
    pub fn wait(&mut self, limit: Duration) -> Option<i32> {
        let child = self.child.as_mut()?;
        let deadline = Instant::now() + limit;
        loop {
            if let Ok(Some(status)) = child.try_wait() {
                self.child = None;
                return status.code();
            }
            if Instant::now() > deadline {
                let _ = child.kill();
                let _ = child.wait();
                self.child = None;
                return None;
            }
            thread::sleep(Duration::from_millis(50));
        }
    }
}

impl Drop for Submit {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

// -----------------------------------------------------------------------------
// gate-fwd: the test forwarder in front of dt-carol (note 28 4.6, R2)
// -----------------------------------------------------------------------------

/// One connection the forwarder saw.
#[derive(Clone, Debug)]
pub struct GateEvent {
    pub at: u64,
    pub action: String,
    pub request_line: String,
    pub body: String,
    pub answer: String,
}

/// In `drop` it accepts a connection and closes it without reading or
/// forwarding a byte. Granted a permit of one, it reads the next connection's
/// one complete HTTP request, forwards it to dt-carol if it is a
/// `POST /api/governance`, relays the answer, closes, and is back in `drop`
/// before it accepts another connection. It has no mode that forwards more
/// than one per permit.
pub struct GateFwd {
    permits: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    pub events: Arc<Mutex<Vec<GateEvent>>>,
    handle: Option<thread::JoinHandle<()>>,
}

fn read_request(stream: &mut TcpStream) -> Option<Vec<u8>> {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buf[..end]).to_string();
            let length = head
                .lines()
                .find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.trim()
                        .eq_ignore_ascii_case("content-length")
                        .then(|| v.trim().parse::<usize>().ok())
                        .flatten()
                })
                .unwrap_or(0);
            if buf.len() >= end + 4 + length {
                buf.truncate(end + 4 + length);
                return Some(buf);
            }
        }
        match stream.read(&mut chunk) {
            Ok(0) => return None,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(_) => return None,
        }
    }
}

impl GateFwd {
    pub fn start(target_port: u16) -> Result<Self, String> {
        let listener = TcpListener::bind(("127.0.0.1", GATE_PORT))
            .map_err(|e| format!("gate-fwd cannot bind 127.0.0.1:{GATE_PORT}: {e}"))?;
        listener.set_nonblocking(true).map_err(|e| e.to_string())?;
        let permits = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let events: Arc<Mutex<Vec<GateEvent>>> = Arc::new(Mutex::new(Vec::new()));
        let (p, s, ev) = (Arc::clone(&permits), Arc::clone(&stop), Arc::clone(&events));
        let handle = thread::spawn(move || {
            while !s.load(Ordering::SeqCst) {
                let (mut stream, _) = match listener.accept() {
                    Ok(pair) => pair,
                    Err(_) => {
                        thread::sleep(Duration::from_millis(5));
                        continue;
                    }
                };
                let _ = stream.set_nonblocking(false);
                let at = now_ms();
                if p.load(Ordering::SeqCst) == 0 {
                    let _ = stream.shutdown(Shutdown::Both);
                    ev.lock().expect("gate").push(GateEvent {
                        at,
                        action: "dropped".into(),
                        request_line: String::new(),
                        body: String::new(),
                        answer: String::new(),
                    });
                    continue;
                }
                // The permit is spent on this connection, whatever it holds.
                p.store(0, Ordering::SeqCst);
                let request = read_request(&mut stream);
                let (line, body) = match &request {
                    Some(bytes) => {
                        let text = String::from_utf8_lossy(bytes).to_string();
                        let line = text.lines().next().unwrap_or("").to_owned();
                        let body = text
                            .split_once("\r\n\r\n")
                            .map(|(_, b)| b.to_owned())
                            .unwrap_or_default();
                        (line, body)
                    }
                    None => (String::new(), String::new()),
                };
                if !line.starts_with("POST /api/governance ") {
                    let _ = stream.shutdown(Shutdown::Both);
                    ev.lock().expect("gate").push(GateEvent {
                        at,
                        action: "dropped-under-permit".into(),
                        request_line: line,
                        body,
                        answer: String::new(),
                    });
                    continue;
                }
                let mut answer = Vec::new();
                if let Ok(mut node) = TcpStream::connect(("127.0.0.1", target_port)) {
                    let _ = node.set_read_timeout(Some(Duration::from_secs(10)));
                    if node
                        .write_all(request.as_deref().unwrap_or_default())
                        .is_ok()
                    {
                        let mut chunk = [0u8; 4096];
                        loop {
                            match node.read(&mut chunk) {
                                Ok(0) | Err(_) => break,
                                Ok(n) => answer.extend_from_slice(&chunk[..n]),
                            }
                        }
                    }
                }
                let _ = stream.write_all(&answer);
                let _ = stream.shutdown(Shutdown::Both);
                ev.lock().expect("gate").push(GateEvent {
                    at,
                    action: "forwarded".into(),
                    request_line: line,
                    body,
                    answer: String::from_utf8_lossy(&answer).to_string(),
                });
            }
        });
        Ok(Self {
            permits,
            stop,
            events,
            handle: Some(handle),
        })
    }

    pub fn grant_one(&self) {
        self.permits.store(1, Ordering::SeqCst);
    }

    pub fn events(&self) -> Vec<GateEvent> {
        self.events.lock().expect("gate").clone()
    }

    pub fn count(&self, action: &str) -> usize {
        self.events().iter().filter(|e| e.action == action).count()
    }

    pub fn stop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for GateFwd {
    fn drop(&mut self) {
        self.stop();
    }
}

// -----------------------------------------------------------------------------
// The poller: every state, view and model-metrics read of the members
// -----------------------------------------------------------------------------

/// What the poller saw at one node.
#[derive(Clone, Debug, Default)]
pub struct Seen {
    pub reads: u64,
    pub unreadable: u64,
    pub read_starts: Vec<u64>,
    pub x_reads: u64,
    pub j_violations: Vec<String>,
    /// Reads whose model metrics named K_xavier in the stability denominator.
    pub denom_violations: Vec<String>,
    pub metrics_reads: u64,
    pub first_jo_member: Option<u64>,
    pub first_early: Option<u64>,
    pub first_after: Option<u64>,
    /// Requests slower than [`SLOW_MS`], for the report.
    pub slow: Vec<String>,
}

impl Seen {
    pub fn first_read(&self) -> Option<u64> {
        self.read_starts.first().copied()
    }

    pub fn last_read(&self) -> Option<u64> {
        self.read_starts.last().copied()
    }

    pub fn max_gap(&self) -> Option<(u64, u64)> {
        self.read_starts
            .windows(2)
            .map(|w| (w[1].saturating_sub(w[0]), w[1]))
            .max_by_key(|(gap, _)| *gap)
    }
}

pub struct Poller {
    stop: Arc<AtomicBool>,
    pub seen: Arc<Mutex<BTreeMap<String, Seen>>>,
    handles: Vec<thread::JoinHandle<()>>,
}

/// A request slower than this is recorded in [`Seen::slow`] (a report).
pub const SLOW_MS: u64 = 500;

impl Poller {
    /// One thread per `(name, base)`, so that a node that answers slowly
    /// blinds no other: `GET /api/model/{f1}/state`, then `GET /api/governance`,
    /// then `GET /api/model/{f1}/metrics`, then 100 ms. A state read taken
    /// before the view read cannot show a delivery of jo's work that the view
    /// does not already explain (DT.14's argument: delivery follows the node's
    /// own application of `Approve(jo)`, and a view does not go back).
    pub fn start(targets: Vec<(String, String)>, f1: String, jo: String, xavier: String) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let seen: Arc<Mutex<BTreeMap<String, Seen>>> = Arc::new(Mutex::new(
            targets
                .iter()
                .map(|(n, _)| (n.clone(), Seen::default()))
                .collect(),
        ));
        let mut handles = Vec::new();
        for (name, base) in targets {
            let (s, m) = (Arc::clone(&stop), Arc::clone(&seen));
            let (f1, jo, xavier) = (f1.clone(), jo.clone(), xavier.clone());
            handles.push(thread::spawn(move || {
                let client = reqwest::blocking::Client::builder()
                    .timeout(Duration::from_secs(5))
                    .build()
                    .expect("a client");
                let timed = |path: String, slow: &mut Vec<String>| {
                    let t0 = now_ms();
                    let r = client
                        .get(format!("{base}{path}"))
                        .send()
                        .ok()
                        .filter(|r| r.status().as_u16() == 200)
                        .and_then(|r| r.text().ok());
                    let ms = now_ms().saturating_sub(t0);
                    if ms > SLOW_MS {
                        slow.push(format!("{path} at {t0} took {ms} ms"));
                    }
                    r
                };
                while !s.load(Ordering::SeqCst) {
                    let mut slow = Vec::new();
                    let started = now_ms();
                    let state = timed(format!("/api/model/{f1}/state"), &mut slow);
                    let view: Option<Value> = timed("/api/governance".into(), &mut slow)
                        .and_then(|t| serde_json::from_str(&t).ok());
                    let metrics: Option<Value> =
                        timed(format!("/api/model/{f1}/metrics"), &mut slow)
                            .and_then(|t| serde_json::from_str(&t).ok());
                    let at = now_ms();
                    {
                        let mut all = m.lock().expect("poller");
                        let entry = all.entry(name.clone()).or_default();
                        entry.slow.extend(slow);
                        if let Some(metrics) = &metrics {
                            entry.metrics_reads += 1;
                            if denominator(metrics).contains(&xavier) {
                                entry.denom_violations.push(format!(
                                    "at {at}: K_xavier in {:?}",
                                    metrics["stable_version"]
                                ));
                            }
                        }
                        match state {
                            None => entry.unreadable += 1,
                            Some(state) => {
                                entry.reads += 1;
                                entry.read_starts.push(started);
                                if state.contains(X_MARK) {
                                    entry.x_reads += 1;
                                }
                                let member =
                                    view.as_ref().is_some_and(|v| has_role(v, &jo, "Member"));
                                if member {
                                    entry.first_jo_member.get_or_insert(at);
                                }
                                let early = state.contains(JO_EARLY);
                                let after = state.contains(JO_AFTER);
                                if early {
                                    entry.first_early.get_or_insert(at);
                                }
                                if after {
                                    entry.first_after.get_or_insert(at);
                                }
                                if (early || after) && !member {
                                    let what = if view.is_none() {
                                        "the view read failed"
                                    } else {
                                        "the view does not list K_jo as Member"
                                    };
                                    entry.j_violations.push(format!(
                                        "at {at}: jo's work in the state while {what}"
                                    ));
                                }
                            }
                        }
                    }
                    thread::sleep(Duration::from_millis(100));
                }
            }));
        }
        Self {
            stop,
            seen,
            handles,
        }
    }

    pub fn snapshot(&self, name: &str) -> Seen {
        self.seen
            .lock()
            .expect("poller")
            .get(name)
            .cloned()
            .unwrap_or_default()
    }

    /// Stop once every node has a state read that started at or after `at`,
    /// or once `limit` has passed.
    pub fn stop_after(&mut self, at: u64, limit: Duration) {
        let _ = wait_for(limit, || {
            self.seen
                .lock()
                .expect("poller")
                .values()
                .all(|s| s.last_read().is_some_and(|last| last >= at))
                .then_some(())
        });
        self.stop();
    }

    pub fn stop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        for handle in self.handles.drain(..) {
            let _ = handle.join();
        }
    }
}

impl Drop for Poller {
    fn drop(&mut self) {
        self.stop();
    }
}
