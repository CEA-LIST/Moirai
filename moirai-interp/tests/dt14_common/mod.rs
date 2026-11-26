//! DT.14 oracle harness: the governed `model_node` as five processes on
//! loopback (vault `spec/items/DT.14.md`; note 25 v2 row DT.14, note 28
//! revision 3 sections 3 and 4, DT.40's decision R1m-f-p).
//!
//! Oracle code, written by the validator before any implementation. Every node
//! under test is a `model_node` process hosting the JSON CRDT through its rules
//! descriptor, started on loopback ports with `GOV_GENESIS`, `GOV_OPS` and its
//! own phrase in `MOIRAI_GOV_SEED`; every assertion goes through HTTP. The
//! governance operations are signed by `gov-mint` with a founder seed file no
//! node is given, and the approval is submitted by `gov-submit`.
//!
//! dt-xavier is the one process that is not `model_node`. Under R1m-f-p a
//! governed `model_node` pins its roster and refuses a principal outside it
//! its first write until a witness counts it, and nothing ever counts xavier
//! (note 30 section 2.1, C3: "the node half of the rule"). An honest dt-xavier
//! node therefore never writes `X-WAS-HERE`, and the members' admission check
//! is reached only by a xavier writer without that guard. That writer is
//! [`run_stranger_from_env`]: the same `GenericNode` hosting the same JSON CRDT
//! log, signing as K_xavier through the same plane (the genesis and the roster
//! applied), with the roster not pinned, as DT.13's `signing_stranger`. It is
//! started as its own process (this test binary run again on its ignored test),
//! takes the document by delta sync, and is not under test.
//!
//! Every check prints `DT.14 CHECK <case> <id> PASS|FAIL <detail>`. The set of
//! check ids per case is fixed in advance: a check that a failed step keeps
//! from running is failed by name (`not reached`), so the number of CHECK lines
//! never depends on what failed. A fault of the harness itself is a
//! `DT.14 HARNESS ERROR` panic, never a counted check.

#![allow(dead_code)]

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Display,
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{Shutdown, TcpListener},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use moirai_interp::leaf::{LeafOp, Scalar};
use moirai_interp::testing::{BT_DESCRIPTOR, JSON_DESCRIPTOR};
use moirai_interp::{InstanceOp, ModelLog, ModelOp};
use moirai_network::generic::Node as GNode;
use moirai_network::governance::{GenesisCertificate, ReplicaKeypair, SharedPlane, SignedGovOp};
use moirai_network::transport::TransportMessage;
use moirai_network::log_id::LogId;
use moirai_semantics::{MetamodelSemantics, from_descriptor, metamodel_digest};
use serde_json::{Value, json};

// -----------------------------------------------------------------------------
// Checks
// -----------------------------------------------------------------------------

pub fn harness_error(context: &str, detail: impl Display) -> ! {
    panic!("DT.14 HARNESS ERROR {context}: {detail}")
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
        println!("DT.14 CASE {case}: begin ({} checks)", registered.len());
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
        let detail: String = detail.chars().take(900).collect();
        if ok {
            self.passed += 1;
            println!("DT.14 CHECK {} {id} PASS {detail}", self.case);
        } else {
            self.failed.push(id.to_owned());
            println!("DT.14 CHECK {} {id} FAIL {detail}", self.case);
        }
        ok
    }

    pub fn report(&self, id: &str, detail: impl Display) {
        let detail = detail.to_string().replace('\n', " | ");
        println!("DT.14 REPORT {} {id} {detail}", self.case);
    }

    pub fn is_done(&self, id: &str) -> bool {
        self.done.contains(id)
    }

    /// Fail by name every registered id that has not run, with `blocked` as
    /// the reason, then print the verdict; panics when any check failed.
    pub fn finish(mut self, blocked: Option<String>) {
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
            println!("DT.14 CASE {}: PASS ({} checks)", self.case, self.passed);
        } else {
            println!(
                "DT.14 CASE {}: FAIL ({} of {} checks failed: {})",
                self.case,
                self.failed.len(),
                self.failed.len() + self.passed,
                self.failed.join(" ")
            );
            panic!("DT.14 case {} failed", self.case);
        }
    }
}

// -----------------------------------------------------------------------------
// The registry (note 28 section 4.1): phrase keys for process tests
// -----------------------------------------------------------------------------

pub const ALICE: &str = "dt-alice";
pub const BOB: &str = "dt-bob";
pub const CAROL: &str = "dt-carol";
pub const JO: &str = "dt-jo";
pub const XAVIER: &str = "dt-xavier";
pub const LABEL: &str = "detune-f1";

/// The default log every node of a run hosts (`LOG_ID`), never written.
pub const DEFAULT_LOG: &str = "d14d14d14d14d14d14d14d14d14d14d1";

pub const X_MARK: &str = "X-WAS-HERE";
pub const JO_EARLY: &str = "JO-EARLY";
pub const JO_AFTER: &str = "JO-AFTER-APPROVE";

pub fn key(phrase: &str) -> ReplicaKeypair {
    ReplicaKeypair::from_phrase(phrase)
}

/// K_x: the 64-lowercase-hex display form of a phrase's public key.
pub fn k(phrase: &str) -> String {
    key(phrase).public().display_id()
}

pub fn ohx(op: &SignedGovOp) -> String {
    op.hash().to_string()
}

// -----------------------------------------------------------------------------
// Time
// -----------------------------------------------------------------------------

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("after 1970")
        .as_millis() as u64
}

/// Poll `f` every 100 ms until it answers `Some`, or `timeout` passes.
pub fn wait_for<T>(timeout: Duration, mut f: impl FnMut() -> Option<T>) -> Option<T> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(value) = f() {
            return Some(value);
        }
        if Instant::now() > deadline {
            return None;
        }
        thread::sleep(Duration::from_millis(100));
    }
}

// -----------------------------------------------------------------------------
// Binaries and scratch
// -----------------------------------------------------------------------------

fn workspace_bin(env: &str, relative: &str) -> Result<PathBuf, String> {
    if let Ok(raw) = std::env::var(env) {
        let path = PathBuf::from(&raw);
        return if path.is_file() {
            Ok(path)
        } else {
            Err(format!("{env} points at `{raw}`, which is not a file"))
        };
    }
    let target = std::env::var("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../target"));
    let built = target.join(relative);
    if built.is_file() {
        Ok(built)
    } else {
        Err(format!("no binary at {}", built.display()))
    }
}

/// `model_node`: `MOIRAI_E2E_INTERP_NODE_BIN`, or the one this tree builds.
pub fn model_node() -> PathBuf {
    workspace_bin("MOIRAI_E2E_INTERP_NODE_BIN", "debug/examples/model_node")
        .unwrap_or_else(|why| harness_error("model_node", why))
}

pub fn gov_mint() -> Result<PathBuf, String> {
    workspace_bin("DT14_GOV_MINT", "debug/gov-mint")
}

pub fn gov_submit() -> Result<PathBuf, String> {
    workspace_bin("DT14_GOV_SUBMIT", "debug/gov-submit")
}

/// A fresh scratch directory for one case: `DT14_SCRATCH/<name>-<pid>`.
pub fn scratch(name: &str) -> PathBuf {
    let base = std::env::var("DT14_SCRATCH")
        .map(PathBuf::from)
        .unwrap_or_else(|_| std::env::temp_dir().join("dt14-scratch"));
    let dir = base.join(format!("{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap_or_else(|e| harness_error("scratch", e));
    dir
}

/// A directory holding the JSON CRDT's rules descriptor (and, with `bt`, a
/// second descriptor with another rules digest), for `METAMODEL_DIR`.
pub fn rules_dir(dir: &Path, bt: bool) -> PathBuf {
    let rules = dir.join("rules");
    fs::create_dir_all(&rules).unwrap_or_else(|e| harness_error("rules dir", e));
    fs::write(rules.join("json.json"), JSON_DESCRIPTOR)
        .unwrap_or_else(|e| harness_error("rules dir", e));
    if bt {
        fs::write(rules.join("bt.json"), BT_DESCRIPTOR)
            .unwrap_or_else(|e| harness_error("rules dir", e));
    }
    rules
}

/// The rules digest of the JSON CRDT's descriptor.
pub fn json_digest() -> String {
    metamodel_digest(&serde_json::from_str::<Value>(JSON_DESCRIPTOR).expect("the fixture is JSON"))
}

/// The rules digest of another descriptor, for a join registered under rules
/// that are not F1's.
pub fn bt_digest() -> String {
    metamodel_digest(&serde_json::from_str::<Value>(BT_DESCRIPTOR).expect("the fixture is JSON"))
}

// -----------------------------------------------------------------------------
// JSON CRDT operations: a one-character string under a key of the root object
// -----------------------------------------------------------------------------

/// The operation every write of the scenarios uses: `{key: "<ch>"}` on the
/// root object, one operation, so a key appears in a document whole or not at
/// all (copied from NW.03's oracle).
pub struct Json(MetamodelSemantics);

impl Default for Json {
    fn default() -> Self {
        Self::new()
    }
}

impl Json {
    pub fn new() -> Self {
        Json(
            from_descriptor(&serde_json::from_str(JSON_DESCRIPTOR).expect("the fixture is JSON"))
                .expect("the fixture is a descriptor this crate reads"),
        )
    }

    fn is(&self, class: &str, inner: InstanceOp) -> InstanceOp {
        InstanceOp::variant(moirai_interp::testing::class_slot(&self.0, class), inner)
    }

    fn at(&self, class: &str, feature: &str, inner: InstanceOp) -> InstanceOp {
        let slot = moirai_interp::testing::class_slot(&self.0, class);
        InstanceOp::field(
            moirai_interp::testing::feature_slot(&self.0, slot, feature),
            inner,
        )
    }

    pub fn put(&self, key: &str, ch: char) -> ModelOp {
        let string = self.is(
            "String",
            self.at(
                "String",
                "value",
                InstanceOp::Leaf(LeafOp::InsertChar { pos: 0, ch }),
            ),
        );
        self.is(
            "Object",
            self.at(
                "Object",
                "entry",
                InstanceOp::entry(Scalar::text(key), string),
            ),
        )
        .into_model_op()
    }
}

// -----------------------------------------------------------------------------
// gov-mint and gov-submit
// -----------------------------------------------------------------------------

pub struct Ran {
    pub code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
}

impl Ran {
    pub fn last_line(&self) -> String {
        self.stdout
            .lines()
            .rev()
            .find(|l| !l.trim().is_empty())
            .unwrap_or("")
            .trim()
            .to_owned()
    }
}

pub fn run_bounded(mut command: Command, limit: Duration) -> Result<Ran, String> {
    let mut child = command.spawn().map_err(|e| e.to_string())?;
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
            return Err(format!("did not exit within {} s", limit.as_secs()));
        }
        thread::sleep(Duration::from_millis(20));
    };
    Ok(Ran {
        code,
        stdout: o.join().unwrap_or_default(),
        stderr: e.join().unwrap_or_default(),
    })
}

/// `gov-mint <args>` inside a network namespace with no route out (as DT.21's
/// oracle runs it), with `dir` writable, at most 20 s.
pub fn mint(dir: &Path, args: &[&str]) -> Result<Ran, String> {
    let binary = gov_mint()?;
    let d = dir.to_string_lossy().to_string();
    let mut command = Command::new("bwrap");
    command
        .args(["--unshare-net", "--die-with-parent", "--ro-bind", "/", "/"])
        .args([
            "--bind", &d, &d, "--dev", "/dev", "--proc", "/proc", "--chdir", &d,
        ])
        .arg(&binary)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    run_bounded(command, Duration::from_secs(20))
}

fn read_op(path: &Path) -> Result<SignedGovOp, String> {
    let text = fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    serde_json::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))
}

/// One signing command; the operation it wrote, checked against the hash it
/// printed.
fn mint_op(dir: &Path, args: &[&str], out: &str) -> Result<SignedGovOp, String> {
    let ran = mint(dir, args)?;
    if ran.code != Some(0) {
        return Err(format!(
            "gov-mint {args:?} exited {:?}: {}",
            ran.code,
            ran.stderr.trim()
        ));
    }
    let op = read_op(&dir.join(out))?;
    if ran.last_line() != ohx(&op) {
        return Err(format!(
            "gov-mint printed `{}` for an operation hashing to {}",
            ran.last_line(),
            ohx(&op)
        ));
    }
    Ok(op)
}

fn heads_file(dir: &Path, name: &str, heads: &[String]) {
    write_json(&dir.join(name), &json!({ "heads": heads }));
}

pub fn write_json(path: &Path, value: &Value) {
    fs::write(path, value.to_string()).unwrap_or_else(|e| harness_error("write", e));
}

/// The fixture of note 28 section 4.1, signed by `gov-mint` with a founder
/// seed file that stays in `dir` and is given to no node: K_admin founds the
/// session and is its only administrator; dt-alice, dt-bob and dt-carol are
/// approved Members; dt-jo is invited; dt-xavier appears nowhere.
pub struct Minted {
    pub dir: PathBuf,
    pub founder: String,
    pub genesis: SignedGovOp,
    pub roster: Vec<SignedGovOp>,
}

impl Minted {
    pub fn session(&self) -> String {
        ohx(&self.genesis)
    }

    /// The governed configuration of one node signing as `phrase`.
    pub fn env(&self, phrase: &str) -> Vec<(String, String)> {
        vec![
            (
                "GOV_GENESIS".into(),
                serde_json::to_string(&self.genesis).expect("a genesis serializes"),
            ),
            (
                "GOV_OPS".into(),
                serde_json::to_string(&self.roster).expect("operations serialize"),
            ),
            ("MOIRAI_GOV_SEED".into(), phrase.into()),
        ]
    }

    /// The chain file `gov-submit` posts missing parents from.
    pub fn chain_file(&self) -> PathBuf {
        let mut all = vec![self.genesis.clone()];
        all.extend(self.roster.iter().cloned());
        let path = self.dir.join("chain.json");
        write_json(&path, &json!(all));
        path
    }

    /// `gov-mint approve` of K_jo, as Member, after the heads of `view` (a
    /// saved `GET /api/governance`).
    pub fn approve_jo(&self, view: &Value) -> Result<SignedGovOp, String> {
        write_json(&self.dir.join("heads-approve.json"), view);
        let principal = k(JO);
        mint_op(
            &self.dir,
            &[
                "approve",
                "--founder",
                "admin.seed",
                "--principal",
                &principal,
                "--role",
                "member",
                "--after",
                "heads-approve.json",
                "--out",
                "approve-jo.json",
            ],
            "approve-jo.json",
        )
    }
}

pub fn mint_fixture(dir: &Path) -> Result<Minted, String> {
    let kg = mint(dir, &["keygen", "--out", "admin.seed"])?;
    if kg.code != Some(0) {
        return Err(format!(
            "gov-mint keygen exited {:?}: {}",
            kg.code,
            kg.stderr.trim()
        ));
    }
    let founder = kg.last_line();
    let genesis = mint_op(
        dir,
        &[
            "genesis",
            "--founder",
            "admin.seed",
            "--label",
            LABEL,
            "--out",
            "genesis.json",
        ],
        "genesis.json",
    )?;
    let mut previous = ohx(&genesis);
    let mut roster = Vec::new();
    for (i, (verb, phrase)) in [
        ("approve", ALICE),
        ("approve", BOB),
        ("approve", CAROL),
        ("invite", JO),
    ]
    .iter()
    .enumerate()
    {
        let heads = format!("heads{i}.json");
        heads_file(dir, &heads, &[previous.clone()]);
        let out = format!("roster{i}.json");
        let principal = k(phrase);
        let op = mint_op(
            dir,
            &[
                verb,
                "--founder",
                "admin.seed",
                "--principal",
                &principal,
                "--role",
                "member",
                "--after",
                &heads,
                "--out",
                &out,
            ],
            &out,
        )?;
        previous = ohx(&op);
        roster.push(op);
    }
    Ok(Minted {
        dir: dir.to_owned(),
        founder,
        genesis,
        roster,
    })
}

/// A finished `gov-submit` run: its exit code and the outcome per target.
pub struct Submitted {
    pub code: Option<i32>,
    pub outcomes: BTreeMap<String, String>,
    pub lines: Vec<Value>,
}

/// `gov-submit --op <op> --chain <chain> --target <url>...`, waited for at
/// most `limit`; killed if it has not settled every target by then.
pub fn submit(
    op: &Path,
    chain: &Path,
    targets: &[String],
    limit: Duration,
) -> Result<Submitted, String> {
    let binary = gov_submit()?;
    let mut command = Command::new(binary);
    command.arg("--op").arg(op).arg("--chain").arg(chain);
    for target in targets {
        command.arg("--target").arg(target);
    }
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let ran = run_bounded(command, limit)?;
    let lines: Vec<Value> = ran
        .stdout
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    let outcomes = lines
        .iter()
        .filter(|l| l["event"] == json!("done"))
        .filter_map(|l| {
            Some((
                l["target"].as_str()?.to_owned(),
                l["outcome"].as_str()?.to_owned(),
            ))
        })
        .collect();
    Ok(Submitted {
        code: ran.code,
        outcomes,
        lines,
    })
}

// -----------------------------------------------------------------------------
// Processes: model_node, and the stranger
// -----------------------------------------------------------------------------

/// What a spec starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Program {
    ModelNode,
    /// This test binary again, on its ignored test `dt14_xavier_stranger_node`.
    Stranger,
}

pub struct Spec {
    pub name: String,
    pub id: String,
    pub program: Program,
    pub env: Vec<(String, String)>,
    /// Names of other specs of the same launch, dialled as peers.
    pub peers: Vec<String>,
    /// `(id, port)` of test peers on loopback.
    pub extra: Vec<(String, u16)>,
}

impl Spec {
    pub fn new(name: &str, id: &str, program: Program, env: Vec<(String, String)>) -> Self {
        Self {
            name: name.into(),
            id: id.into(),
            program,
            env,
            peers: Vec::new(),
            extra: Vec::new(),
        }
    }

    pub fn peers(mut self, names: &[&str]) -> Self {
        self.peers = names.iter().map(|n| n.to_string()).collect();
        self
    }

    pub fn extra(mut self, id: &str, port: u16) -> Self {
        self.extra.push((id.into(), port));
        self
    }
}

pub struct Proc {
    pub name: String,
    pub id: String,
    pub child: Child,
    pub log: PathBuf,
    pub listen: u16,
    pub http: u16,
    pub base: String,
}

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = Command::new("kill")
            .args(["-CONT", &self.child.id().to_string()])
            .status();
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Proc {
    pub fn tail(&self, lines: usize) -> String {
        let text = fs::read_to_string(&self.log).unwrap_or_default();
        let all: Vec<&str> = text.lines().collect();
        all[all.len().saturating_sub(lines)..].join("\n")
    }

    pub fn log_text(&self) -> String {
        fs::read_to_string(&self.log).unwrap_or_default()
    }
}

/// The name of the stranger's test in this binary.
pub const STRANGER_TEST: &str = "dt14_xavier_stranger_node";

/// Start every spec on kernel-chosen ports (`PORTS_FILE`), wait for every
/// ports report, then write every `PEERS_FILE` as `id:127.0.0.1:port`. HTTP
/// binds loopback only (note 28 section 4.1). `Err` names the node that did
/// not report; every process started is killed on the way out.
pub fn launch(dir: &Path, specs: Vec<Spec>) -> Result<Vec<Proc>, String> {
    let mut started: Vec<(Spec, Proc, PathBuf, PathBuf)> = Vec::new();
    for spec in specs {
        let log = dir.join(format!("{}.log", spec.name));
        let ports = dir.join(format!("{}.ports.json", spec.name));
        let peers = dir.join(format!("{}.peers", spec.name));
        let out = fs::File::create(&log).unwrap_or_else(|e| harness_error("log", e));
        let err = out.try_clone().unwrap_or_else(|e| harness_error("log", e));
        let mut command = match spec.program {
            Program::ModelNode => Command::new(model_node()),
            Program::Stranger => {
                let me =
                    std::env::current_exe().unwrap_or_else(|e| harness_error("current_exe", e));
                let mut command = Command::new(me);
                command.args([
                    STRANGER_TEST,
                    "--exact",
                    "--ignored",
                    "--nocapture",
                    "--test-threads=1",
                ]);
                command.env("DT14_STRANGER", "1");
                command
            }
        };
        let child = command
            .current_dir(dir)
            .env("REPLICA_ID", &spec.id)
            .env("LISTEN_PORT", "0")
            .env("HTTP_PORT", "0")
            .env("HTTP_BIND_ADDR", "127.0.0.1")
            .env("PORTS_FILE", &ports)
            .env("PEERS_FILE", &peers)
            .env("LOG_ID", DEFAULT_LOG)
            .env_remove("PEERS")
            .env_remove("BOOTNODE_URL")
            .env_remove("DASHBOARD_URL")
            .env_remove("METAMODEL_PATH")
            .env_remove("METAMODEL_DIR")
            .env_remove("ADVERTISE_ADDR")
            .env_remove("GOV_GENESIS")
            .env_remove("GOV_OPS")
            .env_remove("MOIRAI_GOV_SEED")
            .env_remove("DT14_F1_FILE")
            .env_remove("DT14_STRANGER_PHRASE")
            .envs(spec.env.iter().map(|(a, b)| (a.as_str(), b.as_str())))
            .stdin(Stdio::null())
            .stdout(Stdio::from(out))
            .stderr(Stdio::from(err))
            .spawn()
            .unwrap_or_else(|e| harness_error("spawn", e));
        let proc = Proc {
            name: spec.name.clone(),
            id: spec.id.clone(),
            child,
            log,
            listen: 0,
            http: 0,
            base: String::new(),
        };
        started.push((spec, proc, ports, peers));
    }
    for (spec, proc, ports, _) in started.iter_mut() {
        let pid = proc.child.id();
        let got = wait_for(Duration::from_secs(30), || {
            let text = fs::read_to_string(&*ports).ok()?;
            let v: Value = serde_json::from_str(&text).ok()?;
            if v["pid"].as_u64() != Some(u64::from(pid)) {
                return None;
            }
            Some((
                v["listen_port"].as_u64()? as u16,
                v["http_port"].as_u64()? as u16,
            ))
        });
        match got {
            Some((listen, http)) => {
                proc.listen = listen;
                proc.http = http;
                proc.base = format!("http://127.0.0.1:{http}");
            }
            None => {
                return Err(format!(
                    "{} reported no ports; log: {}",
                    spec.name,
                    proc.tail(20)
                ));
            }
        }
    }
    let names: Vec<String> = started.iter().map(|s| s.0.name.clone()).collect();
    let ids: Vec<String> = started.iter().map(|s| s.0.id.clone()).collect();
    let listens: Vec<u16> = started.iter().map(|s| s.1.listen).collect();
    for (spec, _, _, peers) in &started {
        let mut parts: Vec<String> = Vec::new();
        for peer in &spec.peers {
            let index = names
                .iter()
                .position(|n| n == peer)
                .unwrap_or_else(|| harness_error("launch", format!("no peer {peer}")));
            parts.push(format!("{}:127.0.0.1:{}", ids[index], listens[index]));
        }
        parts.extend(
            spec.extra
                .iter()
                .map(|(id, port)| format!("{id}:127.0.0.1:{port}")),
        );
        let staging = peers.with_extension("staging");
        fs::write(&staging, parts.join(",")).unwrap_or_else(|e| harness_error("peers", e));
        fs::rename(&staging, peers).unwrap_or_else(|e| harness_error("peers", e));
    }
    Ok(started.into_iter().map(|(_, proc, _, _)| proc).collect())
}

/// Write the file the stranger waits on: F1's id, which it then hosts.
pub fn release_stranger(dir: &Path, f1: &str) {
    let path = dir.join("f1.id");
    let staging = path.with_extension("staging");
    fs::write(&staging, f1).unwrap_or_else(|e| harness_error("f1 file", e));
    fs::rename(&staging, &path).unwrap_or_else(|e| harness_error("f1 file", e));
}

// -----------------------------------------------------------------------------
// HTTP
// -----------------------------------------------------------------------------

pub struct Http {
    client: reqwest::blocking::Client,
}

/// DT.164a7 (T-D8): node_diff.sh's record of every answer this client got, one line each;
/// with DT164_HTTP_LOG unset, nothing.
fn dt164_tap(base: &str, method: &str, path: &str, status: u16, text: &str) {
    if let Some(log) = std::env::var_os("DT164_HTTP_LOG") {
        let line = format!("{base} {method} {path} {status} {}\n", json!(text));
        let _ = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(log)
            .and_then(|mut f| f.write_all(line.as_bytes()));
    }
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
                .timeout(Duration::from_secs(10))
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
        dt164_tap(base, "GET", path, status, &text);
        Ok((status, text))
    }

    pub fn get(&self, base: &str, path: &str) -> Result<(u16, Value), String> {
        let (status, text) = self.get_text(base, path)?;
        Ok((status, serde_json::from_str(&text).unwrap_or(Value::Null)))
    }

    /// A POST with no credential of any kind: no authorization header, no
    /// cookie, no origin. What any caller of a node's HTTP port can send.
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
        dt164_tap(base, "POST", path, status, &text);
        Ok((
            status,
            serde_json::from_str(&text).unwrap_or(Value::String(text)),
        ))
    }

    pub fn healthy(&self, p: &Proc) -> bool {
        matches!(self.get(&p.base, "/api/health"), Ok((200, body)) if body["replica_id"] == json!(p.id))
    }

    /// `GET /api/governance` when it answers 200.
    pub fn view(&self, p: &Proc) -> Option<Value> {
        match self.get(&p.base, "/api/governance") {
            Ok((200, body)) => Some(body),
            _ => None,
        }
    }

    pub fn view_status(&self, p: &Proc) -> u16 {
        self.get(&p.base, "/api/governance")
            .map(|(s, _)| s)
            .unwrap_or(0)
    }

    /// `GET /api/model/{f1}/state` as text, when it answers 200.
    pub fn state_text(&self, p: &Proc, f1: &str) -> Option<String> {
        match self.get_text(&p.base, &format!("/api/model/{f1}/state")) {
            Ok((200, text)) => Some(text),
            _ => None,
        }
    }

    pub fn state(&self, p: &Proc, f1: &str) -> Option<Value> {
        self.state_text(p, f1)
            .and_then(|t| serde_json::from_str(&t).ok())
    }

    pub fn metrics(&self, p: &Proc, f1: &str) -> Option<Value> {
        match self.get(&p.base, &format!("/api/model/{f1}/metrics")) {
            Ok((200, body)) => Some(body),
            _ => None,
        }
    }

    /// Create (`model` none) or join F1 under `digest`; answers its id.
    pub fn register(&self, p: &Proc, model: Option<&str>, digest: &str) -> Result<String, String> {
        let body = match model {
            Some(id) => json!({ "model_id": id, "metamodel_id": digest }),
            None => json!({ "metamodel_id": digest }),
        };
        let (status, answer) = self.post(&p.base, "/api/models", &body.to_string())?;
        if !(200..300).contains(&status) {
            return Err(format!("{} answered {status}: {answer}", p.name));
        }
        answer["model_id"]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| format!("{} named no model id: {answer}", p.name))
    }

    /// Submit `op` to F1 at `p`; `Ok` only when answered `success: true`.
    pub fn write(&self, p: &Proc, f1: &str, op: &ModelOp) -> Result<(), String> {
        let body = serde_json::to_string(op).map_err(|e| e.to_string())?;
        let (status, answer) = self.post(&p.base, &format!("/api/model/{f1}/op"), &body)?;
        if status == 200 && answer["success"] == json!(true) {
            Ok(())
        } else {
            Err(format!("{} answered {status}: {answer}", p.name))
        }
    }

    fn control(&self, p: &Proc, path: &str) -> Result<(), String> {
        let (status, answer) = self.post(&p.base, path, "")?;
        if status == 200 && answer["success"] != json!(false) {
            Ok(())
        } else {
            Err(format!("{} {path} answered {status}: {answer}", p.name))
        }
    }

    pub fn pause(&self, p: &Proc, peer: &str) -> Result<(), String> {
        self.control(p, &format!("/api/pause/{peer}"))
    }

    pub fn resume(&self, p: &Proc, peer: &str) -> Result<(), String> {
        self.control(p, &format!("/api/resume/{peer}"))
    }

    pub fn pause_all(&self, p: &Proc) -> Result<(), String> {
        self.control(p, "/api/pause-all")
    }

    pub fn resume_all(&self, p: &Proc) -> Result<(), String> {
        self.control(p, "/api/resume-all")
    }

    /// `(id, status)` of every peer `p` lists on `GET /api/peers`.
    pub fn peers(&self, p: &Proc) -> Vec<(String, String)> {
        self.get(&p.base, "/api/peers")
            .ok()
            .and_then(|(_, body)| {
                body["peers"].as_array().map(|peers| {
                    peers
                        .iter()
                        .filter_map(|peer| {
                            Some((
                                peer["id"].as_str()?.to_owned(),
                                peer["status"].as_str()?.to_owned(),
                            ))
                        })
                        .collect()
                })
            })
            .unwrap_or_default()
    }

    pub fn connected(&self, p: &Proc) -> BTreeSet<String> {
        self.peers(p)
            .into_iter()
            .filter(|(_, s)| s == "Connected")
            .map(|(id, _)| id)
            .collect()
    }
}

/// Wait until every process answers `/api/health` as itself.
pub fn await_health(http: &Http, procs: &[&Proc]) -> Result<(), String> {
    for p in procs {
        if wait_for(Duration::from_secs(30), || http.healthy(p).then_some(())).is_none() {
            return Err(format!("{} never healthy; log: {}", p.name, p.tail(20)));
        }
    }
    Ok(())
}

/// Wait until each `(proc, ids)` lists every id as connected.
pub fn await_mesh(http: &Http, want: &[(&Proc, Vec<String>)]) -> Result<(), String> {
    for (p, ids) in want {
        let ok = wait_for(Duration::from_secs(30), || {
            let got = http.connected(p);
            ids.iter().all(|id| got.contains(id)).then_some(())
        });
        if ok.is_none() {
            return Err(format!(
                "{} connects to {:?}, not all of {:?}",
                p.name,
                http.connected(p),
                ids
            ));
        }
    }
    Ok(())
}

/// Whether a governance view lists `principal` among its members with `role`.
pub fn has_role(view: &Value, principal: &str, role: &str) -> bool {
    view["members"].as_array().is_some_and(|members| {
        members
            .iter()
            .any(|m| m["principal"] == json!(principal) && m["role"] == json!(role))
    })
}

pub fn lists_invited(view: &Value, principal: &str) -> bool {
    view["invited"].as_array().is_some_and(|items| {
        items
            .iter()
            .any(|i| i == &json!(principal) || i["principal"] == json!(principal))
    })
}

/// How many operations of `principal` the view says the gate holds on `log`.
pub fn held_count(view: &Value, log: &str, principal: &str) -> u64 {
    view["held"][log]
        .as_array()
        .and_then(|entries| {
            entries
                .iter()
                .find(|e| e["principal"] == json!(principal))
                .and_then(|e| e["count"].as_u64())
        })
        .unwrap_or(0)
}

/// Whether a document (a state read's JSON) holds `key` with value `"<ch>"`.
pub fn holds(doc: &Value, key: &str) -> bool {
    doc.get(key).is_some_and(|v| v.is_string())
}

// -----------------------------------------------------------------------------
// The poller: every state read of the members, through the whole run
// -----------------------------------------------------------------------------

/// What the poller saw at one node.
#[derive(Clone, Debug, Default)]
pub struct Seen {
    /// State reads answered 200 (an unreadable one counts toward nothing).
    pub polls: u64,
    pub unreadable: u64,
    /// The start (ms since the epoch) of each state read answered 200, in
    /// order: the density floor of ruling R1 (vault `spec/items/DT.14.md`).
    pub read_starts: Vec<u64>,
    /// State reads that contained `X-WAS-HERE`.
    pub x_reads: u64,
    pub first_x: Option<u64>,
    /// State reads that contained one of jo's keys while the view read right
    /// after did not list K_jo as a Member.
    pub j_violations: Vec<String>,
    pub first_jo_member: Option<u64>,
    pub first_early: Option<u64>,
    pub first_after: Option<u64>,
}

impl Seen {
    pub fn first_read(&self) -> Option<u64> {
        self.read_starts.first().copied()
    }

    pub fn last_read(&self) -> Option<u64> {
        self.read_starts.last().copied()
    }

    /// The longest interval between the starts of two consecutive state reads
    /// answered 200, and the start that ends it; `None` under two reads.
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
    handle: Option<thread::JoinHandle<()>>,
}

impl Poller {
    /// Poll each `(name, base)` in turn: `GET /api/model/{f1}/state`, then
    /// `GET /api/governance`. A state read taken before the view read cannot
    /// show a delivery the view read does not already explain: delivery of
    /// jo's work follows the node's own application of `Approve(jo)`, and the
    /// view is monotone.
    pub fn start(targets: Vec<(String, String)>, f1: String, jo: String) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let seen: Arc<Mutex<BTreeMap<String, Seen>>> = Arc::new(Mutex::new(
            targets
                .iter()
                .map(|(n, _)| (n.clone(), Seen::default()))
                .collect(),
        ));
        let (s, m) = (Arc::clone(&stop), Arc::clone(&seen));
        let handle = thread::spawn(move || {
            let client = reqwest::blocking::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .expect("a client");
            while !s.load(Ordering::SeqCst) {
                for (name, base) in &targets {
                    let started = now_ms();
                    let state = client
                        .get(format!("{base}/api/model/{f1}/state"))
                        .send()
                        .ok()
                        .filter(|r| r.status().as_u16() == 200)
                        .and_then(|r| r.text().ok());
                    let view: Option<Value> = client
                        .get(format!("{base}/api/governance"))
                        .send()
                        .ok()
                        .filter(|r| r.status().as_u16() == 200)
                        .and_then(|r| r.json().ok());
                    let at = now_ms();
                    let mut all = m.lock().expect("poller");
                    let entry = all.entry(name.clone()).or_default();
                    let Some(state) = state else {
                        entry.unreadable += 1;
                        continue;
                    };
                    entry.polls += 1;
                    entry.read_starts.push(started);
                    if state.contains(X_MARK) {
                        entry.x_reads += 1;
                        entry.first_x.get_or_insert(at);
                    }
                    let member = view.as_ref().is_some_and(|v| has_role(v, &jo, "Member"));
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
                        entry
                            .j_violations
                            .push(format!("at {at}: jo's work in the state while {what}"));
                    }
                }
                thread::sleep(Duration::from_millis(100));
            }
        });
        Self {
            stop,
            seen,
            handle: Some(handle),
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

    /// Stop once every node has a state read answered 200 that started at or
    /// after `at`, or once `limit` has passed (ruling R1: the reads cover the
    /// window up to FINAL, which the NEVER checks then judge).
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
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for Poller {
    fn drop(&mut self) {
        self.stop();
    }
}

// -----------------------------------------------------------------------------
// The forger: a test peer that answers a state request unsigned
// -----------------------------------------------------------------------------

/// The frame an ungoverned donor sends, with no statement and no signature,
/// for `f1`: what a forwarder that saw the request can send in its place.
pub fn unsigned_answer(f1: &str) -> String {
    let line = json!({
        "type": "StateResponse",
        "statement": null,
        "signature": null,
        "snapshot_bytes": "{}",
        "log": {"encoding": "Plain", "log": "null"},
        "log_id": f1,
    })
    .to_string();
    if let Err(e) = serde_json::from_str::<TransportMessage<ModelOp>>(&line) {
        harness_error(
            "forger",
            format!("the unsigned answer is not a frame of this wire: {e}"),
        );
    }
    line
}

/// A peer that a node dials (it is in the node's `PEERS` under an id the
/// test picks): it reads every line the node writes and answers each
/// `StateRequest` for the log it is told with [`unsigned_answer`], on the same
/// connection. It answers nothing else.
pub struct Forger {
    pub port: u16,
    pub connections: Arc<AtomicUsize>,
    pub requests: Arc<AtomicUsize>,
    pub answered: Arc<AtomicUsize>,
    f1: Arc<Mutex<Option<String>>>,
}

impl Forger {
    pub fn start() -> Self {
        let listener =
            TcpListener::bind("127.0.0.1:0").unwrap_or_else(|e| harness_error("forger", e));
        let port = listener.local_addr().expect("bound").port();
        let connections = Arc::new(AtomicUsize::new(0));
        let requests = Arc::new(AtomicUsize::new(0));
        let answered = Arc::new(AtomicUsize::new(0));
        let f1: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let (c, r, a, f) = (
            Arc::clone(&connections),
            Arc::clone(&requests),
            Arc::clone(&answered),
            Arc::clone(&f1),
        );
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { continue };
                c.fetch_add(1, Ordering::SeqCst);
                let Ok(mut back) = stream.try_clone() else {
                    continue;
                };
                let (r, a, f) = (Arc::clone(&r), Arc::clone(&a), Arc::clone(&f));
                thread::spawn(move || {
                    for line in BufReader::new(stream).lines() {
                        let Ok(line) = line else { break };
                        let Ok(frame) = serde_json::from_str::<Value>(&line) else {
                            continue;
                        };
                        if frame["type"] != json!("StateRequest") {
                            continue;
                        }
                        let target = f.lock().expect("f1").clone();
                        let Some(target) = target else { continue };
                        if frame["log_id"] != json!(target) {
                            continue;
                        }
                        r.fetch_add(1, Ordering::SeqCst);
                        let answer = format!("{}\n", unsigned_answer(&target));
                        if back.write_all(answer.as_bytes()).is_ok() {
                            a.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                    let _ = back.shutdown(Shutdown::Both);
                });
            }
        });
        Self {
            port,
            connections,
            requests,
            answered,
            f1,
        }
    }

    pub fn target(&self, f1: &str) {
        *self.f1.lock().expect("f1") = Some(f1.to_owned());
    }
}

// -----------------------------------------------------------------------------
// The stranger: dt-xavier's writer, without the readiness guard
// -----------------------------------------------------------------------------

fn env_or(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

fn bail(why: impl Display) -> ! {
    eprintln!("[dt14 stranger] {why}");
    std::process::exit(2)
}

/// The body of the stranger's process (see the module documentation). Reads
/// `PORTS_FILE`, `PEERS_FILE`, `LOG_ID` and `REPLICA_ID` as `model_node` does;
/// with `GOV_GENESIS` and `GOV_OPS` it is governed through a plane built from
/// them, never pinned, and signs as `DT14_STRANGER_PHRASE`'s key, which is
/// then its id; it waits for `DT14_F1_FILE` to name the document, hosts it,
/// dials its peers, and runs until it is killed. It enables no state transfer,
/// so it takes the document's history by delta sync from its peers.
pub fn run_stranger_from_env() -> ! {
    let governed = env_or("GOV_GENESIS").is_some();
    let mut plane_key: Option<(SharedPlane, ReplicaKeypair)> = None;
    let replica_id = if governed {
        let genesis: SignedGovOp = serde_json::from_str(&env_or("GOV_GENESIS").unwrap())
            .unwrap_or_else(|e| bail(format!("GOV_GENESIS: {e}")));
        let genesis = GenesisCertificate::from_signed(genesis)
            .unwrap_or_else(|e| bail(format!("GOV_GENESIS: {e}")));
        let plane = SharedPlane::from_genesis(genesis);
        let ops: Vec<SignedGovOp> = serde_json::from_str(&env_or("GOV_OPS").unwrap_or("[]".into()))
            .unwrap_or_else(|e| bail(format!("GOV_OPS: {e}")));
        let merged = plane.merge(ops);
        if !merged.refused().is_empty() {
            bail("GOV_OPS carries refused operations");
        }
        let phrase = env_or("DT14_STRANGER_PHRASE").unwrap_or_else(|| bail("no phrase"));
        let identity = ReplicaKeypair::from_phrase(&phrase);
        let id = identity.public().display_id();
        plane_key = Some((plane, identity));
        id
    } else {
        env_or("REPLICA_ID").unwrap_or_else(|| bail("no REPLICA_ID"))
    };
    let listener = TcpListener::bind("127.0.0.1:0").unwrap_or_else(|e| bail(e));
    let http = TcpListener::bind("127.0.0.1:0").unwrap_or_else(|e| bail(e));
    let listen_port = listener.local_addr().expect("bound").port();
    let http_port = http.local_addr().expect("bound").port();
    let ports = PathBuf::from(env_or("PORTS_FILE").unwrap_or_else(|| bail("no PORTS_FILE")));
    let staging = ports.with_extension("staging");
    fs::write(
        &staging,
        json!({
            "replica_id": replica_id,
            "pid": std::process::id(),
            "listen_port": listen_port,
            "http_port": http_port,
        })
        .to_string(),
    )
    .unwrap_or_else(|e| bail(e));
    fs::rename(&staging, &ports).unwrap_or_else(|e| bail(e));

    let peers_file = PathBuf::from(env_or("PEERS_FILE").unwrap_or_else(|| bail("no PEERS_FILE")));
    let peers_text = wait_for(Duration::from_secs(60), || {
        fs::read_to_string(&peers_file).ok()
    })
    .unwrap_or_else(|| bail("no PEERS_FILE within 60 s"));
    let mut peer_addresses: moirai_network::HashMap<String, String> = Default::default();
    let mut members: Vec<String> = vec![replica_id.clone()];
    for spec in peers_text.trim().split(',').filter(|s| !s.is_empty()) {
        let parts: Vec<&str> = spec.split(':').collect();
        if parts.len() >= 3 {
            members.push(parts[0].to_owned());
            peer_addresses.insert(parts[0].to_owned(), format!("{}:{}", parts[1], parts[2]));
        }
    }
    if governed {
        members.truncate(1);
    }
    let member_refs: Vec<&str> = members.iter().map(String::as_str).collect();
    let log_id = LogId::parse(&env_or("LOG_ID").unwrap_or_else(|| bail("no LOG_ID")))
        .unwrap_or_else(|e| bail(format!("LOG_ID: {e}")));
    let mut node = GNode::<ModelLog>::with_listener_and_log_id(
        replica_id.clone(),
        &member_refs,
        listener,
        peer_addresses,
        log_id,
    );
    node.enable_state_query();
    if let Some((plane, identity)) = plane_key {
        node.subscribe_to_plane(plane, Some(identity));
    }
    node.start_http_on(http);
    let f1_file = PathBuf::from(env_or("DT14_F1_FILE").unwrap_or_else(|| bail("no DT14_F1_FILE")));
    let f1 = wait_for(Duration::from_secs(300), || {
        fs::read_to_string(&f1_file)
            .ok()
            .map(|t| t.trim().to_owned())
    })
    .unwrap_or_else(|| bail("no F1 id within 300 s"));
    let f1 = LogId::parse(&f1).unwrap_or_else(|e| bail(format!("F1 id: {e}")));
    node.host_log(f1.clone())
        .unwrap_or_else(|e| bail(format!("hosting F1: {e}")));
    eprintln!("[dt14 stranger] {replica_id} hosts {f1}; governed {governed}; dialling");
    node.connect();
    node.run();
    bail("the event loop returned")
}

// -----------------------------------------------------------------------------
// Logs
// -----------------------------------------------------------------------------

/// Lines of `p`'s log containing `needle`.
pub fn count_lines(p: &Proc, needle: &str) -> usize {
    p.log_text().lines().filter(|l| l.contains(needle)).count()
}
