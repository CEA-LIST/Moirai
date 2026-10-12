//! DT.21 oracle harness: governance submission on the Detune JSON CRDT
//! component (vault `spec/items/DT.21.md`; note 28 revision 3, section 4).
//!
//! Oracle code, written by the validator before any implementation. The node
//! under test is `model_node`, started as a process on loopback ports with the
//! governed configuration the spec registers (`GOV_GENESIS`, `GOV_OPS`,
//! `MOIRAI_GOV_SEED`, ported from the generated `network_node` at Arachne
//! `97b841a`), and every assertion goes through HTTP: `POST /api/governance`,
//! `GET /api/governance/ops/{hash}`, `GET /api/governance`. The tools
//! `gov-mint` and `gov-submit` are the binaries of those names that the
//! workspace builds (`cargo build --bin gov-mint --bin gov-submit`).
//!
//! The fixture's keys come from phrases (note 28 section 4.1 allows phrase keys
//! in process tests): K_admin is the founder and the only administrator, and no
//! node is ever given its phrase; every node is given its own phrase alone.
//!
//! Every check prints `DT.21 CHECK <case> <id> PASS|FAIL <detail>`. A setup
//! step that fails is a harness error (`DT.21 HARNESS ERROR`), never a counted
//! check, except where the spec registers the setup itself as a check (a node
//! that does not come up governed is the red reason at the oracle commit, so
//! the `*-up` checks are counted).

#![allow(dead_code)]

use std::{
    collections::BTreeSet,
    fmt::Display,
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use moirai_governance::{
    Credential, GenesisCertificate, GovOp, Policy, ReplicaKeypair, Role, SignedGovOp, TieBreak,
};
use moirai_protocol::governance::hash::Hash;
use serde_json::{json, Value};

// -----------------------------------------------------------------------------
// Checks
// -----------------------------------------------------------------------------

pub fn harness_error(context: &str, detail: impl Display) -> ! {
    panic!("DT.21 HARNESS ERROR {context}: {detail}")
}

pub struct Checks {
    case: String,
    failed: Vec<String>,
    passed: usize,
}

impl Checks {
    pub fn new(case: &str) -> Self {
        println!("DT.21 CASE {case}: begin");
        Self {
            case: case.to_owned(),
            failed: Vec::new(),
            passed: 0,
        }
    }

    pub fn check(&mut self, id: &str, ok: bool, detail: impl Display) -> bool {
        let detail = detail.to_string();
        let detail: String = detail.chars().take(600).collect();
        if ok {
            self.passed += 1;
            println!("DT.21 CHECK {} {id} PASS {detail}", self.case);
        } else {
            self.failed.push(id.to_owned());
            println!("DT.21 CHECK {} {id} FAIL {detail}", self.case);
        }
        ok
    }

    pub fn report(&self, id: &str, detail: impl Display) {
        println!("DT.21 REPORT {} {id} {detail}", self.case);
    }

    /// Mark every id in `ids` failed with one reason: the step they depend on
    /// did not happen. Keeps the count of registered checks fixed.
    pub fn fail_all(&mut self, ids: &[&str], why: &str) {
        for id in ids {
            self.check(id, false, format!("not reached: {why}"));
        }
    }

    pub fn finish(self) {
        if self.failed.is_empty() {
            println!("DT.21 CASE {}: PASS ({} checks)", self.case, self.passed);
        } else {
            println!(
                "DT.21 CASE {}: FAIL ({} of {} checks failed: {})",
                self.case,
                self.failed.len(),
                self.failed.len() + self.passed,
                self.failed.join(" ")
            );
            panic!("DT.21 case {} failed", self.case);
        }
    }
}

// -----------------------------------------------------------------------------
// Keys and operations
// -----------------------------------------------------------------------------

pub const ADMIN: &str = "dt21-admin";
pub const ADMIN2: &str = "dt21-admin2";
pub const ALICE: &str = "dt21-alice";
pub const BOB: &str = "dt21-bob";
pub const CAROL: &str = "dt21-carol";
pub const JO: &str = "dt21-jo";
pub const XAVIER: &str = "dt21-xavier";
pub const OBSERVER: &str = "dt21-observer";
pub const LABEL: &str = "detune-f1";

pub fn key(phrase: &str) -> ReplicaKeypair {
    ReplicaKeypair::from_phrase(phrase)
}

/// The 64-lowercase-hex display form of a phrase's public key: K_x.
pub fn k(phrase: &str) -> String {
    key(phrase).public().display_id()
}

pub fn hx(hash: &Hash) -> String {
    hash.to_string()
}

pub fn ohx(op: &SignedGovOp) -> String {
    op.hash().to_string()
}

pub fn sign(op: GovOp, after: &[Hash], by: &str) -> SignedGovOp {
    SignedGovOp::sign(op, after.to_vec(), &key(by))
}

pub fn invite(phrase: &str, role: Role) -> GovOp {
    GovOp::Invite {
        invitee: key(phrase).public(),
        role,
        credential: Credential::Human,
    }
}

pub fn approve(phrase: &str, role: Role) -> GovOp {
    GovOp::Approve {
        principal: key(phrase).public(),
        role,
        credential: Credential::Human,
    }
}

pub fn revoke(phrase: &str) -> GovOp {
    GovOp::Revoke {
        principal: key(phrase).public(),
    }
}

pub fn succeed(successor: &str, retiring: &str) -> GovOp {
    GovOp::Succeed {
        successor: key(successor).public(),
        credential: Credential::Human,
        retiring: key(retiring).public(),
    }
}

pub fn policy_change(admission: u16) -> GovOp {
    GovOp::PolicyChange {
        policy: Policy::new(admission, 1, 1, TieBreak::DenyPrecedence),
    }
}

/// A genesis and a chain of operations, each naming the one before.
#[derive(Clone)]
pub struct Fixture {
    pub genesis: SignedGovOp,
    pub roster: Vec<SignedGovOp>,
}

impl Fixture {
    pub fn new(founder: &str, label: &str) -> Self {
        let genesis = GenesisCertificate::create(&key(founder), label, Policy::default())
            .signed()
            .clone();
        Self {
            genesis,
            roster: Vec::new(),
        }
    }

    /// Append `op`, signed by `by`, after the current head.
    pub fn then(mut self, op: GovOp, by: &str) -> Self {
        let after = self.head();
        self.roster.push(sign(op, &[after], by));
        self
    }

    pub fn head(&self) -> Hash {
        *self.roster.last().unwrap_or(&self.genesis).hash()
    }

    pub fn session(&self) -> String {
        ohx(&self.genesis)
    }

    pub fn all(&self) -> Vec<SignedGovOp> {
        let mut all = vec![self.genesis.clone()];
        all.extend(self.roster.iter().cloned());
        all
    }

    /// The governed configuration of one node holding this fixture, signing
    /// as `phrase` (never the founder's phrase).
    pub fn env(&self, phrase: &str) -> Vec<(String, String)> {
        self.env_with(phrase, &[])
    }

    /// As [`Fixture::env`], with `extra` appended to the node's `GOV_OPS`.
    pub fn env_with(&self, phrase: &str, extra: &[SignedGovOp]) -> Vec<(String, String)> {
        assert_ne!(phrase, ADMIN, "no node is ever given the founder's phrase");
        let mut ops = self.roster.clone();
        ops.extend(extra.iter().cloned());
        vec![
            (
                "GOV_GENESIS".into(),
                serde_json::to_string(&self.genesis).expect("a genesis serializes"),
            ),
            (
                "GOV_OPS".into(),
                serde_json::to_string(&ops).expect("operations serialize"),
            ),
            ("MOIRAI_GOV_SEED".into(), phrase.into()),
        ]
    }
}

/// The Detune fixture of note 28 section 4.1: K_admin founds and is the only
/// administrator; alice, bob and carol are approved Members; jo is invited.
pub fn detune_fixture() -> Fixture {
    Fixture::new(ADMIN, LABEL)
        .then(approve(ALICE, Role::Member), ADMIN)
        .then(approve(BOB, Role::Member), ADMIN)
        .then(approve(CAROL, Role::Member), ADMIN)
        .then(invite(JO, Role::Member), ADMIN)
}

/// GS3 (note 28 section 4.3): two administrators and an admission quorum of
/// two, jo invited; the node signs as alice, a Member.
pub fn gs3_fixture() -> Fixture {
    Fixture::new(ADMIN, "dt21-gs3")
        .then(approve(ALICE, Role::Member), ADMIN)
        .then(approve(ADMIN2, Role::Admin), ADMIN)
        .then(policy_change(2), ADMIN)
        .then(invite(JO, Role::Member), ADMIN)
}

/// GS5: the default single-admin policy, alice a Member.
pub fn gs5_fixture() -> Fixture {
    Fixture::new(ADMIN, "dt21-gs5").then(approve(ALICE, Role::Member), ADMIN)
}

/// GS6: the default policy, alice and bob Members.
pub fn gs6_fixture() -> Fixture {
    Fixture::new(ADMIN, "dt21-gs6")
        .then(approve(ALICE, Role::Member), ADMIN)
        .then(approve(BOB, Role::Member), ADMIN)
}

// -----------------------------------------------------------------------------
// Expected JSON (note 28 section 4.3, the tagged effect)
// -----------------------------------------------------------------------------

pub fn principal_effect(phrase: &str, view: &str) -> Value {
    json!({"kind": "principal", "principal": k(phrase), "view": view})
}

pub fn policy_effect(admission: u16) -> Value {
    json!({"kind": "policy", "in_force": {
        "admission_quorum": admission, "revocation_quorum": 1,
        "policy_change_quorum": 1, "tie_break": "DenyPrecedence"}})
}

/// `expected` is contained in `actual`: every key of an expected object is
/// present with a contained value; arrays and scalars are equal.
pub fn contains(actual: &Value, expected: &Value) -> bool {
    match (actual, expected) {
        (Value::Object(a), Value::Object(e)) => e
            .iter()
            .all(|(key, ev)| a.get(key).is_some_and(|av| contains(av, ev))),
        _ => actual == expected,
    }
}

/// `field` of `v` is absent or null.
pub fn absent(v: &Value, field: &str) -> bool {
    v.get(field).is_none_or(Value::is_null)
}

/// A principal entry of a view list: a string, or an object with `principal`.
pub fn entry_principal(entry: &Value) -> Option<String> {
    entry
        .as_str()
        .map(str::to_owned)
        .or_else(|| entry["principal"].as_str().map(str::to_owned))
}

pub fn list_has(view: &Value, list: &str, phrase: &str) -> bool {
    let want = k(phrase);
    view[list].as_array().is_some_and(|items| {
        items
            .iter()
            .any(|item| entry_principal(item).as_deref() == Some(want.as_str()))
    })
}

pub fn member_role(view: &Value, phrase: &str) -> Option<String> {
    let want = k(phrase);
    view["members"].as_array().and_then(|items| {
        items
            .iter()
            .find(|item| item["principal"].as_str() == Some(want.as_str()))
            .and_then(|item| item["role"].as_str().map(str::to_owned))
    })
}

pub fn str_set(v: &Value) -> Option<BTreeSet<String>> {
    v.as_array().map(|items| {
        items
            .iter()
            .filter_map(|item| item.as_str().map(str::to_owned))
            .collect()
    })
}

pub fn set_of(items: &[String]) -> BTreeSet<String> {
    items.iter().cloned().collect()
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

/// `model_node`: `MOIRAI_E2E_INTERP_NODE_BIN`, or the one this tree builds
/// (`cargo build -p moirai-interp --features network --example model_node`).
pub fn model_node() -> PathBuf {
    workspace_bin("MOIRAI_E2E_INTERP_NODE_BIN", "debug/examples/model_node")
        .unwrap_or_else(|why| harness_error("model_node", why))
}

/// `gov-mint`: `DT21_GOV_MINT`, or `target/debug/gov-mint`. Missing is a
/// counted failure, not a harness error: at the oracle commit no such
/// binary exists, which is part of what is red.
pub fn gov_mint() -> Result<PathBuf, String> {
    workspace_bin("DT21_GOV_MINT", "debug/gov-mint")
}

pub fn gov_submit() -> Result<PathBuf, String> {
    workspace_bin("DT21_GOV_SUBMIT", "debug/gov-submit")
}

/// A fresh scratch directory for one test: `DT21_SCRATCH/<name>`, or the
/// system temporary directory.
pub fn scratch(name: &str) -> PathBuf {
    let base = std::env::var("DT21_SCRATCH")
        .map(PathBuf::from)
        .unwrap_or_else(|_| std::env::temp_dir().join("dt21-scratch"));
    let dir = base.join(format!("{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap_or_else(|e| harness_error("scratch", e));
    dir
}

// -----------------------------------------------------------------------------
// model_node processes
// -----------------------------------------------------------------------------

/// One node to start. `peers` name other specs of the same launch; `extra`
/// are (id, port) pairs of test peers (an observer).
pub struct NodeSpec {
    pub name: String,
    pub id: String,
    pub env: Vec<(String, String)>,
    pub peers: Vec<String>,
    pub extra: Vec<(String, u16)>,
}

impl NodeSpec {
    /// A governed node signing as `phrase`: its id is K_phrase.
    pub fn governed(name: &str, phrase: &str, env: Vec<(String, String)>) -> Self {
        Self {
            name: name.into(),
            id: k(phrase),
            env,
            peers: Vec::new(),
            extra: Vec::new(),
        }
    }

    pub fn ungoverned(name: &str) -> Self {
        Self {
            name: name.into(),
            id: name.into(),
            env: Vec::new(),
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

pub struct Node {
    pub name: String,
    pub id: String,
    pub child: Child,
    pub log: PathBuf,
    pub listen: u16,
    pub http: u16,
    pub base: String,
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = Command::new("kill")
            .args(["-CONT", &self.child.id().to_string()])
            .status();
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Node {
    pub fn tail(&self, lines: usize) -> String {
        let text = fs::read_to_string(&self.log).unwrap_or_default();
        let all: Vec<&str> = text.lines().collect();
        all[all.len().saturating_sub(lines)..].join("\n")
    }

    pub fn signal(&self, sig: &str) {
        let ok = Command::new("kill")
            .args([sig, &self.child.id().to_string()])
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        if !ok {
            harness_error("signal", format!("kill {sig} {} failed", self.name));
        }
    }
}

pub const LOG_ID: &str = "d21d21d21d21d21d21d21d21d21d21d2";

/// Start every spec (`LISTEN_PORT=0`, `HTTP_PORT=0`, `PORTS_FILE`), wait for
/// every ports file, then write every `PEERS_FILE` as `id:127.0.0.1:port`.
pub fn launch(dir: &Path, specs: Vec<NodeSpec>) -> Vec<Node> {
    let binary = model_node();
    let mut started: Vec<(NodeSpec, Child, PathBuf, PathBuf, PathBuf)> = Vec::new();
    for spec in specs {
        let log = dir.join(format!("{}.log", spec.name));
        let ports = dir.join(format!("{}.ports.json", spec.name));
        let peers = dir.join(format!("{}.peers", spec.name));
        let out = fs::File::create(&log).unwrap_or_else(|e| harness_error("log", e));
        let err = out.try_clone().unwrap_or_else(|e| harness_error("log", e));
        let child = Command::new(&binary)
            .current_dir(dir)
            .env("REPLICA_ID", &spec.id)
            .env("LISTEN_PORT", "0")
            .env("HTTP_PORT", "0")
            .env("PORTS_FILE", &ports)
            .env("PEERS_FILE", &peers)
            .env("LOG_ID", LOG_ID)
            .env_remove("PEERS")
            .env_remove("BOOTNODE_URL")
            .env_remove("DASHBOARD_URL")
            .env_remove("METAMODEL_PATH")
            .env_remove("METAMODEL_DIR")
            .env_remove("ADVERTISE_ADDR")
            .env_remove("GOV_GENESIS")
            .env_remove("GOV_OPS")
            .env_remove("MOIRAI_GOV_SEED")
            .env_remove("HTTP_BIND_ADDR")
            .envs(spec.env.iter().map(|(a, b)| (a.as_str(), b.as_str())))
            .stdin(Stdio::null())
            .stdout(Stdio::from(out))
            .stderr(Stdio::from(err))
            .spawn()
            .unwrap_or_else(|e| harness_error("spawn model_node", e));
        started.push((spec, child, log, ports, peers));
    }
    // Ports.
    let mut reported: Vec<(u16, u16)> = Vec::new();
    for (spec, child, log, ports, _) in started.iter_mut() {
        let pid = child.id();
        let got = wait_for(Duration::from_secs(30), || {
            let text = fs::read_to_string(&*ports).ok()?;
            let v: Value = serde_json::from_str(&text).ok()?;
            if v["pid"].as_u64() != Some(u64::from(pid)) {
                return None;
            }
            let listen = v["listen_port"].as_u64()? as u16;
            let http = v["http_port"].as_u64()? as u16;
            Some((listen, http))
        });
        match got {
            Some(p) => reported.push(p),
            None => {
                let tail = fs::read_to_string(&*log).unwrap_or_default();
                harness_error(
                    "launch",
                    format!("{} reported no ports; log: {}", spec.name, tail),
                )
            }
        }
    }
    let names: Vec<String> = started.iter().map(|s| s.0.name.clone()).collect();
    let ids: Vec<String> = started.iter().map(|s| s.0.id.clone()).collect();
    for (spec, _, _, _, peers) in &started {
        let mut parts: Vec<String> = spec
            .peers
            .iter()
            .map(|peer| {
                let index = names
                    .iter()
                    .position(|n| n == peer)
                    .unwrap_or_else(|| harness_error("launch", format!("no peer {peer}")));
                format!("{}:127.0.0.1:{}", ids[index], reported[index].0)
            })
            .collect();
        parts.extend(
            spec.extra
                .iter()
                .map(|(id, port)| format!("{id}:127.0.0.1:{port}")),
        );
        let staging = peers.with_extension("staging");
        fs::write(&staging, parts.join(",")).unwrap_or_else(|e| harness_error("peers", e));
        fs::rename(&staging, peers).unwrap_or_else(|e| harness_error("peers", e));
    }
    started
        .into_iter()
        .zip(reported)
        .map(|((spec, child, log, _, _), (listen, http))| Node {
            name: spec.name,
            id: spec.id,
            child,
            log,
            listen,
            http,
            base: format!("http://127.0.0.1:{http}"),
        })
        .collect()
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
                .timeout(Duration::from_secs(15))
                .build()
                .unwrap_or_else(|e| harness_error("http client", e)),
        }
    }

    /// GET `path`: the status and the body as JSON (`Null` when it is not).
    pub fn get(&self, base: &str, path: &str) -> Result<(u16, Value), String> {
        let response = self
            .client
            .get(format!("{base}{path}"))
            .send()
            .map_err(|e| e.to_string())?;
        let status = response.status().as_u16();
        let text = response.text().map_err(|e| e.to_string())?;
        Ok((status, serde_json::from_str(&text).unwrap_or(Value::Null)))
    }

    pub fn post_text(&self, base: &str, path: &str, body: &str) -> Result<(u16, Value), String> {
        let response = self
            .client
            .post(format!("{base}{path}"))
            .header("Content-Type", "application/json")
            .body(body.to_owned())
            .send()
            .map_err(|e| e.to_string())?;
        let status = response.status().as_u16();
        let text = response.text().map_err(|e| e.to_string())?;
        Ok((status, serde_json::from_str(&text).unwrap_or(Value::Null)))
    }

    /// `POST /api/governance` with `{"ops": [...]}`.
    pub fn submit(&self, node: &Node, ops: &[&SignedGovOp]) -> Result<(u16, Value), String> {
        let body = json!({ "ops": ops });
        self.post_text(&node.base, "/api/governance", &body.to_string())
    }

    /// The first result of a one-operation submission, or `Null`.
    pub fn submit_one(&self, node: &Node, op: &SignedGovOp) -> (u16, Value) {
        match self.submit(node, &[op]) {
            Ok((status, body)) => (status, body["results"][0].clone()),
            Err(e) => (0, json!({ "transport_error": e })),
        }
    }

    /// `GET /api/governance/ops/{hash}`; `Null` on a transport error.
    pub fn op(&self, node: &Node, hash: &str) -> Value {
        self.get(&node.base, &format!("/api/governance/ops/{hash}"))
            .map(|(_, body)| body)
            .unwrap_or(Value::Null)
    }

    /// `GET /api/governance`, when it answers 200.
    pub fn view(&self, node: &Node) -> Option<Value> {
        match self.get(&node.base, "/api/governance") {
            Ok((200, body)) => Some(body),
            _ => None,
        }
    }

    pub fn healthy(&self, node: &Node) -> bool {
        matches!(self.get(&node.base, "/api/health"), Ok((200, _)))
    }

    pub fn metrics(&self, node: &Node) -> Value {
        self.get(&node.base, "/api/metrics")
            .map(|(_, body)| body)
            .unwrap_or(Value::Null)
    }

    /// The ids `node` lists as `Connected` on `GET /api/peers`.
    pub fn connected(&self, node: &Node) -> BTreeSet<String> {
        self.get(&node.base, "/api/peers")
            .ok()
            .and_then(|(_, body)| {
                body["peers"].as_array().map(|peers| {
                    peers
                        .iter()
                        .filter(|p| p["status"] == json!("Connected"))
                        .filter_map(|p| p["id"].as_str().map(str::to_owned))
                        .collect()
                })
            })
            .unwrap_or_default()
    }
}

/// Wait until every node is healthy; a node that is not is a harness error.
pub fn await_health(http: &Http, nodes: &[&Node]) {
    for node in nodes {
        if wait_for(Duration::from_secs(30), || http.healthy(node).then_some(())).is_none() {
            harness_error(
                "health",
                format!("{} never healthy; log: {}", node.name, node.tail(30)),
            );
        }
    }
}

/// Wait until each `(node, ids)` pair lists every id as connected.
pub fn await_mesh(http: &Http, want: &[(&Node, Vec<String>)]) {
    for (node, ids) in want {
        let ok = wait_for(Duration::from_secs(30), || {
            let got = http.connected(node);
            ids.iter().all(|id| got.contains(id)).then_some(())
        });
        if ok.is_none() {
            harness_error(
                "mesh",
                format!(
                    "{} connects to {:?}, not all of {:?}; log: {}",
                    node.name,
                    http.connected(node),
                    ids,
                    node.tail(20)
                ),
            );
        }
    }
}

/// Wait until `GET /api/governance` answers 200 at every node. Counted by
/// the caller as its `*-up` check: at the oracle commit nothing answers.
pub fn governed_up(http: &Http, nodes: &[&Node]) -> Result<(), String> {
    for node in nodes {
        if wait_for(Duration::from_secs(15), || http.view(node)).is_none() {
            return Err(format!(
                "{} answers {:?} on GET /api/governance",
                node.name,
                http.get(&node.base, "/api/governance")
                    .map(|(s, _)| s)
                    .unwrap_or(0)
            ));
        }
    }
    Ok(())
}

/// Wait until `GET /api/governance/ops/{hash}` at `node` contains `want`.
pub fn await_op(http: &Http, node: &Node, hash: &str, want: &Value, timeout: Duration) -> Value {
    let mut last = Value::Null;
    let got = wait_for(timeout, || {
        last = http.op(node, hash);
        contains(&last, want).then(|| last.clone())
    });
    got.unwrap_or(last)
}

// -----------------------------------------------------------------------------
// The observer: a test peer on the replication network
// -----------------------------------------------------------------------------

/// A peer that a node dials (its id and port are in the node's `PEERS`): it
/// records every line the node writes, and can write lines back on the same
/// connection, which the node reads as frames from this peer.
pub struct Observer {
    pub id: String,
    pub port: u16,
    lines: Arc<Mutex<Vec<String>>>,
    streams: Arc<Mutex<Vec<TcpStream>>>,
}

impl Observer {
    pub fn start(phrase: &str) -> Self {
        let listener =
            TcpListener::bind("127.0.0.1:0").unwrap_or_else(|e| harness_error("observer", e));
        let port = listener.local_addr().expect("bound").port();
        let lines = Arc::new(Mutex::new(Vec::new()));
        let streams = Arc::new(Mutex::new(Vec::new()));
        let (l, s) = (Arc::clone(&lines), Arc::clone(&streams));
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { continue };
                if let Ok(clone) = stream.try_clone() {
                    s.lock().expect("streams").push(clone);
                }
                let l = Arc::clone(&l);
                thread::spawn(move || {
                    for line in BufReader::new(stream).lines() {
                        let Ok(line) = line else { break };
                        l.lock().expect("lines").push(line);
                    }
                });
            }
        });
        Self {
            id: k(phrase),
            port,
            lines,
            streams,
        }
    }

    pub fn connections(&self) -> usize {
        self.streams.lock().expect("streams").len()
    }

    /// `Governance` frames received whose operation hashes to `hash`.
    pub fn governance_frames(&self, hash: &str) -> usize {
        self.lines
            .lock()
            .expect("lines")
            .iter()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|frame| frame["type"] == json!("Governance"))
            .filter(|frame| {
                serde_json::from_value::<SignedGovOp>(frame["op"].clone())
                    .map(|op| ohx(&op) == hash)
                    .unwrap_or(false)
            })
            .count()
    }

    /// Write `{"type":"Governance","op":…}` on every connection a node opened
    /// to this observer: wire intake, as a peer's broadcast arrives.
    pub fn send_governance(&self, op: &SignedGovOp) -> usize {
        let line = format!("{}\n", json!({"type": "Governance", "op": op}));
        let mut written = 0;
        for stream in self.streams.lock().expect("streams").iter_mut() {
            if stream.write_all(line.as_bytes()).is_ok() {
                written += 1;
            }
        }
        written
    }
}

// -----------------------------------------------------------------------------
// Tools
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

/// Run `gov-mint <args>` inside a network namespace with no route out
/// (`bwrap --unshare-net`), with `dir` writable, and wait at most 20 s.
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

/// A running `gov-submit`, its stdout read line by line as JSON.
pub struct Submit {
    child: Child,
    lines: Arc<Mutex<Vec<Value>>>,
    pub started_ms: u64,
}

impl Drop for Submit {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Submit {
    /// `gov-submit --op <op> [--chain <chain>] --target <url>...`.
    pub fn start(op: &Path, chain: Option<&Path>, targets: &[String]) -> Result<Self, String> {
        let binary = gov_submit()?;
        let mut command = Command::new(binary);
        command.arg("--op").arg(op);
        if let Some(chain) = chain {
            command.arg("--chain").arg(chain);
        }
        for target in targets {
            command.arg("--target").arg(target);
        }
        let started_ms = now_ms();
        let mut child = command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|e| e.to_string())?;
        let out = child.stdout.take().expect("piped");
        let lines = Arc::new(Mutex::new(Vec::new()));
        let l = Arc::clone(&lines);
        thread::spawn(move || {
            for line in BufReader::new(out).lines() {
                let Ok(line) = line else { break };
                if let Ok(v) = serde_json::from_str::<Value>(&line) {
                    l.lock().expect("lines").push(v);
                }
            }
        });
        Ok(Self {
            child,
            lines,
            started_ms,
        })
    }

    pub fn lines(&self) -> Vec<Value> {
        self.lines.lock().expect("lines").clone()
    }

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

    pub fn await_done(&self, target: &str, timeout: Duration) -> Option<Value> {
        wait_for(timeout, || self.done(target))
    }

    /// The exit code, waiting at most `timeout`; `None` if still running.
    pub fn exit(&mut self, timeout: Duration) -> Option<i32> {
        wait_for(timeout, || {
            self.child
                .try_wait()
                .ok()
                .flatten()
                .map(|s| s.code().unwrap_or(-1))
        })
    }

    pub fn running(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
    }
}

pub fn write_json(path: &Path, value: &Value) {
    fs::write(path, value.to_string()).unwrap_or_else(|e| harness_error("write", e));
}

/// The delays of 4.5 measured on `attempts` of one operation: from each
/// failed attempt's completion to the next attempt's start.
pub fn retry_delays(attempts: &[Value]) -> Vec<i64> {
    attempts
        .windows(2)
        .filter(|w| w[0]["result"] != json!("answer"))
        .map(|w| {
            w[1]["start_ms"].as_i64().unwrap_or(-1_000_000) - w[0]["end_ms"].as_i64().unwrap_or(0)
        })
        .collect()
}

/// The schedule of 4.5: 500, 1000, 2000, 4000, then 4000.
pub fn schedule(n: usize) -> i64 {
    [500, 1000, 2000, 4000].get(n).copied().unwrap_or(4000)
}

pub const DELAY_EARLY_MS: i64 = 20;
pub const DELAY_LATE_MS: i64 = 400;

pub fn delays_ok(delays: &[i64]) -> bool {
    delays.iter().enumerate().all(|(i, d)| {
        let want = schedule(i);
        *d >= want - DELAY_EARLY_MS && *d <= want + DELAY_LATE_MS
    })
}

// -----------------------------------------------------------------------------
// HTTP stubs and the forwarder
// -----------------------------------------------------------------------------

/// One HTTP request read off a stream: method, path, body.
#[derive(Clone, Debug)]
pub struct Request {
    pub method: String,
    pub path: String,
    pub body: String,
    pub raw: Vec<u8>,
}

/// Read one complete HTTP/1.1 request (headers and `Content-Length` body).
pub fn read_request(stream: &mut TcpStream) -> Option<Request> {
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .ok()?;
    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    let header_end = loop {
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        let n = stream.read(&mut buf).ok()?;
        if n == 0 {
            return None;
        }
        raw.extend_from_slice(&buf[..n]);
    };
    let head = String::from_utf8_lossy(&raw[..header_end]).to_string();
    let mut first = head.lines().next()?.split_whitespace();
    let method = first.next()?.to_owned();
    let path = first.next()?.to_owned();
    let length = head
        .lines()
        .find_map(|l| {
            let (name, value) = l.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0);
    while raw.len() < header_end + length {
        let n = stream.read(&mut buf).ok()?;
        if n == 0 {
            return None;
        }
        raw.extend_from_slice(&buf[..n]);
    }
    let body = String::from_utf8_lossy(&raw[header_end..header_end + length]).to_string();
    Some(Request {
        method,
        path,
        body,
        raw,
    })
}

pub fn respond(stream: &mut TcpStream, status: u16, body: &str) {
    let text = format!(
        "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(text.as_bytes());
    let _ = stream.flush();
    let _ = stream.shutdown(Shutdown::Both);
}

/// What a stub does with the next connection.
#[derive(Clone, Debug)]
pub enum Behaviour {
    /// Accept and close at once, reading nothing.
    Drop,
    /// Read the request and never answer; hold the connection.
    Hold,
    /// Answer `{"results": [result, ...]}` with 200, one per operation.
    Answer(Value),
}

/// A stub `POST /api/governance` endpoint whose behaviour per connection is
/// chosen by `script(n, request)`, where `n` counts connections from 0.
/// Each connection a stub accepted: when, and the request it read, if any.
pub type Seen = Arc<Mutex<Vec<(u64, Option<Request>)>>>;

pub struct Stub {
    pub port: u16,
    pub requests: Seen,
    stop: Arc<AtomicBool>,
}

impl Drop for Stub {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(("127.0.0.1", self.port));
    }
}

impl Stub {
    pub fn start<F>(script: F) -> Self
    where
        F: Fn(usize, Option<&Request>) -> Behaviour + Send + 'static,
    {
        let listener =
            TcpListener::bind("127.0.0.1:0").unwrap_or_else(|e| harness_error("stub", e));
        Self::on(listener, script)
    }

    pub fn on<F>(listener: TcpListener, script: F) -> Self
    where
        F: Fn(usize, Option<&Request>) -> Behaviour + Send + 'static,
    {
        let port = listener.local_addr().expect("bound").port();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let (r, s) = (Arc::clone(&requests), Arc::clone(&stop));
        thread::spawn(move || {
            let mut held: Vec<TcpStream> = Vec::new();
            for (n, stream) in listener.incoming().enumerate() {
                if s.load(Ordering::SeqCst) {
                    break;
                }
                let Ok(mut stream) = stream else { continue };
                // Decide on the request when the behaviour needs one.
                match script(n, None) {
                    Behaviour::Drop => {
                        r.lock().expect("requests").push((now_ms(), None));
                        let _ = stream.shutdown(Shutdown::Both);
                    }
                    _ => {
                        let request = read_request(&mut stream);
                        r.lock()
                            .expect("requests")
                            .push((now_ms(), request.clone()));
                        match script(n, request.as_ref()) {
                            Behaviour::Answer(result) => {
                                // One result per operation in the body.
                                let n = request
                                    .as_ref()
                                    .and_then(|r| serde_json::from_str::<Value>(&r.body).ok())
                                    .and_then(|b| b["ops"].as_array().map(Vec::len))
                                    .unwrap_or(1)
                                    .max(1);
                                let results = vec![result; n];
                                respond(
                                    &mut stream,
                                    200,
                                    &json!({ "results": results }).to_string(),
                                )
                            }
                            Behaviour::Hold => held.push(stream),
                            Behaviour::Drop => {
                                let _ = stream.shutdown(Shutdown::Both);
                            }
                        }
                    }
                }
            }
        });
        Self {
            port,
            requests,
            stop,
        }
    }

    pub fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    pub fn count(&self) -> usize {
        self.requests.lock().expect("requests").len()
    }

    /// Hashes of the operations posted, in order, across every request body.
    pub fn posted(&self) -> Vec<String> {
        self.requests
            .lock()
            .expect("requests")
            .iter()
            .filter_map(|(_, r)| r.as_ref())
            .filter_map(|r| serde_json::from_str::<Value>(&r.body).ok())
            .flat_map(|v| v["ops"].as_array().cloned().unwrap_or_default())
            .filter_map(|op| {
                serde_json::from_value::<SignedGovOp>(op)
                    .ok()
                    .map(|op| ohx(&op))
            })
            .collect()
    }
}

pub fn answer(receipt: &str, authority: &str, effect: Value) -> Value {
    json!({"receipt": receipt, "authority": authority, "effect": effect})
}

/// `gate-fwd` of note 28 section 4.6: in `drop` it accepts a connection and
/// closes it without reading or forwarding a byte. Granted a permit of one,
/// it reads the next connection's one complete request, forwards it to
/// `upstream` if it is a `POST /api/governance`, relays the answer, closes,
/// and is back in `drop` before it accepts another connection. Any other
/// request under the permit is dropped and marks the run invalid.
pub struct GateFwd {
    pub port: u16,
    permit: Arc<AtomicUsize>,
    pub forwarded: Arc<Mutex<Vec<Request>>>,
    pub dropped: Arc<AtomicUsize>,
    pub invalid: Arc<Mutex<Vec<String>>>,
}

impl GateFwd {
    pub fn start(upstream: u16) -> Self {
        let listener =
            TcpListener::bind("127.0.0.1:0").unwrap_or_else(|e| harness_error("gate-fwd", e));
        let port = listener.local_addr().expect("bound").port();
        let permit = Arc::new(AtomicUsize::new(0));
        let forwarded = Arc::new(Mutex::new(Vec::new()));
        let dropped = Arc::new(AtomicUsize::new(0));
        let invalid = Arc::new(Mutex::new(Vec::new()));
        let (p, f, d, i) = (
            Arc::clone(&permit),
            Arc::clone(&forwarded),
            Arc::clone(&dropped),
            Arc::clone(&invalid),
        );
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                // One connection at a time, on this thread: the permit is
                // consumed before the next connection is accepted.
                if p.load(Ordering::SeqCst) == 0 {
                    d.fetch_add(1, Ordering::SeqCst);
                    let _ = stream.shutdown(Shutdown::Both);
                    continue;
                }
                p.store(0, Ordering::SeqCst);
                let Some(request) = read_request(&mut stream) else {
                    i.lock()
                        .expect("invalid")
                        .push("an incomplete request under the permit".into());
                    continue;
                };
                if request.method != "POST" || request.path != "/api/governance" {
                    i.lock().expect("invalid").push(format!(
                        "{} {} under the permit",
                        request.method, request.path
                    ));
                    let _ = stream.shutdown(Shutdown::Both);
                    continue;
                }
                let reply = (|| {
                    let mut up = TcpStream::connect(("127.0.0.1", upstream)).ok()?;
                    up.set_read_timeout(Some(Duration::from_secs(10))).ok()?;
                    up.write_all(&request.raw).ok()?;
                    let mut head = Vec::new();
                    let mut buf = [0u8; 4096];
                    let header_end = loop {
                        if let Some(pos) = head.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos + 4;
                        }
                        let n = up.read(&mut buf).ok()?;
                        if n == 0 {
                            return None;
                        }
                        head.extend_from_slice(&buf[..n]);
                    };
                    let text = String::from_utf8_lossy(&head[..header_end]).to_string();
                    let length = text
                        .lines()
                        .find_map(|l| {
                            let (name, value) = l.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().ok())
                                .flatten()
                        })
                        .unwrap_or(0);
                    while head.len() < header_end + length {
                        let n = up.read(&mut buf).ok()?;
                        if n == 0 {
                            break;
                        }
                        head.extend_from_slice(&buf[..n]);
                    }
                    Some(head)
                })();
                f.lock().expect("forwarded").push(request);
                if let Some(reply) = reply {
                    let _ = stream.write_all(&reply);
                }
                let _ = stream.shutdown(Shutdown::Both);
            }
        });
        Self {
            port,
            permit,
            forwarded,
            dropped,
            invalid,
        }
    }

    pub fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    pub fn grant_one(&self) {
        self.permit.store(1, Ordering::SeqCst);
    }

    pub fn forwarded_count(&self) -> usize {
        self.forwarded.lock().expect("forwarded").len()
    }
}
