//! DT.35 oracle, part 2 (L2): history capture at a governed `model_node`
//! (vault `spec/items/DT.35.md`, sections 2 and 3; note 28 revision 3,
//! sections 5.2 to 5.4).
//!
//! Four governed `model_node` processes on 127.0.0.1, kernel-chosen ports,
//! `MOIRAI_TRANSPORT=tcp`, hosting the default log `DEFAULT_LOG` from
//! creation: dt-alice, dt-bob, dt-carol (approved Members) and dt-jo
//! (invited). Their seeds are 32 bytes from `/dev/urandom`, written to
//! scratch files of mode 0600 (`MOIRAI_GOV_SEED_FILE`) and never printed;
//! dt-admin's seed stays in this process, which signs the genesis, the roster
//! and `Approve(jo)` itself (no `gov-mint`). dt-carol's key is drawn below
//! dt-alice's, so dt-bob's member table, which the plane fills in principal
//! order, orders dt-carol before dt-alice (note 26 finding 2).
//!
//! Only dt-bob runs with `MOIRAI_HISTORY_DIR`. The schedule, each step
//! awaited at dt-bob before the next:
//!
//! 1. `B-INSTALL`: dt-bob installs the JSON CRDT's rules on the log (local).
//! 2. `DT35-C1` by dt-carol, 3. `DT35-A1` by dt-alice (remote).
//! 4. `DT35-C2` by dt-carol; a forger peer of dt-carol copies the frame
//!    with the marker changed to `DT35-CX` (the signature left as it was) and
//!    sends it to dt-bob, which refuses it as refuted.
//! 5. `DT35-JO` by dt-jo before its approval: dt-bob's gate holds it.
//! 6. `DT35-A2` by dt-alice while it is held.
//! 7. `Approve(jo)`, submitted to every node: dt-bob applies it and delivers
//!    `DT35-JO` in the drain that follows (record 6).
//! 8. `DT35-B2` by dt-bob (local, record 7), then 13 s idle.
//! 9. 70 operations by dt-bob in one batch (records 8 to 77).
//! 10. `DT35-BL` by dt-bob (record 78), then SIGTERM to dt-bob.
//!
//! dt-bob's history directory is then read back and checked against the
//! schedule, the node's own routes and the keys this test minted. The run's
//! description is written to `DT35_RUN_JSON` for `tests/dt35/verify_history.py
//! run`, note 28's own verifier.
//!
//! Every check prints `DT.35 CHECK RUN <id> PASS|FAIL <detail>`; the set of
//! ids is fixed, a check a failed step keeps from running is failed as `not
//! reached`. A fault of the harness is a `DT.35 HARNESS ERROR` (or DT.14's)
//! panic, never a counted check.
//!
//! ```bash
//! nice -n 10 cargo build -j 2 -p moirai-interp --features network --example model_node
//! nice -n 10 cargo test -j 2 -p moirai-interp --features network --test dt35_history_capture_l2 -- --test-threads=1 --show-output
//! ```
#![cfg(feature = "network")]

mod dt14_common;

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{BufRead as _, BufReader, Read as _, Write as _},
    net::{TcpListener, TcpStream},
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use base64::Engine as _;
use dt14_common::{DEFAULT_LOG, Http, Json, Proc, Program, Spec, json_digest, launch, wait_for};
use moirai_interp::ModelOp;
use moirai_interp::testing::JSON_DESCRIPTOR;
use moirai_network::governance::{
    Credential, GenesisCertificate, GovOp, Policy, PublicKey, ReplicaKeypair, Role, Signature,
    SignedGovOp,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const HISTORY_ENV: &str = "MOIRAI_HISTORY_DIR";
const MARK_FORGED: &str = "DT35-CX";
const BURST: usize = 70;
/// Records at dt-bob when the run ends: install, C1, A1, C2, A2, JO, B2,
/// the burst, BL.
const TOTAL: usize = 7 + BURST + 1;

const REGISTERED: &[&str] = &[
    "C-FORGE",
    "C-HELD",
    "C-DRAIN",
    "HELD",
    "CAD-TIME",
    "CAD-COUNT",
    "CAD-TIME2",
    "METRIC",
    "STOP-PRE",
    "STOP-EXIT",
    "STOP-CKPT",
    "REC-COUNT",
    "REC-ORDER",
    "REC-HEADS",
    "REC-DRAINED",
    "REC-REFUSED",
    "REC-ATTESTED",
    "REC-NAMES",
    "CKPT-FINAL",
    "CKPT-ALL",
    "OFF",
];

// -----------------------------------------------------------------------------
// Harness
// -----------------------------------------------------------------------------

fn harness_error(context: &str, detail: impl std::fmt::Display) -> ! {
    println!("DT.35 HARNESS ERROR {context}: {detail}");
    panic!("DT.35 harness error in {context}: {detail}");
}

struct Checks {
    done: BTreeSet<String>,
    failed: Vec<String>,
    passed: usize,
}

impl Checks {
    fn new() -> Self {
        Self {
            done: BTreeSet::new(),
            failed: Vec::new(),
            passed: 0,
        }
    }

    fn check(&mut self, id: &str, ok: bool, detail: impl std::fmt::Display) -> bool {
        if !REGISTERED.contains(&id) || !self.done.insert(id.to_owned()) {
            harness_error("check", format!("{id} unregistered or checked twice"));
        }
        let detail: String = detail.to_string().chars().take(600).collect();
        println!(
            "DT.35 CHECK RUN {id} {} {detail}",
            if ok { "PASS" } else { "FAIL" }
        );
        if ok {
            self.passed += 1;
        } else {
            self.failed.push(id.to_owned());
        }
        ok
    }

    fn finish(mut self, blocked: Option<String>) {
        for id in REGISTERED {
            if !self.done.contains(*id) {
                let why = blocked.clone().unwrap_or_else(|| "not run".to_owned());
                self.check(id, false, format!("not reached: {why}"));
            }
        }
        let verdict = if self.failed.is_empty() {
            "PASS"
        } else {
            "FAIL"
        };
        println!(
            "DT.35 CASE RUN: {verdict} ({} passed, failed: {:?})",
            self.passed, self.failed
        );
        assert!(self.failed.is_empty(), "DT.35 RUN: {:?}", self.failed);
    }
}

fn sha(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    if text.len() % 2 != 0 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).ok())
        .collect()
}

fn scratch() -> PathBuf {
    let base = std::env::var("DT35_SCRATCH")
        .map(PathBuf::from)
        .unwrap_or_else(|_| std::env::temp_dir().join("dt35-scratch"));
    let dir = base.join(format!("run-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap_or_else(|e| harness_error("scratch", e));
    dir
}

/// 32 bytes from the operating system, never printed.
fn urandom_seed() -> [u8; 32] {
    let mut seed = [0u8; 32];
    fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut seed))
        .unwrap_or_else(|e| harness_error("urandom", e));
    seed
}

/// `gov-mint keygen`'s form: 64 lowercase hex and a newline, mode 0600.
fn write_seed(path: &Path, seed: &[u8; 32]) {
    let mut f = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .unwrap_or_else(|e| harness_error("seed file", e));
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))
        .unwrap_or_else(|e| harness_error("seed mode", e));
    f.write_all(format!("{}\n", hex(seed)).as_bytes())
        .unwrap_or_else(|e| harness_error("seed write", e));
}

fn approve(who: &ReplicaKeypair, after: &SignedGovOp, admin: &ReplicaKeypair) -> SignedGovOp {
    SignedGovOp::sign(
        GovOp::Approve {
            principal: who.public(),
            role: Role::Member,
            credential: Credential::Human,
        },
        vec![*after.hash()],
        admin,
    )
}

fn install_op() -> ModelOp {
    ModelOp::Install {
        model_id: DEFAULT_LOG.to_string(),
        metamodel_id: json_digest(),
        descriptor: JSON_DESCRIPTOR.to_string(),
    }
}

/// `GET /api/model/{log}/version`: principal to delivered count.
fn version(http: &Http, p: &Proc) -> BTreeMap<String, u64> {
    match http.get(&p.base, &format!("/api/model/{DEFAULT_LOG}/version")) {
        Ok((200, Value::Object(map))) => map
            .into_iter()
            .filter_map(|(k, v)| v.as_u64().map(|n| (k, n)))
            .collect(),
        _ => BTreeMap::new(),
    }
}

fn delivered(http: &Http, p: &Proc, who: &str, n: u64) -> bool {
    version(http, p).get(who).copied().unwrap_or(0) >= n
}

fn held_of(view: &Value, who: &str) -> u64 {
    view["held"][DEFAULT_LOG]
        .as_array()
        .map(|rows| {
            rows.iter()
                .filter(|r| r["principal"] == json!(who))
                .filter_map(|r| r["count"].as_u64())
                .sum()
        })
        .unwrap_or(0)
}

fn heads_of(view: &Value) -> Vec<String> {
    let mut heads: Vec<String> = view["heads"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|h| h.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    heads.sort();
    heads
}

// -----------------------------------------------------------------------------
// The history directory, read back
// -----------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct Rec {
    index: u64,
    issue: String,
    admission: String,
    log_id: String,
    author: Vec<u8>,
    signature: Vec<u8>,
    preimage: Vec<u8>,
    op_digest: Vec<u8>,
    heads: Vec<String>,
    link: Vec<u8>,
}

/// The complete lines of `records.jsonl`, decoded; `Err` names the first
/// line that does not decode.
fn read_records(dir: &Path) -> Result<Vec<Rec>, String> {
    let text = fs::read_to_string(dir.join("records.jsonl"))
        .map_err(|e| format!("no records.jsonl in {}: {e}", dir.display()))?;
    let mut out = Vec::new();
    for (i, line) in text.split_inclusive('\n').enumerate() {
        let Some(line) = line.strip_suffix('\n') else {
            break; // a line still being written
        };
        let v: Value = serde_json::from_str(line).map_err(|e| format!("line {}: {e}", i + 1))?;
        let hexf = |k: &str| {
            v[k].as_str()
                .and_then(unhex)
                .ok_or(format!("line {} {k}", i + 1))
        };
        out.push(Rec {
            index: v["index"].as_u64().ok_or(format!("line {} index", i + 1))?,
            issue: v["issue"].as_str().unwrap_or_default().to_owned(),
            admission: v["admission"].as_str().unwrap_or_default().to_owned(),
            log_id: v["log_id"].as_str().unwrap_or_default().to_owned(),
            author: hexf("author")?,
            signature: hexf("signature")?,
            preimage: base64::engine::general_purpose::STANDARD
                .decode(v["preimage"].as_str().unwrap_or_default())
                .map_err(|e| format!("line {} preimage: {e}", i + 1))?,
            op_digest: hexf("op_digest")?,
            heads: v["receiver_heads"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|h| h.as_str().map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default(),
            link: hexf("link")?,
        });
    }
    Ok(out)
}

fn checkpoint_numbers(dir: &Path) -> Vec<u64> {
    let mut found: Vec<u64> = fs::read_dir(dir)
        .map(|it| {
            it.filter_map(Result::ok)
                .filter_map(|e| {
                    let name = e.file_name().to_string_lossy().into_owned();
                    name.strip_prefix("checkpoint-")?
                        .strip_suffix(".bin")?
                        .parse()
                        .ok()
                })
                .collect()
        })
        .unwrap_or_default();
    found.sort_unstable();
    found
}

/// A checkpoint file of note 28 section 5.4, parsed here.
#[derive(Debug)]
struct Ckpt {
    log_id: String,
    recorder: Vec<u8>,
    last: u64,
    head: Vec<u8>,
    frontier: BTreeMap<String, u64>,
    version_digest: Vec<u8>,
    rules: Vec<u8>,
    session: Vec<u8>,
    gov_heads: Vec<String>,
}

fn parse_ckpt(b: &[u8]) -> Result<Ckpt, String> {
    let mut i = 0usize;
    let mut take = |n: usize| -> Result<Vec<u8>, String> {
        let out = b.get(i..i + n).ok_or("truncated")?.to_vec();
        i += n;
        Ok(out)
    };
    if take(35)? != b"cea-crdt/detune-history-checkpoint\n" || take(1)? != [1] {
        return Err("tag or version".into());
    }
    let u32_ = |v: Vec<u8>| u32::from_be_bytes(v.try_into().unwrap_or_default()) as usize;
    let u64_ = |v: Vec<u8>| u64::from_be_bytes(v.try_into().unwrap_or_default());
    let len = u32_(take(4)?);
    let log_id = String::from_utf8(take(len)?).map_err(|e| e.to_string())?;
    let recorder = take(32)?;
    let last = u64_(take(8)?);
    let head = take(32)?;
    let mut frontier = BTreeMap::new();
    let mut previous: Option<Vec<u8>> = None;
    for _ in 0..u32_(take(4)?) {
        let key = take(32)?;
        let n = u64_(take(8)?);
        if n == 0 || previous.as_ref().is_some_and(|p| p >= &key) {
            return Err("frontier not canonical".into());
        }
        previous = Some(key.clone());
        frontier.insert(hex(&key), n);
    }
    let version_digest = take(32)?;
    let rules = take(32)?;
    let session = take(32)?;
    let mut gov_heads = Vec::new();
    for _ in 0..u32_(take(4)?) {
        gov_heads.push(hex(&take(32)?));
    }
    drop(take);
    if i != b.len() {
        return Err("trailing bytes".into());
    }
    if gov_heads.is_empty() || gov_heads.windows(2).any(|w| w[0] >= w[1]) {
        return Err("governance heads not canonical".into());
    }
    Ok(Ckpt {
        log_id,
        recorder,
        last,
        head,
        frontier,
        version_digest,
        rules,
        session,
        gov_heads,
    })
}

fn verifies(author: &[u8], message: &[u8], signature: &[u8]) -> bool {
    let (Ok(author), Ok(signature)) = (
        <[u8; 32]>::try_from(author),
        <[u8; 64]>::try_from(signature),
    ) else {
        return false;
    };
    PublicKey::from_bytes(&author, "dt35")
        .is_ok_and(|key| key.verify(message, &Signature::from_bytes(&signature)))
}

/// The fields of a v2 preimage (note 28 section 2.2) this oracle reads.
struct Pre {
    log_id: String,
    origin: String,
    seq: u64,
    preds: Vec<String>,
}

fn parse_pre(b: &[u8]) -> Option<Pre> {
    let mut i = 0usize;
    let mut take = |n: usize| -> Option<Vec<u8>> {
        let out = b.get(i..i + n)?.to_vec();
        i += n;
        Some(out)
    };
    if take(16)? != b"moirai/model/v2\0" || take(1)? != [1] {
        return None;
    }
    let u32_ = |v: Vec<u8>| u32::from_be_bytes(v.try_into().unwrap_or_default()) as usize;
    let u64_ = |v: Vec<u8>| u64::from_be_bytes(v.try_into().unwrap_or_default());
    let n = u32_(take(4)?);
    let log_id = String::from_utf8(take(n)?).ok()?;
    let n = u32_(take(4)?);
    let origin = String::from_utf8(take(n)?).ok()?;
    let seq = u64_(take(8)?);
    let _lamport = take(8)?;
    for _ in 0..u32_(take(4)?) {
        let n = u32_(take(4)?);
        take(n)?;
        take(8)?;
    }
    for _ in 0..u32_(take(4)?) {
        take(32)?;
    }
    let mut preds = Vec::new();
    for _ in 0..u32_(take(4)?) {
        preds.push(hex(&take(32)?));
    }
    let n = u32_(take(4)?);
    take(n)?;
    drop(take);
    (i == b.len()).then_some(Pre {
        log_id,
        origin,
        seq,
        preds,
    })
}

fn contains(hay: &[u8], needle: &str) -> bool {
    hay.windows(needle.len()).any(|w| w == needle.as_bytes())
}

/// Every file named `records.jsonl` or `checkpoint-*` under `dir`, outside
/// `except`.
fn stray_history(dir: &Path, except: &Path, out: &mut Vec<String>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for e in entries.filter_map(Result::ok) {
        let path = e.path();
        if path.starts_with(except) {
            continue;
        }
        if path.is_dir() {
            stray_history(&path, except, out);
        } else {
            let name = e.file_name().to_string_lossy().into_owned();
            if name == "records.jsonl" || name.starts_with("checkpoint-") {
                out.push(path.display().to_string());
            }
        }
    }
}

// -----------------------------------------------------------------------------
// The forger: a peer of dt-carol that copies her `DT35-C2` frame to dt-bob
// with the operation changed and the signature kept
// -----------------------------------------------------------------------------

struct Forger {
    port: u16,
    bob_listen: Arc<Mutex<Option<u16>>>,
    sent: Arc<AtomicUsize>,
}

impl Forger {
    fn start() -> Forger {
        let listener =
            TcpListener::bind("127.0.0.1:0").unwrap_or_else(|e| harness_error("forger bind", e));
        let port = listener.local_addr().expect("bound").port();
        let bob_listen: Arc<Mutex<Option<u16>>> = Arc::new(Mutex::new(None));
        let sent = Arc::new(AtomicUsize::new(0));
        let (bob, count) = (Arc::clone(&bob_listen), Arc::clone(&sent));
        thread::spawn(move || {
            for incoming in listener.incoming() {
                let Ok(stream) = incoming else { continue };
                let (bob, count) = (Arc::clone(&bob), Arc::clone(&count));
                thread::spawn(move || {
                    // Kept open for the run: dt-bob reads the frame from it.
                    let mut to_bob: Option<TcpStream> = None;
                    for line in BufReader::new(stream).lines() {
                        let Ok(line) = line else { break };
                        if !line.contains("DT35-C2") {
                            continue;
                        }
                        let forged = line.replace("DT35-C2", MARK_FORGED);
                        if to_bob.is_none() {
                            let Some(port) = *bob.lock().expect("bob port") else {
                                continue;
                            };
                            let Ok(mut s) = TcpStream::connect(("127.0.0.1", port)) else {
                                continue;
                            };
                            let hello =
                                json!({"type": "Hello", "id": "dt35-forger", "metadata": null});
                            if s.write_all(format!("{hello}\n").as_bytes()).is_err() {
                                continue;
                            }
                            to_bob = Some(s);
                        }
                        if let Some(s) = to_bob.as_mut()
                            && s.write_all(format!("{forged}\n").as_bytes()).is_ok()
                            && s.flush().is_ok()
                        {
                            count.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                    thread::sleep(Duration::from_secs(300));
                    drop(to_bob);
                });
            }
        });
        Forger {
            port,
            bob_listen,
            sent,
        }
    }
}

// -----------------------------------------------------------------------------
// The run
// -----------------------------------------------------------------------------

struct Keys {
    admin: ReplicaKeypair,
    alice: ReplicaKeypair,
    bob: ReplicaKeypair,
    carol: ReplicaKeypair,
    jo: ReplicaKeypair,
    seeds: Vec<(&'static str, [u8; 32])>,
}

/// Fresh keys; dt-carol's public key sorts below dt-alice's, so that the
/// plane, which names its members in key order, puts her first in dt-bob's
/// member table.
fn keys() -> Keys {
    let admin = ReplicaKeypair::from_seed(&urandom_seed());
    let (mut s_alice, mut s_carol) = (urandom_seed(), urandom_seed());
    let pk = |s: &[u8; 32]| *ReplicaKeypair::from_seed(s).public().as_bytes();
    if pk(&s_carol) > pk(&s_alice) {
        std::mem::swap(&mut s_alice, &mut s_carol);
    }
    let (s_bob, s_jo) = (urandom_seed(), urandom_seed());
    Keys {
        admin,
        alice: ReplicaKeypair::from_seed(&s_alice),
        bob: ReplicaKeypair::from_seed(&s_bob),
        carol: ReplicaKeypair::from_seed(&s_carol),
        jo: ReplicaKeypair::from_seed(&s_jo),
        seeds: vec![
            ("alice", s_alice),
            ("bob", s_bob),
            ("carol", s_carol),
            ("jo", s_jo),
        ],
    }
}

fn p(k: &ReplicaKeypair) -> String {
    k.public().display_id()
}

#[test]
fn dt35_history_capture() {
    let mut c = Checks::new();
    let blocked = run(&mut c);
    c.finish(blocked);
}

/// One expected record: its author, local or not, and a marker its
/// preimage carries.
struct Want {
    author: String,
    local: bool,
    marker: String,
}

fn run(c: &mut Checks) -> Option<String> {
    let http = Http::new();
    let dir = scratch();
    let k = keys();
    let (ka, kb, kc, kj) = (p(&k.alice), p(&k.bob), p(&k.carol), p(&k.jo));
    println!(
        "DT.35 RUN keys: alice {ka}, bob {kb}, carol {kc}, jo {kj}; carol < alice: {}",
        kc < ka
    );
    if kc >= ka {
        harness_error("keys", "dt-carol's key does not sort below dt-alice's");
    }
    for (name, seed) in &k.seeds {
        write_seed(&dir.join(format!("{name}.seed")), seed);
    }

    // The genesis, the roster and Approve(jo), signed here by dt-admin.
    let genesis = GenesisCertificate::create(&k.admin, "dt35", Policy::default());
    let g = genesis.signed().clone();
    let a_carol = approve(&k.carol, &g, &k.admin);
    let a_alice = approve(&k.alice, &a_carol, &k.admin);
    let a_bob = approve(&k.bob, &a_alice, &k.admin);
    let inv_jo = SignedGovOp::sign(
        GovOp::Invite {
            invitee: k.jo.public(),
            role: Role::Member,
            credential: Credential::Human,
        },
        vec![*a_bob.hash()],
        &k.admin,
    );
    let apv_jo = approve(&k.jo, &inv_jo, &k.admin);
    let session = g.hash().to_string();
    let h_inv = inv_jo.hash().to_string();
    let h_apv = apv_jo.hash().to_string();
    let roster = vec![a_carol, a_alice, a_bob, inv_jo];

    let rules = dt14_common::rules_dir(&dir, false);
    let history_root = dir.join("history-bob");
    let history = history_root.join(DEFAULT_LOG);
    let env = |name: &str, history: bool| -> Vec<(String, String)> {
        let mut e = vec![
            (
                "GOV_GENESIS".to_owned(),
                serde_json::to_string(&g).unwrap_or_else(|e| harness_error("genesis", e)),
            ),
            (
                "GOV_OPS".to_owned(),
                serde_json::to_string(&roster).unwrap_or_else(|e| harness_error("roster", e)),
            ),
            (
                "MOIRAI_GOV_SEED_FILE".to_owned(),
                dir.join(format!("{name}.seed")).display().to_string(),
            ),
            ("MOIRAI_TRANSPORT".to_owned(), "tcp".to_owned()),
            ("METAMODEL_DIR".to_owned(), rules.display().to_string()),
        ];
        if history {
            e.push((HISTORY_ENV.to_owned(), history_root.display().to_string()));
        }
        e
    };

    let forger = Forger::start();
    let procs = launch(
        &dir,
        vec![
            Spec::new("alice", &ka, Program::ModelNode, env("alice", false))
                .peers(&["bob", "carol", "jo"]),
            Spec::new("bob", &kb, Program::ModelNode, env("bob", true))
                .peers(&["alice", "carol", "jo"]),
            Spec::new("carol", &kc, Program::ModelNode, env("carol", false))
                .peers(&["alice", "bob", "jo"])
                .extra("dt35-forger", forger.port),
            Spec::new("jo", &kj, Program::ModelNode, env("jo", false))
                .peers(&["alice", "bob", "carol"]),
        ],
    )
    .unwrap_or_else(|e| harness_error("launch", e));
    let [alice, bob, carol, jo] = <[Proc; 4]>::try_from(procs)
        .unwrap_or_else(|_| harness_error("launch", "not four processes"));
    let mut bob = bob;
    *forger.bob_listen.lock().expect("bob port") = Some(bob.listen);
    let all = [&alice, &bob, &carol, &jo];
    if wait_for(Duration::from_secs(30), || {
        all.iter()
            .all(|p| http.healthy(p) && http.connected(p).len() >= 3)
            .then_some(())
    })
    .is_none()
    {
        harness_error(
            "start",
            format!(
                "not every node healthy and connected; bob: {}",
                bob.tail(15)
            ),
        );
    }

    let json_ops = Json::new();
    let put = |key: &str, ch: char| json_ops.put(key, ch);
    let step = |what: &str, ok: bool| -> Option<String> {
        (!ok).then(|| {
            format!(
                "schedule step {what} did not complete; bob: {}",
                bob.tail(10)
            )
        })
    };
    let mut wants: Vec<Want> = Vec::new();
    let mut want = |author: &str, local: bool, marker: &str| {
        wants.push(Want {
            author: author.to_owned(),
            local,
            marker: marker.to_owned(),
        })
    };
    let ok_write = |p: &Proc, op: &ModelOp| http.write(p, DEFAULT_LOG, op).is_ok();
    let await_at_bob = |who: &str, n: u64| {
        wait_for(Duration::from_secs(20), || {
            delivered(&http, &bob, who, n).then_some(())
        })
        .is_some()
    };

    // 1 to 3: the install, then one write each by dt-carol and dt-alice.
    if let Some(b) = step(
        "B-INSTALL",
        ok_write(&bob, &install_op())
            && all.iter().all(|p| {
                wait_for(Duration::from_secs(20), || {
                    delivered(&http, p, &kb, 1).then_some(())
                })
                .is_some()
            }),
    ) {
        return Some(b);
    }
    want(&kb, true, "Install");
    if let Some(b) = step(
        "DT35-C1",
        ok_write(&carol, &put("DT35-C1", 'c')) && await_at_bob(&kc, 1),
    ) {
        return Some(b);
    }
    want(&kc, false, "DT35-C1");
    if let Some(b) = step(
        "DT35-A1",
        ok_write(&alice, &put("DT35-A1", 'a')) && await_at_bob(&ka, 1),
    ) {
        return Some(b);
    }
    want(&ka, false, "DT35-A1");

    // 4: dt-carol's second write, and the forged copy at dt-bob.
    let refuted = |v: &Value| v["refuted"][DEFAULT_LOG].as_u64().unwrap_or(0);
    let refuted_before = http.view(&bob).map(|v| refuted(&v)).unwrap_or(0);
    if let Some(b) = step(
        "DT35-C2",
        ok_write(&carol, &put("DT35-C2", 'c')) && await_at_bob(&kc, 2),
    ) {
        return Some(b);
    }
    want(&kc, false, "DT35-C2");
    let refuted_after = wait_for(Duration::from_secs(10), || {
        let n = http.view(&bob).map(|v| refuted(&v)).unwrap_or(0);
        (n > refuted_before && forger.sent.load(Ordering::SeqCst) >= 1).then_some(n)
    });
    let forged_state = http.state_text(&bob, DEFAULT_LOG).unwrap_or_default();
    c.check(
        "C-FORGE",
        refuted_after.is_some()
            && !forged_state.contains(MARK_FORGED)
            && forged_state.contains("DT35-C2"),
        format!(
            "forged frames sent {}, dt-bob's refuted count {refuted_before} -> {refuted_after:?}, \
             state holds DT35-C2 {}, holds {MARK_FORGED} {}",
            forger.sent.load(Ordering::SeqCst),
            forged_state.contains("DT35-C2"),
            forged_state.contains(MARK_FORGED)
        ),
    );

    // 5 and 6: dt-jo's write before its approval, held at dt-bob; dt-alice
    // writes meanwhile.
    if let Some(b) = step("DT35-JO", ok_write(&jo, &put("DT35-JO", 'j'))) {
        return Some(b);
    }
    let held = wait_for(Duration::from_secs(20), || {
        http.view(&bob)
            .filter(|v| held_of(v, &kj) == 1)
            .map(|v| heads_of(&v))
    });
    c.check(
        "C-HELD",
        held.as_ref() == Some(&vec![h_inv.clone()]) && !delivered(&http, &bob, &kj, 1),
        format!(
            "dt-bob holds dt-jo's write: {}, heads {held:?}",
            held.is_some()
        ),
    );
    if let Some(b) = step(
        "DT35-A2",
        ok_write(&alice, &put("DT35-A2", 'a')) && await_at_bob(&ka, 2),
    ) {
        return Some(b);
    }
    want(&ka, false, "DT35-A2");
    let still_held = http.view(&bob).map(|v| held_of(&v, &kj)).unwrap_or(0);
    let so_far = read_records(&history);
    c.check(
        "HELD",
        still_held == 1
            && so_far
                .as_ref()
                .is_ok_and(|r| r.len() == 5 && r.iter().all(|r| hex(&r.author) != kj)),
        match &so_far {
            Ok(r) => format!(
                "while dt-bob holds {still_held} write of dt-jo: {} records, {} by dt-jo",
                r.len(),
                r.iter().filter(|r| hex(&r.author) == kj).count()
            ),
            Err(e) => e.clone(),
        },
    );

    // 7: Approve(jo) at every node; dt-bob delivers the held write in the
    // drain after the apply.
    let body = json!({ "ops": [apv_jo] }).to_string();
    let submitted = [&bob, &alice, &carol, &jo]
        .iter()
        .all(|p| matches!(http.post(&p.base, "/api/governance", &body), Ok((200, _))));
    if let Some(b) = step("Approve(jo)", submitted && await_at_bob(&kj, 1)) {
        return Some(b);
    }
    want(&kj, false, "DT35-JO");
    let bob_heads = http.view(&bob).map(|v| heads_of(&v)).unwrap_or_default();
    c.check(
        "C-DRAIN",
        bob_heads == vec![h_apv.clone()],
        format!("dt-bob delivered dt-jo's write after the apply; heads {bob_heads:?}"),
    );

    // 8: a local write, then 13 s without deliveries.
    if let Some(b) = step(
        "DT35-B2",
        ok_write(&bob, &put("DT35-B2", 'b')) && await_at_bob(&kb, 2),
    ) {
        return Some(b);
    }
    want(&kb, true, "DT35-B2");
    thread::sleep(Duration::from_secs(13));
    let found = checkpoint_numbers(&history);
    c.check(
        "CAD-TIME",
        found.contains(&7),
        format!("13 s after record 7, checkpoints {found:?}"),
    );

    // 9: 70 local operations in one batch.
    let ops: Vec<ModelOp> = (0..BURST)
        .map(|i| put(&format!("DT35-K{i:02}"), 'k'))
        .collect();
    let body = json!({ "ops": ops }).to_string();
    let answer = http.post(&bob.base, &format!("/api/model/{DEFAULT_LOG}/ops"), &body);
    let burst_at = Instant::now();
    if let Some(b) = step(
        "burst",
        matches!(answer, Ok((200, _))) && await_at_bob(&kb, 2 + BURST as u64),
    ) {
        return Some(b);
    }
    for i in 0..BURST {
        want(&kb, true, &format!("DT35-K{i:02}"));
    }
    let counted = wait_for(Duration::from_secs(3), || {
        checkpoint_numbers(&history)
            .into_iter()
            .find(|n| *n >= 7 + 64)
    });
    c.check(
        "CAD-COUNT",
        counted.is_some(),
        format!(
            "{:.1} s after the batch: checkpoints {:?}",
            burst_at.elapsed().as_secs_f64(),
            checkpoint_numbers(&history)
        ),
    );
    let timed = wait_for(Duration::from_secs(13), || {
        checkpoint_numbers(&history)
            .contains(&(7 + BURST as u64))
            .then_some(())
    });
    c.check(
        "CAD-TIME2",
        timed.is_some(),
        format!(
            "{:.1} s after the batch: checkpoints {:?}",
            burst_at.elapsed().as_secs_f64(),
            checkpoint_numbers(&history)
        ),
    );

    // 10: the last write, the node's own reading of it, then SIGTERM.
    if let Some(b) = step(
        "DT35-BL",
        ok_write(&bob, &put("DT35-BL", 'b')) && await_at_bob(&kb, 3 + BURST as u64),
    ) {
        return Some(b);
    }
    want(&kb, true, "DT35-BL");
    let final_version = version(&http, &bob);
    let capture = http
        .get(&bob.base, &format!("/api/model/{DEFAULT_LOG}/capture"))
        .ok()
        .filter(|(s, _)| *s == 200)
        .and_then(|(_, v)| v["version_digest"].as_str().map(str::to_owned));
    let final_heads = http.view(&bob).map(|v| heads_of(&v)).unwrap_or_default();
    let metrics = http.metrics(&bob, DEFAULT_LOG).unwrap_or(Value::Null);
    c.check(
        "METRIC",
        metrics["capture_invariant_broken"] == json!(false),
        format!(
            "capture_invariant_broken: {}",
            metrics
                .get("capture_invariant_broken")
                .cloned()
                .unwrap_or(Value::Null)
        ),
    );
    let before = checkpoint_numbers(&history);
    c.check(
        "STOP-PRE",
        !before.contains(&(TOTAL as u64)),
        format!("before SIGTERM: checkpoints {before:?}"),
    );
    let _ = std::process::Command::new("kill")
        .args(["-TERM", &bob.child.id().to_string()])
        .status();
    let exited = wait_for(Duration::from_secs(10), || {
        bob.child.try_wait().ok().flatten()
    });
    c.check(
        "STOP-EXIT",
        exited.is_some_and(|s| s.code() == Some(0)),
        format!("after SIGTERM: {exited:?}"),
    );
    if exited.is_some() {
        // Reaped: `Proc`'s drop would signal a pid that no longer exists, and
        // `kill`'s complaint would split cargo's `test ... ok` line.
        std::mem::forget(bob);
    }
    let after = checkpoint_numbers(&history);
    c.check(
        "STOP-CKPT",
        after.contains(&(TOTAL as u64)),
        format!("after the stop: checkpoints {after:?}"),
    );

    // The history directory, read back.
    let recs = read_records(&history).unwrap_or_default();
    c.check(
        "REC-COUNT",
        recs.len() == TOTAL,
        format!("{} records, {TOTAL} delivered at dt-bob", recs.len()),
    );
    let mut order_bad: Option<String> = None;
    for (i, w) in wants.iter().enumerate() {
        let Some(r) = recs.get(i) else {
            order_bad = Some(format!("record {} missing", i + 1));
            break;
        };
        let (issue, admission) = if w.local {
            ("local", "local-ungated")
        } else {
            ("remote", "gate-admit")
        };
        let pre = parse_pre(&r.preimage);
        let ok = r.index == i as u64 + 1
            && r.log_id == DEFAULT_LOG
            && hex(&r.author) == w.author
            && r.issue == issue
            && r.admission == admission
            && contains(&r.preimage, &w.marker)
            && pre
                .as_ref()
                .is_some_and(|p| p.log_id == DEFAULT_LOG && p.origin == w.author);
        if !ok {
            order_bad = Some(format!(
                "record {}: index {}, issue {}, admission {}, author {}, carries {}: {}; \
                 expected {issue}/{admission} by {}",
                i + 1,
                r.index,
                r.issue,
                r.admission,
                hex(&r.author),
                w.marker,
                contains(&r.preimage, &w.marker),
                w.author
            ));
            break;
        }
    }
    c.check(
        "REC-ORDER",
        order_bad.is_none() && recs.len() == wants.len(),
        order_bad
            .unwrap_or_else(|| format!("{} records in the schedule's delivery order", wants.len())),
    );
    let heads_bad = recs.iter().position(|r| {
        let want = if r.index <= 5 { &h_inv } else { &h_apv };
        r.heads != vec![want.clone()]
    });
    c.check(
        "REC-HEADS",
        heads_bad.is_none() && !recs.is_empty(),
        match heads_bad {
            Some(i) => format!("record {}: receiver heads {:?}", i + 1, recs[i].heads),
            None => format!("records 1-5 at {h_inv}, 6-{} at {h_apv}", recs.len()),
        },
    );
    let jo_recs: Vec<&Rec> = recs.iter().filter(|r| hex(&r.author) == kj).collect();
    c.check(
        "REC-DRAINED",
        jo_recs.len() == 1
            && jo_recs[0].index == 6
            && jo_recs[0].issue == "remote"
            && jo_recs[0].admission == "gate-admit"
            && jo_recs[0].heads == vec![h_apv.clone()]
            && contains(&jo_recs[0].preimage, "DT35-JO"),
        format!(
            "dt-jo's records: {:?}",
            jo_recs
                .iter()
                .map(|r| (r.index, r.issue.clone(), r.heads.clone()))
                .collect::<Vec<_>>()
        ),
    );
    let forged = recs
        .iter()
        .filter(|r| contains(&r.preimage, MARK_FORGED))
        .count();
    let genuine = recs
        .iter()
        .filter(|r| contains(&r.preimage, "DT35-C2"))
        .count();
    c.check(
        "REC-REFUSED",
        forged == 0 && genuine == 1,
        format!("records carrying {MARK_FORGED}: {forged}; carrying DT35-C2: {genuine}"),
    );
    let attested_bad = recs.iter().position(|r| {
        !(r.op_digest == sha(&r.preimage).to_vec()
            && verifies(&r.author, &r.preimage, &r.signature))
    });
    let alice_verified = recs
        .iter()
        .filter(|r| hex(&r.author) == ka && verifies(&r.author, &r.preimage, &r.signature))
        .count();
    c.check(
        "REC-ATTESTED",
        attested_bad.is_none() && !recs.is_empty() && alice_verified == 2,
        match attested_bad {
            Some(i) => format!("record {}: digest or signature does not verify over its preimage", i + 1),
            None => format!(
                "{} records verify under their authors' signatures, dt-alice's {alice_verified} included",
                recs.len()
            ),
        },
    );
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut naming = 0usize;
    let mut names_bad: Option<String> = None;
    for r in &recs {
        if let Some(pre) = parse_pre(&r.preimage) {
            if !pre.preds.is_empty() {
                naming += 1;
            }
            if let Some(missing) = pre.preds.iter().find(|h| !seen.contains(*h)) {
                names_bad.get_or_insert(format!(
                    "record {} names {missing}, no earlier record's digest",
                    r.index
                ));
            }
            let _ = pre.seq;
        } else {
            names_bad.get_or_insert(format!("record {}: preimage unreadable", r.index));
        }
        seen.insert(hex(&r.op_digest));
    }
    c.check(
        "REC-NAMES",
        names_bad.is_none() && naming >= BURST,
        names_bad.unwrap_or_else(|| {
            format!("{naming} records name predecessors, each an earlier record's operation digest")
        }),
    );

    // Checkpoints: the final one against the node's own routes, every one
    // against the records it covers.
    let rules_digest = json_digest();
    let counts = |n: usize| -> BTreeMap<String, u64> {
        let mut m = BTreeMap::new();
        for r in recs.iter().take(n) {
            *m.entry(hex(&r.author)).or_insert(0) += 1;
        }
        m
    };
    let read_ckpt = |n: u64| -> Result<(Ckpt, bool), String> {
        let bin =
            fs::read(history.join(format!("checkpoint-{n}.bin"))).map_err(|e| e.to_string())?;
        let sig =
            fs::read(history.join(format!("checkpoint-{n}.sig"))).map_err(|e| e.to_string())?;
        let cp = parse_ckpt(&bin)?;
        Ok((cp, verifies(k.bob.public().as_bytes(), &bin, &sig)))
    };
    let final_ok = match read_ckpt(TOTAL as u64) {
        Ok((cp, signed)) => {
            let fields = [
                ("log id", cp.log_id == DEFAULT_LOG),
                ("recorder", hex(&cp.recorder) == kb),
                ("last", cp.last == TOTAL as u64),
                (
                    "head",
                    recs.get(TOTAL - 1).is_some_and(|r| r.link == cp.head),
                ),
                ("frontier = /version", cp.frontier == final_version),
                ("frontier = record counts", cp.frontier == counts(TOTAL)),
                (
                    "version digest = /capture",
                    capture.as_deref() == Some(hex(&cp.version_digest).as_str()),
                ),
                ("rules digest", hex(&cp.rules) == rules_digest),
                ("session", hex(&cp.session) == session),
                (
                    "governance heads",
                    cp.gov_heads == final_heads && cp.gov_heads == vec![h_apv.clone()],
                ),
                ("signature by dt-bob", signed),
            ];
            let bad: Vec<&str> = fields
                .iter()
                .filter(|(_, ok)| !ok)
                .map(|(n, _)| *n)
                .collect();
            Err::<(), String>(if bad.is_empty() {
                String::new()
            } else {
                format!(
                    "fields wrong: {bad:?}; frontier {:?}, /version {final_version:?}",
                    cp.frontier
                )
            })
        }
        Err(e) => Err(format!("checkpoint-{TOTAL}: {e}")),
    };
    let final_detail = final_ok.clone().err().unwrap_or_default();
    c.check(
        "CKPT-FINAL",
        final_detail.is_empty(),
        if final_detail.is_empty() {
            format!("checkpoint-{TOTAL} names every field as the node and the records do")
        } else {
            final_detail
        },
    );
    let numbers = checkpoint_numbers(&history);
    let mut all_bad: Option<String> = None;
    for n in &numbers {
        let verdict = match read_ckpt(*n) {
            Ok((cp, signed)) => {
                let i = *n as usize;
                let ok = cp.last == *n
                    && i <= recs.len()
                    && recs
                        .get(i.wrapping_sub(1))
                        .is_some_and(|r| r.link == cp.head)
                    && cp.frontier == counts(i)
                    && hex(&cp.recorder) == kb
                    && cp.log_id == DEFAULT_LOG
                    && hex(&cp.session) == session
                    && hex(&cp.rules) == rules_digest
                    && cp.gov_heads.iter().all(|h| *h == h_inv || *h == h_apv)
                    && signed;
                (!ok).then(|| format!("checkpoint-{n}: {cp:?}, signed {signed}"))
            }
            Err(e) => Some(format!("checkpoint-{n}: {e}")),
        };
        if verdict.is_some() {
            all_bad = verdict;
            break;
        }
    }
    c.check(
        "CKPT-ALL",
        all_bad.is_none() && !numbers.is_empty(),
        all_bad.unwrap_or_else(|| format!("checkpoints {numbers:?} each cover their prefix")),
    );

    // Capture off elsewhere: no history file outside dt-bob's directory.
    let mut stray = Vec::new();
    stray_history(&dir, &history_root, &mut stray);
    c.check(
        "OFF",
        stray.is_empty(),
        format!("history files outside dt-bob's: {stray:?}"),
    );

    // The run, for note 28's own verifier.
    let run = json!({
        "history_dir": history.display().to_string(),
        "expected_last": TOTAL,
        "recorder": kb,
        "log_id": DEFAULT_LOG,
        "session": session,
    });
    let path = std::env::var("DT35_RUN_JSON")
        .map(PathBuf::from)
        .unwrap_or_else(|_| dir.join("run.json"));
    fs::write(&path, run.to_string()).unwrap_or_else(|e| harness_error("run.json", e));
    println!("DT.35 RUN JSON {}", path.display());
    drop((alice, carol, jo));
    None
}
