//! DT.36 oracle, part 1 (L2): a real captured history for the audit replayer
//! (vault `spec/items/DT.36.md`, sections 2 and 3; note 28 revision 3,
//! sections 5.3 to 5.7; note 25 section 1.4, the history gate).
//!
//! This test does not run the replayer. It produces the history the replayer
//! reads, checks that the history is the one the schedule makes (the run
//! controls, `DT.36 CHECK RUN ...`), and writes a bundle that
//! `tests/dt36/cases.py run` hands to `audit_replay`, untampered and tampered.
//!
//! Four processes on 127.0.0.1, kernel-chosen ports, `MOIRAI_TRANSPORT=tcp`:
//! dt-alice, dt-bob (approved Members) and dt-jo (invited) as governed
//! `model_node` processes, and dt-xavier as DT.14's stranger writer (this
//! binary again, on its ignored test `dt14_xavier_stranger_node`), which
//! signs as K_xavier and is never approved. Seeds of dt-alice, dt-bob and
//! dt-jo are 32 bytes from `/dev/urandom` in scratch files of mode 0600,
//! never printed; dt-admin's seed stays in this process, which signs the
//! genesis, the roster and `Approve(jo)`. dt-xavier's key is DT.14's public
//! test key (`ReplicaKeypair::from_phrase("dt-xavier")`).
//!
//! dt-alice records (`MOIRAI_HISTORY_DIR` on at dt-alice only). The model
//! follows Detune's path: dt-alice creates it with `POST /api/models` naming
//! the JSON CRDT's digest (the node mints the id and writes the `Install`,
//! record 1); dt-bob and dt-jo join it by id; dt-xavier hosts it by id.
//! Schedule, each write awaited at dt-alice:
//!
//!  1. `Install` (dt-alice, local)        record 1
//!  2. `DT36-B1` (dt-bob)                 record 2
//!  3. `DT36-A1` (dt-alice)               record 3
//!  4. `DT36-B2`, `DT36-B3` (dt-bob)      records 4 and 5
//!  5. `X-WAS-HERE` (dt-xavier): held at dt-alice for the whole run
//!  6. `JO-EARLY` (dt-jo, before approval): held at dt-alice
//!  7. `DT36-A2` (dt-alice) while both are held   record 6
//!  8. `Approve(jo)` at dt-alice, dt-bob and dt-jo: dt-alice delivers
//!     `JO-EARLY` in the drain after the apply       record 7
//!  9. `DT36-B4` (dt-bob, after it applied the approval)  record 8
//! 10. `JO-AFTER-APPROVE` (dt-jo)         record 9
//! 11. `DT36-A3` (dt-alice)               record 10
//!
//! Then dt-alice's served state is read (`GET /api/model/{id}/state`, the
//! bytes step 13 must reproduce), dt-alice gets SIGTERM and writes its final
//! checkpoint, and every process is killed by PID.
//!
//! ```bash
//! nice -n 10 cargo build -j 2 -p moirai-interp --features network --example model_node
//! DT36_SCRATCH=<dir> DT36_BUNDLE=<dir> \
//!   nice -n 10 cargo test -j 2 -p moirai-interp --features network --test dt36_audit_replay_l2 \
//!   -- --test-threads=1 --show-output
//! ```
#![cfg(feature = "network")]

mod dt14_common;

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{Read as _, Write as _},
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

use base64::Engine as _;
use dt14_common::{
    Http, JO_AFTER, JO_EARLY, Json, Proc, Program, Spec, X_MARK, XAVIER, json_digest, launch,
    release_stranger, rules_dir, wait_for,
};
use moirai_interp::testing::JSON_DESCRIPTOR;
use moirai_network::governance::{
    Credential, GenesisCertificate, GovOp, Policy, ReplicaKeypair, Role, SignedGovOp,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const HISTORY_ENV: &str = "MOIRAI_HISTORY_DIR";
/// Records dt-alice holds at the end: the schedule's ten deliveries.
const TOTAL: usize = 10;

const REGISTERED: &[&str] = &[
    "C-HELD-X", "C-HELD-JO", "C-DRAIN", "C-SERVED", "C-STOP", "C-HIST", "C-NAMES",
];

/// dt-xavier's stranger: this binary again, started by the run (never by
/// cargo on its own; without `DT14_STRANGER` it returns at once).
#[test]
#[ignore = "dt-xavier's writer process, started by the DT.36 run itself"]
fn dt14_xavier_stranger_node() {
    if std::env::var("DT14_STRANGER").is_err() {
        return;
    }
    dt14_common::run_stranger_from_env();
}

// -----------------------------------------------------------------------------
// Harness
// -----------------------------------------------------------------------------

fn harness_error(context: &str, detail: impl std::fmt::Display) -> ! {
    println!("DT.36 HARNESS ERROR {context}: {detail}");
    panic!("DT.36 harness error in {context}: {detail}");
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
            "DT.36 CHECK RUN {id} {} {detail}",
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
            "DT.36 CASE RUN: {verdict} ({} passed, failed: {:?})",
            self.passed, self.failed
        );
        assert!(self.failed.is_empty(), "DT.36 RUN: {:?}", self.failed);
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
    let base = std::env::var("DT36_SCRATCH")
        .map(PathBuf::from)
        .unwrap_or_else(|_| std::env::temp_dir().join("dt36-scratch"));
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

fn p(k: &ReplicaKeypair) -> String {
    k.public().display_id()
}

/// `GET /api/model/{log}/version`: principal to delivered count.
fn version(http: &Http, node: &Proc, log: &str) -> BTreeMap<String, u64> {
    match http.get(&node.base, &format!("/api/model/{log}/version")) {
        Ok((200, Value::Object(map))) => map
            .into_iter()
            .filter_map(|(k, v)| v.as_u64().map(|n| (k, n)))
            .collect(),
        _ => BTreeMap::new(),
    }
}

fn delivered(http: &Http, node: &Proc, log: &str, who: &str, n: u64) -> bool {
    version(http, node, log).get(who).copied().unwrap_or(0) >= n
}

fn held_of(view: &Value, log: &str, who: &str) -> u64 {
    view["held"][log]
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

fn contains(hay: &[u8], needle: &str) -> bool {
    hay.windows(needle.len()).any(|w| w == needle.as_bytes())
}

// -----------------------------------------------------------------------------
// The history directory, read back
// -----------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct Rec {
    index: u64,
    author: String,
    preimage: Vec<u8>,
    op_digest: String,
}

fn read_records(dir: &Path) -> Result<Vec<Rec>, String> {
    let text = fs::read_to_string(dir.join("records.jsonl"))
        .map_err(|e| format!("no records.jsonl in {}: {e}", dir.display()))?;
    let mut out = Vec::new();
    for (i, line) in text.split_inclusive('\n').enumerate() {
        let Some(line) = line.strip_suffix('\n') else {
            return Err(format!("line {} has no line feed", i + 1));
        };
        let v: Value = serde_json::from_str(line).map_err(|e| format!("line {}: {e}", i + 1))?;
        out.push(Rec {
            index: v["index"].as_u64().ok_or(format!("line {} index", i + 1))?,
            author: v["author"].as_str().unwrap_or_default().to_owned(),
            preimage: base64::engine::general_purpose::STANDARD
                .decode(v["preimage"].as_str().unwrap_or_default())
                .map_err(|e| format!("line {} preimage: {e}", i + 1))?,
            op_digest: v["op_digest"].as_str().unwrap_or_default().to_owned(),
        });
    }
    Ok(out)
}

/// The predecessors a v2 preimage (note 28 section 2.2) names, or `None`
/// when it does not read as one to its last byte.
fn predecessors(b: &[u8]) -> Option<Vec<String>> {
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
    let n = u32_(take(4)?);
    take(n)?;
    let n = u32_(take(4)?);
    take(n)?;
    take(16)?;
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
    (i == b.len()).then_some(preds)
}

// -----------------------------------------------------------------------------
// The run
// -----------------------------------------------------------------------------

#[test]
fn dt36_audit_replay_run() {
    let mut c = Checks::new();
    let blocked = run(&mut c);
    c.finish(blocked);
}

fn run(c: &mut Checks) -> Option<String> {
    let http = Http::new();
    let dir = scratch();
    let bundle = std::env::var("DT36_BUNDLE")
        .map(PathBuf::from)
        .unwrap_or_else(|_| dir.join("bundle"));
    let _ = fs::remove_dir_all(&bundle);
    fs::create_dir_all(bundle.join("history")).unwrap_or_else(|e| harness_error("bundle", e));

    let admin = ReplicaKeypair::from_seed(&urandom_seed());
    let seeds = [
        ("alice", urandom_seed()),
        ("bob", urandom_seed()),
        ("jo", urandom_seed()),
    ];
    for (name, seed) in &seeds {
        write_seed(&dir.join(format!("{name}.seed")), seed);
    }
    let alice_k = ReplicaKeypair::from_seed(&seeds[0].1);
    let bob_k = ReplicaKeypair::from_seed(&seeds[1].1);
    let jo_k = ReplicaKeypair::from_seed(&seeds[2].1);
    let xavier_k = dt14_common::key(XAVIER);
    let (ka, kb, kj, kx) = (p(&alice_k), p(&bob_k), p(&jo_k), p(&xavier_k));
    println!("DT.36 RUN keys: alice {ka}, bob {kb}, jo {kj}, xavier {kx}");

    // The genesis, the roster and Approve(jo), signed here by dt-admin.
    let genesis = GenesisCertificate::create(&admin, "dt36", Policy::default());
    let g = genesis.signed().clone();
    let a_bob = approve(&bob_k, &g, &admin);
    let a_alice = approve(&alice_k, &a_bob, &admin);
    let inv_jo = SignedGovOp::sign(
        GovOp::Invite {
            invitee: jo_k.public(),
            role: Role::Member,
            credential: Credential::Human,
        },
        vec![*a_alice.hash()],
        &admin,
    );
    let apv_jo = approve(&jo_k, &inv_jo, &admin);
    let session = g.hash().to_string();
    let h_inv = inv_jo.hash().to_string();
    let h_apv = apv_jo.hash().to_string();
    let roster = vec![a_bob.clone(), a_alice.clone(), inv_jo.clone()];

    let rules = rules_dir(&dir, false);
    let digest = json_digest();
    let root_alice = dir.join("history-alice");
    let gov_env = || -> Vec<(String, String)> {
        vec![
            (
                "GOV_GENESIS".to_owned(),
                serde_json::to_string(&g).unwrap_or_else(|e| harness_error("genesis", e)),
            ),
            (
                "GOV_OPS".to_owned(),
                serde_json::to_string(&roster).unwrap_or_else(|e| harness_error("roster", e)),
            ),
        ]
    };
    let node_env = |name: &str, history: bool| -> Vec<(String, String)> {
        let mut e = gov_env();
        e.push((
            "MOIRAI_GOV_SEED_FILE".to_owned(),
            dir.join(format!("{name}.seed")).display().to_string(),
        ));
        e.push(("MOIRAI_TRANSPORT".to_owned(), "tcp".to_owned()));
        e.push(("METAMODEL_DIR".to_owned(), rules.display().to_string()));
        if history {
            e.push((HISTORY_ENV.to_owned(), root_alice.display().to_string()));
        }
        e
    };
    // TCP on loopback like the nodes: without it the stranger's node takes
    // the Zenoh default, which listens beyond loopback.
    let mut stranger_env = gov_env();
    stranger_env.push(("MOIRAI_TRANSPORT".to_owned(), "tcp".to_owned()));
    stranger_env.push(("DT14_STRANGER_PHRASE".to_owned(), XAVIER.to_owned()));
    stranger_env.push((
        "DT14_F1_FILE".to_owned(),
        dir.join("f1.id").display().to_string(),
    ));

    let procs = match launch(
        &dir,
        vec![
            Spec::new("alice", &ka, Program::ModelNode, node_env("alice", true))
                .peers(&["bob", "jo", "xavier"]),
            Spec::new("bob", &kb, Program::ModelNode, node_env("bob", false))
                .peers(&["alice", "jo", "xavier"]),
            Spec::new("jo", &kj, Program::ModelNode, node_env("jo", false))
                .peers(&["alice", "bob", "xavier"]),
            Spec::new("xavier", &kx, Program::Stranger, stranger_env)
                .peers(&["alice", "bob", "jo"]),
        ],
    ) {
        Ok(procs) => procs,
        Err(e) => harness_error("launch", e),
    };
    let [alice, bob, jo, xavier] = <[Proc; 4]>::try_from(procs)
        .unwrap_or_else(|_| harness_error("launch", "not four processes"));
    let mut alice = alice;
    let members = [&alice, &bob, &jo];
    if wait_for(Duration::from_secs(30), || {
        (members
            .iter()
            .all(|n| http.healthy(n) && http.connected(n).len() >= 3)
            && http.healthy(&xavier))
        .then_some(())
    })
    .is_none()
    {
        harness_error(
            "start",
            format!(
                "not every node healthy and connected; alice: {}",
                alice.tail(15)
            ),
        );
    }

    let js = Json::new();
    let step = |what: &str, ok: bool| -> Option<String> {
        (!ok).then(|| {
            format!(
                "schedule step {what} did not complete; alice: {}",
                alice.tail(10)
            )
        })
    };
    let write = |node: &Proc, log: &str, key: &str, ch: char| {
        http.write(node, log, &js.put(key, ch)).is_ok()
    };

    // 1: dt-alice creates the model; dt-bob and dt-jo join it; dt-xavier
    // hosts it.
    let model = match http.register(&alice, None, &digest) {
        Ok(model) => model,
        Err(e) => return step(&format!("create ({e})"), false),
    };
    println!("DT.36 RUN model {model}; session {session}; roster head {h_inv}");
    release_stranger(&dir, &model);
    let history = root_alice.join(&model);
    let joins: Vec<Result<String, String>> = [&bob, &jo]
        .iter()
        .map(|n| http.register(n, Some(&model), &digest))
        .collect();
    let at = |node: &Proc, who: &str, n: u64| {
        wait_for(Duration::from_secs(20), || {
            delivered(&http, node, &model, who, n).then_some(())
        })
        .is_some()
    };
    if let Some(b) = step(
        &format!("join {joins:?}"),
        joins.iter().all(|j| j.as_ref() == Ok(&model)) && at(&bob, &ka, 1) && at(&jo, &ka, 1),
    ) {
        return Some(b);
    }

    // 2 to 4: dt-bob and dt-alice, each write seen by the other before the
    // next, and by dt-xavier's writer for the first.
    let xavier_has = |key: &str| {
        wait_for(Duration::from_secs(30), || {
            http.state_text(&xavier, &model)
                .filter(|s| s.contains(key))
                .map(|_| ())
        })
        .is_some()
    };
    if let Some(b) = step(
        "DT36-B1",
        write(&bob, &model, "DT36-B1", 'b') && at(&alice, &kb, 1) && xavier_has("DT36-B1"),
    ) {
        return Some(b);
    }
    if let Some(b) = step(
        "DT36-A1",
        write(&alice, &model, "DT36-A1", 'a') && at(&alice, &ka, 2) && at(&bob, &ka, 2),
    ) {
        return Some(b);
    }
    if let Some(b) = step(
        "DT36-B2, DT36-B3",
        write(&bob, &model, "DT36-B2", 'b')
            && at(&alice, &kb, 2)
            && write(&bob, &model, "DT36-B3", 'b')
            && at(&alice, &kb, 3),
    ) {
        return Some(b);
    }

    // 5: dt-xavier's write, held at dt-alice.
    let x_written = write(&xavier, &model, X_MARK, 'x');
    let held_x = wait_for(Duration::from_secs(15), || {
        http.view(&alice)
            .filter(|v| held_of(v, &model, &kx) >= 1)
            .map(|v| held_of(&v, &model, &kx))
    });
    let alice_state = http.state_text(&alice, &model).unwrap_or_default();
    c.check(
        "C-HELD-X",
        x_written && held_x.is_some() && !alice_state.contains(X_MARK),
        format!(
            "xavier's write accepted by its writer: {x_written}; dt-alice holds {held_x:?} of \
             K_xavier; dt-alice's state holds {X_MARK}: {}",
            alice_state.contains(X_MARK)
        ),
    );

    // 6: JO-EARLY, held at dt-alice.
    if let Some(b) = step("JO-EARLY", write(&jo, &model, JO_EARLY, 'j')) {
        return Some(b);
    }
    let held_jo = wait_for(Duration::from_secs(20), || {
        http.view(&alice)
            .filter(|v| held_of(v, &model, &kj) == 1)
            .map(|v| heads_of(&v))
    });
    c.check(
        "C-HELD-JO",
        held_jo.as_ref() == Some(&vec![h_inv.clone()]) && !delivered(&http, &alice, &model, &kj, 1),
        format!("dt-alice holds JO-EARLY: {}, heads {held_jo:?}", held_jo.is_some()),
    );

    // 7: dt-alice writes while both are held.
    if let Some(b) = step("DT36-A2", write(&alice, &model, "DT36-A2", 'a') && at(&alice, &ka, 3)) {
        return Some(b);
    }

    // 8: Approve(jo) at dt-alice, dt-bob and dt-jo; dt-alice delivers
    // JO-EARLY in the drain after the apply.
    let body = json!({ "ops": [apv_jo] }).to_string();
    let submitted = [&alice, &bob, &jo]
        .iter()
        .all(|n| matches!(http.post(&n.base, "/api/governance", &body), Ok((200, _))));
    if let Some(b) = step("Approve(jo)", submitted && at(&alice, &kj, 1)) {
        return Some(b);
    }
    let alice_heads = http.view(&alice).map(|v| heads_of(&v)).unwrap_or_default();
    c.check(
        "C-DRAIN",
        alice_heads == vec![h_apv.clone()],
        format!("dt-alice delivered JO-EARLY after the apply; heads {alice_heads:?}"),
    );
    let applied = |node: &Proc| {
        wait_for(Duration::from_secs(20), || {
            http.view(node)
                .filter(|v| heads_of(v) == vec![h_apv.clone()])
                .map(|_| ())
        })
        .is_some()
    };

    // 9 to 11.
    if let Some(b) = step(
        "DT36-B4",
        applied(&bob) && write(&bob, &model, "DT36-B4", 'b') && at(&alice, &kb, 4),
    ) {
        return Some(b);
    }
    if let Some(b) = step(
        "JO-AFTER-APPROVE",
        applied(&jo) && write(&jo, &model, JO_AFTER, 'k') && at(&alice, &kj, 2),
    ) {
        return Some(b);
    }
    if let Some(b) = step("DT36-A3", write(&alice, &model, "DT36-A3", 'a') && at(&alice, &ka, 4)) {
        return Some(b);
    }

    // The served bytes at the recorded frontier.
    std::thread::sleep(Duration::from_secs(1));
    let frontier = version(&http, &alice, &model);
    let want_frontier: BTreeMap<String, u64> =
        [(ka.clone(), 4), (kb.clone(), 4), (kj.clone(), 2)].into();
    let served = http.state_text(&alice, &model).unwrap_or_default();
    let still_held = http
        .view(&alice)
        .map(|v| held_of(&v, &model, &kx))
        .unwrap_or(0);
    let markers = [
        "DT36-B1", "DT36-A1", "DT36-B2", "DT36-B3", "DT36-A2", JO_EARLY, "DT36-B4", JO_AFTER,
        "DT36-A3",
    ];
    let served_ok = !served.is_empty()
        && markers.iter().all(|m| served.contains(m))
        && !served.contains(X_MARK);
    c.check(
        "C-SERVED",
        frontier == want_frontier && still_held >= 1 && served_ok,
        format!(
            "dt-alice's /version {frontier:?} (want {want_frontier:?}); K_xavier held \
             {still_held}; state ({} bytes) holds every marker and not {X_MARK}: {served_ok}",
            served.len()
        ),
    );
    let after_frontier = version(&http, &alice, &model);

    // SIGTERM: the final checkpoint.
    let _ = Command::new("kill")
        .args(["-TERM", &alice.child.id().to_string()])
        .status();
    let exited = wait_for(Duration::from_secs(10), || {
        alice.child.try_wait().ok().flatten()
    });
    let ckpt = history.join(format!("checkpoint-{TOTAL}.bin"));
    let ckpt_sig = history.join(format!("checkpoint-{TOTAL}.sig"));
    c.check(
        "C-STOP",
        exited.is_some_and(|s| s.code() == Some(0))
            && ckpt.is_file()
            && ckpt_sig.is_file()
            && after_frontier == frontier,
        format!(
            "dt-alice after SIGTERM: {exited:?}; checkpoint-{TOTAL} {}; frontier unchanged \
             since the state read: {}",
            ckpt.is_file(),
            after_frontier == frontier
        ),
    );
    if exited.is_some() {
        // Reaped: `Proc`'s drop would signal a pid that no longer exists.
        std::mem::forget(alice);
    } else {
        let _ = alice.child.kill();
        let _ = alice.child.wait();
        drop(alice);
    }
    // Every other process, by PID, now.
    drop(bob);
    drop(jo);
    drop(xavier);

    // The history read back.
    let records = read_records(&history);
    let want: Vec<(&str, &str)> = vec![
        (ka.as_str(), "Install"),
        (kb.as_str(), "DT36-B1"),
        (ka.as_str(), "DT36-A1"),
        (kb.as_str(), "DT36-B2"),
        (kb.as_str(), "DT36-B3"),
        (ka.as_str(), "DT36-A2"),
        (kj.as_str(), JO_EARLY),
        (kb.as_str(), "DT36-B4"),
        (kj.as_str(), JO_AFTER),
        (ka.as_str(), "DT36-A3"),
    ];
    let shape = records.as_ref().map(|r| {
        r.iter()
            .map(|r| {
                let marker = want
                    .iter()
                    .map(|(_, m)| *m)
                    .find(|m| contains(&r.preimage, m))
                    .unwrap_or("?");
                (r.index, r.author.clone(), marker.to_owned())
            })
            .collect::<Vec<_>>()
    });
    let hist_ok = shape.as_ref().is_ok_and(|s| {
        s.len() == TOTAL
            && s.iter().zip(&want).enumerate().all(|(i, ((index, author, marker), (wa, wm)))| {
                *index == i as u64 + 1 && author == wa && marker == wm
            })
    }) && records
        .as_ref()
        .is_ok_and(|r| r.iter().all(|r| r.author != kx && !contains(&r.preimage, X_MARK)));
    c.check(
        "C-HIST",
        hist_ok,
        format!("dt-alice's records (index, author, marker): {shape:?}"),
    );
    let names = records.as_ref().map(|r| {
        let mut earlier: BTreeSet<String> = BTreeSet::new();
        let mut named = 0usize;
        let mut bad: Vec<u64> = Vec::new();
        for rec in r {
            match predecessors(&rec.preimage) {
                Some(preds) => {
                    named += preds.len();
                    if preds.iter().any(|p| !earlier.contains(p)) {
                        bad.push(rec.index);
                    }
                }
                None => bad.push(rec.index),
            }
            earlier.insert(rec.op_digest.clone());
        }
        (named, bad)
    });
    c.check(
        "C-NAMES",
        names
            .as_ref()
            .is_ok_and(|(named, bad)| *named > 0 && bad.is_empty()),
        format!("(predecessors named, records naming an unknown one): {names:?}"),
    );

    // The bundle `tests/dt36/cases.py run` reads.
    let copy = |name: &str| {
        fs::copy(history.join(name), bundle.join("history").join(name))
            .unwrap_or_else(|e| harness_error("bundle copy", format!("{name}: {e}")));
    };
    if !(history.join("records.jsonl").is_file() && ckpt.is_file() && ckpt_sig.is_file()) {
        return Some("no complete history to bundle".to_owned());
    }
    copy("records.jsonl");
    copy(&format!("checkpoint-{TOTAL}.bin"));
    copy(&format!("checkpoint-{TOTAL}.sig"));
    let ckpt_bytes = fs::read(&ckpt).unwrap_or_else(|e| harness_error("checkpoint", e));
    let put_file = |name: &str, bytes: &[u8]| {
        fs::write(bundle.join(name), bytes)
            .unwrap_or_else(|e| harness_error("bundle write", format!("{name}: {e}")));
    };
    put_file("served.bin", served.as_bytes());
    put_file("rules.json", JSON_DESCRIPTOR.as_bytes());
    let export = |ops: Vec<&SignedGovOp>| json!({ "ops": ops }).to_string();
    put_file(
        "governance.json",
        export(vec![&g, &a_bob, &a_alice, &inv_jo, &apv_jo]).as_bytes(),
    );
    // H8: a DAG rooted at another genesis, whose admin approved K_xavier.
    let attacker = ReplicaKeypair::from_seed(&urandom_seed());
    let g2 = GenesisCertificate::create(&attacker, "dt36", Policy::default())
        .signed()
        .clone();
    let x2 = approve(&xavier_k, &g2, &attacker);
    put_file("governance-h8.json", export(vec![&g2, &x2]).as_bytes());
    // H9: the interior operation dt-alice's early records name removed (so
    // Approve(jo) no longer resolves), and the latest head removed.
    put_file(
        "governance-h9a.json",
        export(vec![&g, &a_bob, &a_alice, &apv_jo]).as_bytes(),
    );
    put_file(
        "governance-h9b.json",
        export(vec![&g, &a_bob, &a_alice, &inv_jo]).as_bytes(),
    );
    let x_op = serde_json::to_vec(&js.put(X_MARK, 'x'))
        .unwrap_or_else(|e| harness_error("xavier op", e));
    put_file("xavier-op.json", &x_op);
    let run = json!({
        "log_id": model,
        "last": TOTAL,
        "recorder": ka,
        "session": session,
        "pin": hex(&sha(&ckpt_bytes)),
        "checkpoint": format!("checkpoint-{TOTAL}.bin"),
        "signature": format!("checkpoint-{TOTAL}.sig"),
        "keys": { "alice": ka, "bob": kb, "jo": kj, "xavier": kx },
        "roster_head": h_inv,
        "approve_jo": h_apv,
        "markers": want.iter().map(|(_, m)| *m).collect::<Vec<_>>(),
        "x_received_after": 5,
        "recorder_seed_file": dir.join("alice.seed").display().to_string(),
        "served_sha256": hex(&sha(served.as_bytes())),
    });
    put_file("run.json", run.to_string().as_bytes());
    // The bundle names keys and hashes only; the seed stays in its 0600
    // file and is never copied or printed.
    if unhex(&hex(&sha(&ckpt_bytes))).is_none() {
        harness_error("pin", "not hex");
    }
    println!(
        "DT.36 RUN bundle {}; pin {}",
        bundle.display(),
        hex(&sha(&ckpt_bytes))
    );
    None
}
