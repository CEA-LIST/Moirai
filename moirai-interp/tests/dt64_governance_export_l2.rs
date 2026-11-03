//! DT.64 oracle (L2): a governed `model_node` hands out the signed governance
//! operations it holds, so that `audit_replay`'s `--governance` input is built
//! from the replica alone (vault `spec/items/DT.64.md`; note 28 revision 3,
//! section 5.5; DT.36's step 10).
//!
//! Three governed `model_node` processes on 127.0.0.1, kernel-chosen ports,
//! `MOIRAI_TRANSPORT=tcp`: dt-alice (approved Member, the admin replica: it
//! holds dt-admin's seed in `MOIRAI_GOV_ADMIN_SEED_FILE` and records its
//! history), dt-bob (approved Member, no admin key) and dt-jo (invited).
//! Every seed is 32 bytes from `/dev/urandom` in a scratch file of mode 0600,
//! never printed. The genesis and the roster are minted by `gov-mint` from
//! dt-admin's seed file; `Approve(jo)` is signed at runtime by dt-alice's
//! admin route (`POST /api/governance/approve`), as page 1's Approve does in
//! DT.62, and minted again offline by `gov-mint` after the run, for
//! comparison only.
//!
//! Schedule, each step awaited:
//!
//!  1. dt-alice creates the model (`Install`, local)    record 1
//!  2. `DT64-B1` (dt-bob)                                record 2
//!  3. `DT64-A1` (dt-alice)                              record 3
//!  4. `JO-EARLY` (dt-jo, invited): held at dt-alice
//!  5. `Approve(jo)` through dt-alice's admin route: dt-alice delivers
//!     `JO-EARLY` in the drain after the apply          record 4
//!  6. `JO-AFTER-APPROVE` (dt-jo, after it applied)      record 5
//!  7. `DT64-B2` (dt-bob, after it applied)              record 6
//!  8. P2, an `Invite` signed by dt-admin naming a predecessor P1 that no
//!     node is ever given, submitted to dt-bob: parked there
//!  9. the exports of dt-alice and dt-bob read, with the per-hash lookups
//!     and the exposure probes; dt-alice's served state read
//! 10. SIGTERM to dt-alice (final checkpoint), every process killed by PID
//! 11. `audit_replay` run on dt-alice's history with each export, with
//!     dt-alice's export less the runtime `Approve(jo)`, and with the
//!     operations minted at start only
//!
//! Every check prints `DT.64 CHECK RUN <id> PASS|FAIL <detail>`; the set of
//! ids is fixed, and a check a failed step keeps from running is failed as
//! `not reached`. A fault of the harness is a `DT.64 HARNESS ERROR` (or
//! DT.14's) panic, never a counted check.
//!
//! ```bash
//! nice -n 10 cargo build -j 2 -p moirai-interp --features network --example model_node --example audit_replay
//! nice -n 10 cargo build -j 2 -p gov-mint
//! DT64_SCRATCH=<dir> nice -n 10 cargo test -j 2 -p moirai-interp --features network \
//!   --test dt64_governance_export_l2 -- --test-threads=1 --show-output
//! ```
#![cfg(feature = "network")]

mod dt14_common;

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{Read as _, Write as _},
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::Duration,
};

use base64::Engine as _;
use dt14_common::{
    Http, JO_AFTER, JO_EARLY, Json, Proc, Program, Spec, json_digest, launch, rules_dir,
    run_bounded, wait_for,
};
use moirai_interp::testing::JSON_DESCRIPTOR;
use moirai_network::governance::{Credential, GovOp, ReplicaKeypair, Role, SignedGovOp};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const HISTORY_ENV: &str = "MOIRAI_HISTORY_DIR";
const ADMIN_SEED_ENV: &str = "MOIRAI_GOV_ADMIN_SEED_FILE";
/// Records dt-alice holds at the end: the schedule's six deliveries.
const TOTAL: usize = 6;
const EXPORT: &str = "/api/governance/export";
/// An allowed page under the default list (NW.11), and a foreign one.
const ALLOWED_ORIGIN: &str = "http://127.0.0.1:5173";
const FOREIGN_ORIGIN: &str = "http://dt64.invalid";

const REGISTERED: &[&str] = &[
    "R-HELD",
    "R-ADMIN",
    "R-DRAIN",
    "R-PARKED",
    "R-HIST",
    "R-GAP",
    "EXP-ROUTE",
    "EXP-FORM",
    "EXP-SET",
    "EXP-SAME",
    "EXP-MINT",
    "EXP-VIEW",
    "EXP-PARKED",
    "EXP-NOSECRET",
    "OPS-BYTES",
    "OPS-NONE",
    "EXPO",
    "AUD-ALICE",
    "AUD-BOB",
    "AUD-MISS",
];

// -----------------------------------------------------------------------------
// Harness
// -----------------------------------------------------------------------------

fn harness_error(context: &str, detail: impl std::fmt::Display) -> ! {
    println!("DT.64 HARNESS ERROR {context}: {detail}");
    panic!("DT.64 harness error in {context}: {detail}");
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
        let detail: String = detail.to_string().chars().take(700).collect();
        println!(
            "DT.64 CHECK RUN {id} {} {detail}",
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
            "DT.64 CASE RUN: {verdict} ({} passed, failed: {:?})",
            self.passed, self.failed
        );
        assert!(self.failed.is_empty(), "DT.64 RUN: {:?}", self.failed);
    }
}

fn sha(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn scratch() -> PathBuf {
    let base = std::env::var("DT64_SCRATCH")
        .map(PathBuf::from)
        .unwrap_or_else(|_| std::env::temp_dir().join("dt64-scratch"));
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

fn p(k: &ReplicaKeypair) -> String {
    k.public().display_id()
}

/// A binary of this workspace: the variable, or the shared target's build.
fn built(var: &str, relative: &str) -> PathBuf {
    if let Ok(raw) = std::env::var(var) {
        return PathBuf::from(raw);
    }
    std::env::var("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../target"))
        .join(relative)
}

/// One `gov-mint` signing command, run directly (no namespace): the file it
/// wrote, verbatim, and the hash it printed.
fn gov_mint(dir: &Path, args: &[&str], out: &str) -> (String, String) {
    let mut command = Command::new(built("DT64_GOV_MINT", "debug/gov-mint"));
    command
        .current_dir(dir)
        .args(args)
        .args(["--out", out])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let ran = run_bounded(command, Duration::from_secs(20))
        .unwrap_or_else(|e| harness_error("gov-mint", e));
    if ran.code != Some(0) {
        harness_error(
            "gov-mint",
            format!("{args:?} exited {:?}: {}", ran.code, ran.stderr.trim()),
        );
    }
    let text = fs::read_to_string(dir.join(out)).unwrap_or_else(|e| harness_error("gov-mint", e));
    let op: SignedGovOp =
        serde_json::from_str(&text).unwrap_or_else(|e| harness_error("gov-mint output", e));
    if op.hash().to_string() != ran.last_line() {
        harness_error("gov-mint", "printed hash differs from the file's");
    }
    (text, ran.last_line())
}

fn heads_file(dir: &Path, name: &str, heads: &[&str]) -> String {
    fs::write(dir.join(name), json!({ "heads": heads }).to_string())
        .unwrap_or_else(|e| harness_error("heads file", e));
    name.to_owned()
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
// The export, read independently of the code under test
// -----------------------------------------------------------------------------

/// One export as served: status, content type, body bytes.
struct Served {
    status: u16,
    content_type: String,
    body: String,
}

/// An export decoded through the governance crate's checked door
/// (`SignedGovOp`'s `Deserialize`: the signature verified, the hash
/// recomputed from the canonical preimage), in served order.
struct Decoded {
    ops: Vec<SignedGovOp>,
}

impl Decoded {
    fn read(served: &Served) -> Result<Self, String> {
        if served.status != 200 {
            return Err(format!("export answered {}", served.status));
        }
        let v: Value = serde_json::from_str(&served.body).map_err(|e| format!("not JSON: {e}"))?;
        let items = v["ops"].as_array().ok_or("no `ops` array")?;
        let mut ops = Vec::new();
        for (i, item) in items.iter().enumerate() {
            let op: SignedGovOp = serde_json::from_value(item.clone())
                .map_err(|e| format!("element {i} is not a signed operation: {e}"))?;
            ops.push(op);
        }
        Ok(Self { ops })
    }

    fn hashes(&self) -> BTreeSet<String> {
        self.ops.iter().map(|op| op.hash().to_string()).collect()
    }

    /// Operations no other exported operation names as a predecessor.
    fn frontier(&self) -> Vec<String> {
        let named: BTreeSet<String> = self
            .ops
            .iter()
            .flat_map(|op| op.predecessors().iter().map(|h| h.to_string()))
            .collect();
        let mut out: Vec<String> = self
            .hashes()
            .into_iter()
            .filter(|h| !named.contains(h))
            .collect();
        out.sort();
        out
    }

    /// The registered order, computed here: Kahn's algorithm over the
    /// exported set, the ready operation with the lowest hash first.
    fn registered_order(&self) -> Vec<String> {
        let set = self.hashes();
        let mut outstanding: BTreeMap<String, usize> = BTreeMap::new();
        let mut dependents: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for op in &self.ops {
            let h = op.hash().to_string();
            let preds: Vec<String> = op
                .predecessors()
                .iter()
                .map(|x| x.to_string())
                .filter(|x| set.contains(x))
                .collect();
            for pred in &preds {
                dependents.entry(pred.clone()).or_default().push(h.clone());
            }
            outstanding.insert(h, preds.len());
        }
        let mut ready: BTreeSet<String> = outstanding
            .iter()
            .filter(|(_, n)| **n == 0)
            .map(|(h, _)| h.clone())
            .collect();
        let mut order = Vec::new();
        while let Some(h) = ready.pop_first() {
            for next in dependents.get(&h).into_iter().flatten() {
                if let Some(n) = outstanding.get_mut(next) {
                    *n -= 1;
                    if *n == 0 {
                        ready.insert(next.clone());
                    }
                }
            }
            order.push(h);
        }
        order
    }

    /// The body the registered form gives for this set: `{"ops":[` then
    /// each operation as `serde_json::to_string` writes it (gov-mint's own
    /// encoder), comma-separated, in the registered order, then `]}`.
    fn registered_body(&self) -> Result<String, String> {
        let by_hash: BTreeMap<String, &SignedGovOp> = self
            .ops
            .iter()
            .map(|op| (op.hash().to_string(), op))
            .collect();
        let mut parts = Vec::new();
        for h in self.registered_order() {
            let op = by_hash.get(&h).ok_or("order names an unknown hash")?;
            parts.push(serde_json::to_string(op).map_err(|e| e.to_string())?);
        }
        Ok(format!("{{\"ops\":[{}]}}", parts.join(",")))
    }
}

/// Every spelling of a seed the scan looks for; reported by index only.
fn spellings(seed: &[u8; 32]) -> Vec<String> {
    let lower = hex(seed);
    let upper = lower.to_uppercase();
    let b64 = [
        base64::engine::general_purpose::STANDARD.encode(seed),
        base64::engine::general_purpose::STANDARD_NO_PAD.encode(seed),
        base64::engine::general_purpose::URL_SAFE.encode(seed),
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(seed),
    ];
    let bytes: Vec<String> = seed.iter().map(|b| b.to_string()).collect();
    let mut out = vec![
        lower[..32].to_owned(),
        lower[32..].to_owned(),
        upper[..32].to_owned(),
        upper[32..].to_owned(),
        format!("[{}]", bytes.join(",")),
        format!("[{}]", bytes.join(", ")),
    ];
    out.extend(b64);
    out
}

// -----------------------------------------------------------------------------
// The run
// -----------------------------------------------------------------------------

#[test]
fn dt64_governance_export_run() {
    let mut c = Checks::new();
    let blocked = run(&mut c);
    c.finish(blocked);
}

#[allow(clippy::too_many_lines)]
fn run(c: &mut Checks) -> Option<String> {
    let http = Http::new();
    let raw = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap_or_else(|e| harness_error("http client", e));
    let dir = scratch();
    let revision = std::env::var("DT64_REVISION").unwrap_or_else(|_| "unknown".to_owned());

    let seeds = [
        ("admin", urandom_seed()),
        ("alice", urandom_seed()),
        ("bob", urandom_seed()),
        ("jo", urandom_seed()),
    ];
    for (name, seed) in &seeds {
        write_seed(&dir.join(format!("{name}.seed")), seed);
    }
    let admin_k = ReplicaKeypair::from_seed(&seeds[0].1);
    let alice_k = ReplicaKeypair::from_seed(&seeds[1].1);
    let bob_k = ReplicaKeypair::from_seed(&seeds[2].1);
    let jo_k = ReplicaKeypair::from_seed(&seeds[3].1);
    let (kd, ka, kb, kj) = (p(&admin_k), p(&alice_k), p(&bob_k), p(&jo_k));
    println!("DT.64 RUN keys: admin {kd}, alice {ka}, bob {kb}, jo {kj}");

    // The genesis and the roster, minted by gov-mint from dt-admin's seed.
    let (g_text, h_g) = gov_mint(
        &dir,
        &["genesis", "--founder", "admin.seed", "--label", "dt64"],
        "genesis.json",
    );
    let hf = heads_file(&dir, "heads-g.json", &[&h_g]);
    let (ab_text, h_ab) = gov_mint(
        &dir,
        &[
            "approve", "--founder", "admin.seed", "--principal", &kb, "--role", "member",
            "--after", &hf,
        ],
        "approve-bob.json",
    );
    let hf = heads_file(&dir, "heads-ab.json", &[&h_ab]);
    let (aa_text, h_aa) = gov_mint(
        &dir,
        &[
            "approve", "--founder", "admin.seed", "--principal", &ka, "--role", "member",
            "--after", &hf,
        ],
        "approve-alice.json",
    );
    let hf = heads_file(&dir, "heads-aa.json", &[&h_aa]);
    let (ij_text, h_inv) = gov_mint(
        &dir,
        &[
            "invite", "--founder", "admin.seed", "--principal", &kj, "--role", "member",
            "--after", &hf,
        ],
        "invite-jo.json",
    );
    let minted_at_start = [g_text.clone(), ab_text.clone(), aa_text.clone(), ij_text.clone()];
    // What dt-alice's admin route signs: Approve(jo) at the roster's head.
    let apv_jo = SignedGovOp::sign(
        GovOp::Approve {
            principal: jo_k.public(),
            role: Role::Member,
            credential: Credential::Human,
        },
        vec![
            *serde_json::from_str::<SignedGovOp>(&ij_text)
                .unwrap_or_else(|e| harness_error("invite", e))
                .hash(),
        ],
        &admin_k,
    );
    let h_apv = apv_jo.hash().to_string();
    // P1 is never given to any node; P2 names it, so P2 parks wherever it is
    // submitted.
    let ghost = |after: &SignedGovOp| {
        SignedGovOp::sign(
            GovOp::Invite {
                invitee: ReplicaKeypair::from_seed(&urandom_seed()).public(),
                role: Role::Member,
                credential: Credential::Human,
            },
            vec![*after.hash()],
            &admin_k,
        )
    };
    let p1 = ghost(&apv_jo);
    let p2 = ghost(&p1);
    let (h_p1, h_p2) = (p1.hash().to_string(), p2.hash().to_string());
    let expected: BTreeSet<String> = [&h_g, &h_ab, &h_aa, &h_inv, &h_apv]
        .into_iter()
        .cloned()
        .collect();
    println!(
        "DT.64 RUN genesis {h_g}; roster {h_ab} {h_aa} {h_inv}; approve(jo) {h_apv}; P1 {h_p1}; P2 {h_p2}"
    );

    let rules = rules_dir(&dir, false);
    let digest = json_digest();
    let root_alice = dir.join("history-alice");
    let node_env = |name: &str, alice: bool| -> Vec<(String, String)> {
        let mut e = vec![
            ("GOV_GENESIS".to_owned(), g_text.clone()),
            (
                "GOV_OPS".to_owned(),
                format!("[{},{},{}]", ab_text, aa_text, ij_text),
            ),
            (
                "MOIRAI_GOV_SEED_FILE".to_owned(),
                dir.join(format!("{name}.seed")).display().to_string(),
            ),
            ("MOIRAI_TRANSPORT".to_owned(), "tcp".to_owned()),
            ("METAMODEL_DIR".to_owned(), rules.display().to_string()),
        ];
        if alice {
            e.push((HISTORY_ENV.to_owned(), root_alice.display().to_string()));
            e.push((
                ADMIN_SEED_ENV.to_owned(),
                dir.join("admin.seed").display().to_string(),
            ));
        }
        e
    };

    let procs = match launch(
        &dir,
        vec![
            Spec::new("alice", &ka, Program::ModelNode, node_env("alice", true))
                .peers(&["bob", "jo"]),
            Spec::new("bob", &kb, Program::ModelNode, node_env("bob", false))
                .peers(&["alice", "jo"]),
            Spec::new("jo", &kj, Program::ModelNode, node_env("jo", false))
                .peers(&["alice", "bob"]),
        ],
    ) {
        Ok(procs) => procs,
        Err(e) => harness_error("launch", e),
    };
    let [alice, bob, jo] = <[Proc; 3]>::try_from(procs)
        .unwrap_or_else(|_| harness_error("launch", "not three processes"));
    let mut alice = alice;
    let members = [&alice, &bob, &jo];
    if wait_for(Duration::from_secs(30), || {
        members
            .iter()
            .all(|n| http.healthy(n) && http.connected(n).len() >= 2)
            .then_some(())
    })
    .is_none()
    {
        harness_error(
            "start",
            format!("not every node healthy and connected; alice: {}", alice.tail(15)),
        );
    }

    let js = Json::new();
    let step = |what: &str, ok: bool| -> Option<String> {
        (!ok).then(|| format!("schedule step {what} did not complete; alice: {}", alice.tail(10)))
    };
    let write = |node: &Proc, log: &str, key: &str, ch: char| {
        http.write(node, log, &js.put(key, ch)).is_ok()
    };

    // 1: dt-alice creates the model; dt-bob and dt-jo join it.
    let model = match http.register(&alice, None, &digest) {
        Ok(model) => model,
        Err(e) => return step(&format!("create ({e})"), false),
    };
    println!("DT.64 RUN model {model}");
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

    // 2, 3.
    if let Some(b) = step(
        "DT64-B1",
        write(&bob, &model, "DT64-B1", 'b') && at(&alice, &kb, 1),
    ) {
        return Some(b);
    }
    if let Some(b) = step(
        "DT64-A1",
        write(&alice, &model, "DT64-A1", 'a') && at(&alice, &ka, 2) && at(&bob, &ka, 2),
    ) {
        return Some(b);
    }

    // 4: JO-EARLY, held at dt-alice at the roster's head.
    if let Some(b) = step("JO-EARLY", write(&jo, &model, JO_EARLY, 'j')) {
        return Some(b);
    }
    let held_jo = wait_for(Duration::from_secs(20), || {
        http.view(&alice)
            .filter(|v| held_of(v, &model, &kj) == 1)
            .map(|v| heads_of(&v))
    });
    c.check(
        "R-HELD",
        held_jo.as_ref() == Some(&vec![h_inv.clone()]) && !delivered(&http, &alice, &model, &kj, 1),
        format!("dt-alice holds JO-EARLY: {}, heads {held_jo:?}", held_jo.is_some()),
    );

    // 5: Approve(jo) through dt-alice's admin route.
    let admin = http.post(
        &alice.base,
        "/api/governance/approve",
        &json!({ "principal": kj, "role": "member" }).to_string(),
    );
    let admin_ok = matches!(&admin, Ok((200, v))
        if v["hash"] == json!(h_apv) && v["receipt"] == json!("inserted"));
    c.check(
        "R-ADMIN",
        admin_ok,
        format!("POST /api/governance/approve at dt-alice: {admin:?}; expected hash {h_apv}"),
    );
    let drained = at(&alice, &kj, 1);
    let applied = |node: &Proc| {
        wait_for(Duration::from_secs(20), || {
            http.view(node)
                .filter(|v| heads_of(v) == vec![h_apv.clone()])
                .map(|_| ())
        })
        .is_some()
    };
    let (ra, rb, rj) = (applied(&alice), applied(&bob), applied(&jo));
    c.check(
        "R-DRAIN",
        drained && ra && rb && rj,
        format!(
            "dt-alice delivered JO-EARLY: {drained}; heads [{h_apv}] at alice {ra}, bob {rb}, jo {rj}"
        ),
    );
    if !(admin_ok && drained) {
        return Some(format!("the admin route's Approve(jo) did not land: {admin:?}"));
    }

    // 6, 7.
    if let Some(b) = step(
        "JO-AFTER-APPROVE",
        rj && write(&jo, &model, JO_AFTER, 'k') && at(&alice, &kj, 2),
    ) {
        return Some(b);
    }
    if let Some(b) = step(
        "DT64-B2",
        rb && write(&bob, &model, "DT64-B2", 'b') && at(&alice, &kb, 2),
    ) {
        return Some(b);
    }

    // 8: P2, parked at dt-bob.
    let parked = http.post(
        &bob.base,
        "/api/governance",
        &json!({ "ops": [p2] }).to_string(),
    );
    let parked_ok = matches!(&parked, Ok((200, v))
        if v["results"][0]["receipt"] == json!("parked")
            && v["results"][0]["missing"] == json!([h_p1]));
    let bob_parked = http.view(&bob).map(|v| v["parked"]["count"].clone());
    let alice_p2 = http
        .get(&alice.base, &format!("/api/governance/ops/{h_p2}"))
        .map(|(s, v)| (s, v["receipt"].clone()));
    c.check(
        "R-PARKED",
        parked_ok
            && bob_parked == Some(json!(1))
            && matches!(&alice_p2, Ok((200, r)) if *r == json!("unknown")),
        format!(
            "P2 at dt-bob: {parked:?}; dt-bob parked count {bob_parked:?}; P2 at dt-alice {alice_p2:?}"
        ),
    );

    // 9: the exports, the lookups, the exposure probes, the served state.
    let fetch = |node: &Proc| -> Served {
        match raw.get(format!("{}{EXPORT}", node.base)).send() {
            Ok(r) => {
                let status = r.status().as_u16();
                let content_type = r
                    .headers()
                    .get("content-type")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_owned();
                let body = r.text().unwrap_or_default();
                Served {
                    status,
                    content_type,
                    body,
                }
            }
            Err(e) => Served {
                status: 0,
                content_type: String::new(),
                body: e.to_string(),
            },
        }
    };
    let views = [http.view(&alice), http.view(&bob)];
    let served_exports = [fetch(&alice), fetch(&bob)];
    let bob_parked_after = http.view(&bob).map(|v| v["parked"]["count"].clone());
    let decoded: Vec<Result<Decoded, String>> = served_exports.iter().map(Decoded::read).collect();
    let names = ["alice", "bob"];

    c.check(
        "EXP-ROUTE",
        served_exports
            .iter()
            .all(|s| s.status == 200 && s.content_type.starts_with("application/json")),
        format!(
            "GET {EXPORT}: alice {} `{}`, bob {} `{}`",
            served_exports[0].status,
            served_exports[0].content_type,
            served_exports[1].status,
            served_exports[1].content_type
        ),
    );

    let forms: Vec<String> = decoded
        .iter()
        .zip(&served_exports)
        .zip(names)
        .filter_map(|((d, s), n)| match d.as_ref().map(Decoded::registered_body) {
            Ok(Ok(body)) if body == s.body => None,
            Ok(Ok(body)) => Some(format!(
                "{n}: body ({} bytes) is not the registered form ({} bytes)",
                s.body.len(),
                body.len()
            )),
            Ok(Err(e)) => Some(format!("{n}: {e}")),
            Err(e) => Some(format!("{n}: {e}")),
        })
        .collect();
    c.check(
        "EXP-FORM",
        forms.is_empty(),
        format!("bodies against {{\"ops\":[...]}} in Kahn lowest-hash order: {forms:?}"),
    );

    let sets: Vec<Option<BTreeSet<String>>> = decoded
        .iter()
        .map(|d| d.as_ref().ok().map(Decoded::hashes))
        .collect();
    c.check(
        "EXP-SET",
        sets.iter().all(|s| s.as_ref() == Some(&expected))
            && decoded
                .iter()
                .all(|d| d.as_ref().is_ok_and(|d| d.ops.len() == expected.len())),
        format!("exported hashes alice {:?}, bob {:?}; expected {expected:?}", sets[0], sets[1]),
    );

    c.check(
        "EXP-SAME",
        served_exports[0].status == 200 && served_exports[0].body == served_exports[1].body,
        format!(
            "alice's and bob's bodies byte-identical: {} ({} and {} bytes)",
            served_exports[0].body == served_exports[1].body,
            served_exports[0].body.len(),
            served_exports[1].body.len()
        ),
    );

    // Approve(jo) as gov-mint mints it offline at the roster's head.
    let hf = heads_file(&dir, "heads-inv.json", &[&h_inv]);
    let (apv_text, h_apv_mint) = gov_mint(
        &dir,
        &[
            "approve", "--founder", "admin.seed", "--principal", &kj, "--role", "member",
            "--after", &hf,
        ],
        "approve-jo.json",
    );
    let minted: Vec<(&str, &String)> = vec![
        ("genesis", &minted_at_start[0]),
        ("approve-bob", &minted_at_start[1]),
        ("approve-alice", &minted_at_start[2]),
        ("invite-jo", &minted_at_start[3]),
        ("approve-jo", &apv_text),
    ];
    let missing_mint: Vec<String> = served_exports
        .iter()
        .zip(names)
        .flat_map(|(s, n)| {
            minted
                .iter()
                .filter(|(_, text)| !(s.status == 200 && s.body.contains(text.as_str())))
                .map(move |(m, _)| format!("{n}:{m}"))
        })
        .collect();
    c.check(
        "EXP-MINT",
        h_apv_mint == h_apv && missing_mint.is_empty(),
        format!(
            "gov-mint's files verbatim in each body; absent: {missing_mint:?}; gov-mint's \
             Approve(jo) {h_apv_mint}, the admin route's {h_apv}"
        ),
    );

    let view_bad: Vec<String> = decoded
        .iter()
        .zip(&views)
        .zip([&alice, &bob])
        .filter_map(|((d, v), node)| {
            let (Ok(d), Some(v)) = (d, v) else {
                return Some(format!("{}: no export or no view", node.name));
            };
            let first_genesis = d
                .ops
                .first()
                .is_some_and(|op| op.op().is_genesis() && json!(op.hash().to_string()) == v["session"]);
            let count_ok = v["applied"].as_u64().map(|a| a + 1) == Some(d.ops.len() as u64);
            let frontier_ok = d.frontier() == heads_of(v);
            let present: Vec<String> = d
                .hashes()
                .into_iter()
                .filter(|h| {
                    !matches!(http.get(&node.base, &format!("/api/governance/ops/{h}")),
                        Ok((200, a)) if a["receipt"] == json!("present"))
                })
                .collect();
            (!(first_genesis && count_ok && frontier_ok && present.is_empty())).then(|| {
                format!(
                    "{}: genesis first with the view's session {first_genesis}; {} ops vs applied {} \
                     + 1; frontier {:?} vs heads {:?}; not present: {present:?}",
                    node.name,
                    d.ops.len(),
                    v["applied"],
                    d.frontier(),
                    heads_of(v)
                )
            })
        })
        .collect();
    c.check("EXP-VIEW", view_bad.is_empty(), format!("{view_bad:?}"));

    c.check(
        "EXP-PARKED",
        decoded.iter().all(|d| d.is_ok())
            && served_exports
                .iter()
                .all(|s| !contains(s.body.as_bytes(), &serde_json::to_string(&p2).unwrap_or_default()))
            && sets.iter().all(|s| s.as_ref().is_some_and(|s| !s.contains(&h_p2) && !s.contains(&h_p1)))
            && bob_parked_after == Some(json!(1)),
        format!(
            "P2 in no export (alice {:?}, bob {:?}); dt-bob still counts it parked: {bob_parked_after:?}",
            sets[0].as_ref().map(|s| s.contains(&h_p2)),
            sets[1].as_ref().map(|s| s.contains(&h_p2))
        ),
    );

    // The per-hash route: an admitted operation's bytes, at both replicas.
    let mut lookups: Vec<String> = Vec::new();
    let mut ops_bad: Vec<String> = Vec::new();
    for ((d, node), n) in decoded.iter().zip([&alice, &bob]).zip(names) {
        let Ok(d) = d else {
            ops_bad.push(format!("{n}: no export"));
            continue;
        };
        let elements: BTreeMap<String, Value> = d
            .ops
            .iter()
            .map(|op| (op.hash().to_string(), serde_json::to_value(op).unwrap_or(Value::Null)))
            .collect();
        for (h, element) in &elements {
            let answer = http.get_text(&node.base, &format!("/api/governance/ops/{h}"));
            let Ok((200, text)) = answer else {
                ops_bad.push(format!("{n}:{h}: {answer:?}"));
                continue;
            };
            lookups.push(text.clone());
            let v: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
            let decoded_hash = serde_json::from_value::<SignedGovOp>(v["op"].clone())
                .map(|op| op.hash().to_string());
            if !(v["receipt"] == json!("present")
                && v["op"] == *element
                && decoded_hash.as_ref().is_ok_and(|d| d == h))
            {
                ops_bad.push(format!("{n}:{h}: receipt {}, op {}", v["receipt"], v["op"]));
            }
        }
    }
    c.check(
        "OPS-BYTES",
        ops_bad.is_empty() && lookups.len() == 2 * expected.len(),
        format!("{} lookups; wrong: {ops_bad:?}", lookups.len()),
    );

    let none_probe = |node: &Proc, h: &str| {
        http.get_text(&node.base, &format!("/api/governance/ops/{h}"))
            .map(|(s, t)| (s, serde_json::from_str::<Value>(&t).unwrap_or(Value::Null)))
    };
    let unknown = hex(&sha(b"dt64 unknown governance hash"));
    let probes = [
        ("bob P2", none_probe(&bob, &h_p2), "parked"),
        ("alice P2", none_probe(&alice, &h_p2), "unknown"),
        ("alice unknown", none_probe(&alice, &unknown), "unknown"),
    ];
    let none_bad: Vec<String> = probes
        .iter()
        .filter(|(_, r, want)| {
            !matches!(r, Ok((200, v)) if v["receipt"] == json!(want)
                && v.get("op").is_none_or(Value::is_null))
        })
        .map(|(n, r, _)| format!("{n}: {r:?}"))
        .collect();
    for (_, r, _) in &probes {
        if let Ok((_, v)) = r {
            lookups.push(v.to_string());
        }
    }
    c.check(
        "OPS-NONE",
        none_bad.is_empty(),
        format!("parked and unknown hashes carry no operation; wrong: {none_bad:?}"),
    );

    // Exposure: the export answers each caller as GET /api/governance does.
    let probe = |path: &str, origin: Option<&str>| -> (u16, Option<String>) {
        let mut request = raw.get(format!("{}{path}", alice.base));
        if let Some(origin) = origin {
            request = request.header("Origin", origin);
        }
        match request.send() {
            Ok(r) => (
                r.status().as_u16(),
                r.headers()
                    .get("access-control-allow-origin")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned),
            ),
            Err(_) => (0, None),
        }
    };
    let expo: Vec<(String, (u16, Option<String>), (u16, Option<String>))> =
        [None, Some(ALLOWED_ORIGIN), Some(FOREIGN_ORIGIN)]
            .into_iter()
            .map(|o| {
                (
                    o.unwrap_or("no Origin").to_owned(),
                    probe(EXPORT, o),
                    probe("/api/governance", o),
                )
            })
            .collect();
    c.check(
        "EXPO",
        expo.iter().all(|(_, e, v)| e == v && v.0 == 200),
        format!("(caller, export, view) status and Access-Control-Allow-Origin: {expo:?}"),
    );

    // No spelling of any seed in what the routes served.
    let mut found: Vec<String> = Vec::new();
    for (si, (_, seed)) in seeds.iter().enumerate() {
        for (pi, spelling) in spellings(seed).iter().enumerate() {
            for (wi, text) in served_exports
                .iter()
                .map(|s| &s.body)
                .chain(lookups.iter())
                .enumerate()
            {
                if text.contains(spelling.as_str()) {
                    found.push(format!("seed {si} spelling {pi} in text {wi}"));
                }
            }
        }
    }
    c.check(
        "EXP-NOSECRET",
        served_exports.iter().all(|s| s.status == 200) && found.is_empty(),
        format!(
            "{} texts scanned for {} spellings of 4 seeds; found: {found:?}",
            2 + lookups.len(),
            spellings(&seeds[0].1).len()
        ),
    );

    // The served bytes at the recorded frontier.
    std::thread::sleep(Duration::from_secs(1));
    let frontier = version(&http, &alice, &model);
    let served = http.state_text(&alice, &model).unwrap_or_default();

    // 10: SIGTERM, the final checkpoint; every process killed by PID.
    let _ = Command::new("kill")
        .args(["-TERM", &alice.child.id().to_string()])
        .status();
    let exited = wait_for(Duration::from_secs(10), || {
        alice.child.try_wait().ok().flatten()
    });
    if exited.is_some() {
        std::mem::forget(alice);
    } else {
        let _ = alice.child.kill();
        let _ = alice.child.wait();
        drop(alice);
    }
    drop(bob);
    drop(jo);

    let ckpt = history.join(format!("checkpoint-{TOTAL}.bin"));
    let ckpt_sig = history.join(format!("checkpoint-{TOTAL}.sig"));
    let records = fs::read_to_string(history.join("records.jsonl")).unwrap_or_default();
    let want: Vec<(&str, &str)> = vec![
        (ka.as_str(), "Install"),
        (kb.as_str(), "DT64-B1"),
        (ka.as_str(), "DT64-A1"),
        (kj.as_str(), JO_EARLY),
        (kj.as_str(), JO_AFTER),
        (kb.as_str(), "DT64-B2"),
    ];
    let shape: Vec<(String, String)> = records
        .lines()
        .map(|line| {
            let v: Value = serde_json::from_str(line).unwrap_or(Value::Null);
            let pre = base64::engine::general_purpose::STANDARD
                .decode(v["preimage"].as_str().unwrap_or_default())
                .unwrap_or_default();
            let marker = want
                .iter()
                .map(|(_, m)| *m)
                .find(|m| contains(&pre, m))
                .unwrap_or("?");
            (v["author"].as_str().unwrap_or_default().to_owned(), marker.to_owned())
        })
        .collect();
    let want_shape: Vec<(String, String)> = want
        .iter()
        .map(|(a, m)| ((*a).to_owned(), (*m).to_owned()))
        .collect();
    c.check(
        "R-HIST",
        exited.is_some_and(|s| s.code() == Some(0))
            && ckpt.is_file()
            && ckpt_sig.is_file()
            && shape == want_shape,
        format!(
            "dt-alice after SIGTERM {exited:?}; checkpoint-{TOTAL} {}; records (author, marker) \
             {shape:?}; frontier {frontier:?}",
            ckpt.is_file()
        ),
    );
    if !(ckpt.is_file() && ckpt_sig.is_file()) {
        return Some("no final checkpoint to audit".to_owned());
    }

    // 11: audit_replay, with each export and the two short ones.
    let audit_dir = dir.join("audit");
    fs::create_dir_all(&audit_dir).unwrap_or_else(|e| harness_error("audit dir", e));
    let put = |name: &str, bytes: &[u8]| -> PathBuf {
        let path = audit_dir.join(name);
        fs::write(&path, bytes).unwrap_or_else(|e| harness_error("audit file", e));
        path
    };
    let served_file = put("served.bin", served.as_bytes());
    let rules_file = put("rules.json", JSON_DESCRIPTOR.as_bytes());
    let pin = hex(&sha(&fs::read(&ckpt).unwrap_or_default()));
    let served_sha = hex(&sha(served.as_bytes()));
    let audit = |name: &str, governance: &Path| -> (Option<i32>, String, Value) {
        let report = audit_dir.join(format!("report-{name}.json"));
        let mut command = Command::new(built("DT64_AUDIT_REPLAY", "debug/examples/audit_replay"));
        command
            .args(["--records"])
            .arg(history.join("records.jsonl"))
            .args(["--checkpoint"])
            .arg(&ckpt)
            .args(["--signature"])
            .arg(&ckpt_sig)
            .args(["--pin", &pin, "--log-id", &model, "--recorder", &ka, "--genesis", &h_g])
            .args(["--governance"])
            .arg(governance)
            .args(["--rules"])
            .arg(&rules_file)
            .args(["--served"])
            .arg(&served_file)
            .args(["--producer-revision", &revision, "--replayer-revision", &revision])
            .args(["--report"])
            .arg(&report)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        match run_bounded(command, Duration::from_secs(60)) {
            Ok(ran) => (
                ran.code,
                ran.last_line(),
                fs::read_to_string(&report)
                    .ok()
                    .and_then(|t| serde_json::from_str(&t).ok())
                    .unwrap_or(Value::Null),
            ),
            Err(e) => (None, e, Value::Null),
        }
    };
    let passes = |r: &(Option<i32>, String, Value)| {
        r.0 == Some(0)
            && r.1 == "AUDIT-REPLAY: PASS steps 1-13"
            && r.2["verdict"] == json!("pass")
            && r.2["replayed_export_sha256"] == json!(served_sha)
    };
    let head_unknown = |r: &(Option<i32>, String, Value)| {
        r.0 == Some(1)
            && r.1 == "AUDIT-REPLAY: FAIL step 10 head-unknown"
            && r.2["step"] == json!(10)
            && r.2["code"] == json!("head-unknown")
    };

    // The gap at this run, with no export: the operations minted at start.
    let start_only = put(
        "governance-minted-at-start.json",
        format!("{{\"ops\":[{}]}}", minted_at_start.join(",")).as_bytes(),
    );
    let gap = audit("gap", &start_only);
    c.check(
        "R-GAP",
        head_unknown(&gap),
        format!("audit with gov-mint's start operations only: exit {:?}, `{}`", gap.0, gap.1),
    );

    for (id, (s, n)) in ["AUD-ALICE", "AUD-BOB"]
        .into_iter()
        .zip(served_exports.iter().zip(names))
    {
        if s.status != 200 {
            c.check(id, false, format!("no export from dt-{n}: status {}", s.status));
            continue;
        }
        let file = put(&format!("governance-{n}.json"), s.body.as_bytes());
        let r = audit(n, &file);
        c.check(
            id,
            passes(&r),
            format!(
                "audit with dt-{n}'s export: exit {:?}, `{}`, replayed {} vs served {served_sha}",
                r.0, r.1, r.2["replayed_export_sha256"]
            ),
        );
    }

    // dt-alice's export less the runtime Approve(jo), every other element
    // kept verbatim.
    let miss = match (&decoded[0], served_exports[0].status) {
        (Ok(d), 200) => {
            let kept: Vec<String> = d
                .ops
                .iter()
                .filter(|op| op.hash().to_string() != h_apv)
                .map(|op| serde_json::to_string(op).unwrap_or_default())
                .collect();
            let removed = kept.len() + 1 == d.ops.len();
            let file = put(
                "governance-alice-less-approve.json",
                format!("{{\"ops\":[{}]}}", kept.join(",")).as_bytes(),
            );
            let r = audit("miss", &file);
            (removed && head_unknown(&r), format!(
                "Approve(jo) removed: {removed}; exit {:?}, `{}`",
                r.0, r.1
            ))
        }
        (d, s) => (false, format!("no export from dt-alice: status {s}, {:?}", d.as_ref().err())),
    };
    c.check("AUD-MISS", miss.0, miss.1);

    println!("DT.64 RUN scratch {}", dir.display());
    None
}
