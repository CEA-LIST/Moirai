//! DT.26a oracle: the admin replica signs governance decisions with an admin
//! key it loads at start (vault `spec/items/DT.26a.md`).
//!
//! Oracle code, written by the validator before any implementation. Every
//! assertion goes through a real `model_node` process on loopback: its HTTP
//! answers, its exit code and its log. The ground truth for "the operation the
//! node builds" is `gov-mint` itself (the twin): for each decision, `gov-mint
//! invite|approve|revoke --founder <the same admin seed file> --after <the
//! node's GET /api/governance read just before the request>` must print the
//! hash the node answered. Hashes cover the operation, its canonical
//! predecessors and its author, so equal hashes mean the same operation at the
//! same heads by the same key.
//!
//! Registered interface (spec section 2):
//! - `MOIRAI_GOV_ADMIN_SEED_FILE` names a seed file in `gov-mint keygen`'s
//!   form (64 lowercase hex characters, optionally one newline), mode 0600.
//! - `POST /api/governance/{invite,approve,revoke}`, body
//!   `{"principal": <64 lowercase hex>, "role": "member"}` (role optional;
//!   revoke reads principal only), answer 200 with the door's `receipt`,
//!   `authority` and `effect` and the operation's `hash`.
//! - Refusals: 403 `{"error": "admin-key-not-configured"}` without the
//!   variable; 403 `{"error": "admin-routes-loopback-only"}` to a request
//!   from a non-loopback address; 400 for a bad principal or an unknown role.
//!
//! Every check prints `DT.26a CHECK <case> <id> PASS|FAIL <detail>`; a setup
//! step that fails is a harness error (`DT.26a HARNESS ERROR`, or DT.21's
//! from the shared launcher). The number of checks is fixed whatever fails.
//!
//! ```bash
//! tests/dt26a/oracle.sh
//! ```

mod dt21_common;

use std::{
    fs::{self, OpenOptions},
    io::Write as _,
    os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use base64::Engine as _;
use dt21_common::{
    approve, await_health, await_mesh, contains, governed_up, k, key, launch, list_has,
    member_role, mint, model_node, principal_effect, scratch, wait_for, Http, Node, NodeSpec,
    ALICE, BOB, CAROL, JO, XAVIER,
};
use moirai_governance::{GenesisCertificate, Policy, ReplicaKeypair, Role, SignedGovOp};
use moirai_protocol::governance::hash::Hash;
use serde_json::{json, Value};

const ADMIN_VAR: &str = "MOIRAI_GOV_ADMIN_SEED_FILE";
const NOT_CONFIGURED: &str = "admin-key-not-configured";
const LOOPBACK_ONLY: &str = "admin-routes-loopback-only";
const ROUTES: [&str; 3] = ["invite", "approve", "revoke"];
/// How long a refusing node has to exit.
const START_LIMIT: Duration = Duration::from_secs(20);

// -----------------------------------------------------------------------------
// Checks
// -----------------------------------------------------------------------------

fn harness_error(context: &str, detail: impl std::fmt::Display) -> ! {
    println!("DT.26a HARNESS ERROR {context}: {detail}");
    panic!("DT.26a HARNESS ERROR {context}: {detail}")
}

struct Checks {
    case: String,
    failed: Vec<String>,
    passed: usize,
}

impl Checks {
    fn new(case: &str) -> Self {
        println!("DT.26a CASE {case}: begin");
        Self {
            case: case.to_owned(),
            failed: Vec::new(),
            passed: 0,
        }
    }

    fn check(&mut self, id: &str, ok: bool, detail: impl std::fmt::Display) -> bool {
        let detail: String = detail.to_string().chars().take(700).collect();
        let detail = detail.replace('\n', " | ");
        if ok {
            self.passed += 1;
            println!("DT.26a CHECK {} {id} PASS {detail}", self.case);
        } else {
            self.failed.push(id.to_owned());
            println!("DT.26a CHECK {} {id} FAIL {detail}", self.case);
        }
        ok
    }

    fn fail_all(&mut self, ids: &[String], why: &str) {
        for id in ids {
            self.check(id, false, format!("not reached: {why}"));
        }
    }

    fn finish(self) {
        if self.failed.is_empty() {
            println!("DT.26a CASE {}: PASS ({} checks)", self.case, self.passed);
        } else {
            println!(
                "DT.26a CASE {}: FAIL ({} of {} checks failed: {})",
                self.case,
                self.failed.len(),
                self.failed.len() + self.passed,
                self.failed.join(" ")
            );
            panic!("DT.26a case {} failed", self.case);
        }
    }
}

// -----------------------------------------------------------------------------
// The admin seed: generated here, written to scratch, never printed
// -----------------------------------------------------------------------------

struct AdminSeed {
    bytes: [u8; 32],
}

impl AdminSeed {
    fn fresh() -> Self {
        let mut bytes = [0u8; 32];
        getrandom::fill(&mut bytes).unwrap_or_else(|e| harness_error("seed", e));
        Self { bytes }
    }

    fn hex(&self) -> String {
        self.bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    fn keypair(&self) -> ReplicaKeypair {
        ReplicaKeypair::from_seed(&self.bytes)
    }

    /// Every spelling of the seed a response or a log line could carry.
    fn spellings(&self) -> Vec<String> {
        let hex = self.hex();
        let decimal: Vec<String> = self.bytes.iter().map(u8::to_string).collect();
        vec![
            hex.clone(),
            hex.to_uppercase(),
            hex[..32].to_owned(),
            hex[32..].to_owned(),
            base64::engine::general_purpose::STANDARD.encode(self.bytes),
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(self.bytes),
            format!("[{}]", decimal.join(",")),
            format!("[{}]", decimal.join(", ")),
        ]
    }

    /// The spellings `text` carries, by index (never the spelling itself).
    fn found_in(&self, text: &str) -> Vec<usize> {
        self.spellings()
            .iter()
            .enumerate()
            .filter(|(_, s)| text.contains(s.as_str()))
            .map(|(i, _)| i)
            .collect()
    }

    /// Write the seed as `gov-mint keygen` does, then set `mode`.
    fn write(&self, path: &Path, mode: u32) {
        write_file(path, &format!("{}\n", self.hex()), mode);
    }
}

fn write_file(path: &Path, text: &str, mode: u32) {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .unwrap_or_else(|e| harness_error("seed file", e));
    file.write_all(text.as_bytes())
        .and_then(|()| file.sync_all())
        .unwrap_or_else(|e| harness_error("seed file", e));
    fs::set_permissions(path, fs::Permissions::from_mode(mode))
        .unwrap_or_else(|e| harness_error("seed file", e));
}

// -----------------------------------------------------------------------------
// The fixture: a genesis founded by the admin key, three approvals after it
// -----------------------------------------------------------------------------

struct Fixture {
    genesis: SignedGovOp,
    roster: Vec<SignedGovOp>,
}

impl Fixture {
    /// Alice, carol and bob approved as Members, each directly after the
    /// genesis, so the node's governance heads are three operations.
    fn new(admin: &ReplicaKeypair) -> Self {
        let genesis = GenesisCertificate::create(admin, "dt26a", Policy::default())
            .signed()
            .clone();
        let after = [*genesis.hash()];
        let roster = [ALICE, CAROL, BOB]
            .iter()
            .map(|p| SignedGovOp::sign(approve(p, Role::Member), after.to_vec(), admin))
            .collect();
        Self { genesis, roster }
    }

    /// The governed configuration of a node signing as `phrase` over TCP.
    fn env(&self, phrase: &str) -> Vec<(String, String)> {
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
            ("MOIRAI_TRANSPORT".into(), "tcp".into()),
        ]
    }
}

fn no_admin_var_in_test_env() {
    if std::env::var_os(ADMIN_VAR).is_some() {
        harness_error("environment", format!("{ADMIN_VAR} is set in the test's environment"));
    }
}

// -----------------------------------------------------------------------------
// HTTP with the raw text kept (for the secret scan), never through a proxy
// -----------------------------------------------------------------------------

struct Raw {
    client: reqwest::blocking::Client,
    /// Every response text read, for the secret scan.
    seen: std::cell::RefCell<Vec<String>>,
}

#[derive(Debug)]
struct Answer {
    status: u16,
    body: Value,
}

impl Raw {
    fn new() -> Self {
        Self {
            client: reqwest::blocking::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(15))
                .build()
                .unwrap_or_else(|e| harness_error("http client", e)),
            seen: std::cell::RefCell::new(Vec::new()),
        }
    }

    fn keep(&self, response: reqwest::Result<reqwest::blocking::Response>) -> Answer {
        match response {
            Ok(response) => {
                let status = response.status().as_u16();
                let text = response.text().unwrap_or_default();
                let body = serde_json::from_str(&text).unwrap_or(Value::Null);
                self.seen.borrow_mut().push(text);
                Answer { status, body }
            }
            Err(e) => Answer {
                status: 0,
                body: json!({ "transport_error": e.to_string() }),
            },
        }
    }

    fn post(&self, base: &str, path: &str, body: &str) -> Answer {
        self.keep(
            self.client
                .post(format!("{base}{path}"))
                .header("Content-Type", "application/json")
                .body(body.to_owned())
                .send(),
        )
    }

    fn get(&self, base: &str, path: &str) -> Answer {
        self.keep(self.client.get(format!("{base}{path}")).send())
    }

    /// `GET /api/governance` at `node`, when it answers 200.
    fn view(&self, node: &Node) -> Option<Value> {
        let answer = self.get(&node.base, "/api/governance");
        (answer.status == 200).then_some(answer.body)
    }

    /// `POST /api/governance/<route>` with `body` at `base`.
    fn admin(&self, base: &str, route: &str, body: &Value) -> Answer {
        self.post(base, &format!("/api/governance/{route}"), &body.to_string())
    }
}

/// What "signed nothing" compares: the applied count and the heads.
fn mark(view: &Option<Value>) -> Option<(Value, Value)> {
    view.as_ref()
        .map(|v| (v["applied"].clone(), v["heads"].clone()))
}

fn is_hex64(v: &Value) -> bool {
    v.as_str().is_some_and(|s| {
        s.len() == 64 && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}

/// A non-loopback IPv4 address of this host, from `hostname -I`.
fn non_loopback_address() -> String {
    let out = Command::new("hostname")
        .arg("-I")
        .output()
        .unwrap_or_else(|e| harness_error("non-loopback address", e));
    String::from_utf8_lossy(&out.stdout)
        .split_whitespace()
        .find(|a| a.parse::<std::net::Ipv4Addr>().is_ok_and(|ip| !ip.is_loopback()))
        .map(str::to_owned)
        .unwrap_or_else(|| harness_error("non-loopback address", "this host has no IPv4 address but loopback"))
}

/// The JSON body of an admin request.
fn body(principal: &str, role: Option<&str>) -> Value {
    match role {
        Some(role) => json!({ "principal": principal, "role": role }),
        None => json!({ "principal": principal }),
    }
}

// -----------------------------------------------------------------------------
// ROUTES: the three admin routes on a two-replica session
// -----------------------------------------------------------------------------

#[test]
fn dt26a_admin_routes() {
    no_admin_var_in_test_env();
    let dir = scratch("dt26a-routes");
    let seed = AdminSeed::fresh();
    let seed_path = dir.join("admin.seed");
    seed.write(&seed_path, 0o600);
    let fixture = Fixture::new(&seed.keypair());

    let mut alice_env = fixture.env(ALICE);
    alice_env.push((ADMIN_VAR.into(), seed_path.to_string_lossy().into_owned()));
    let nodes = launch(
        &dir,
        vec![
            NodeSpec::governed("dt26a-alice", ALICE, alice_env).peers(&["dt26a-carol"]),
            NodeSpec::governed("dt26a-carol", CAROL, fixture.env(CAROL)).peers(&["dt26a-alice"]),
        ],
    );
    let (a, b) = (&nodes[0], &nodes[1]);
    let http = Http::new();
    let raw = Raw::new();
    await_health(&http, &[a, b]);
    await_mesh(&http, &[(a, vec![k(CAROL)]), (b, vec![k(ALICE)])]);

    let mut c = Checks::new("ROUTES");
    let up = governed_up(&http, &[a, b]);
    let up_ok = c.check(
        "UP",
        up.is_ok() && mark(&raw.view(a)).is_some_and(|(_, h)| h.as_array().map(Vec::len) == Some(3)),
        format!("both governed, alice's heads are the three approvals: {up:?}"),
    );
    let later: Vec<String> = [
        "NK-invite", "NK-approve", "NK-revoke", "NK-nothing", "LP-invite", "LP-approve",
        "LP-revoke", "LP-nothing", "BD-invite", "BD-approve", "BD-revoke", "BD-nothing",
    ]
    .iter()
    .map(|s| s.to_string())
    .chain(["invite", "approve", "revoke"].iter().flat_map(|v| {
        ["status", "twin", "door", "heads", "peer"]
            .iter()
            .map(move |s| format!("TW-{v}-{s}"))
    }))
    .chain(["OF-mint", "OF-member", "OF-fresh", "SC-http", "SC-log"].iter().map(|s| s.to_string()))
    .collect();
    if !up_ok {
        c.fail_all(&later, "the nodes did not come up governed");
        c.finish();
        return;
    }

    // NK: carol holds no admin key.
    let before = (mark(&raw.view(a)), mark(&raw.view(b)));
    for route in ROUTES {
        let role = (route != "revoke").then_some("member");
        let got = raw.admin(&b.base, route, &body(&k(JO), role));
        c.check(
            &format!("NK-{route}"),
            got.status == 403 && got.body["error"] == json!(NOT_CONFIGURED),
            format!("carol, no {ADMIN_VAR}: {} {}", got.status, got.body),
        );
    }
    thread::sleep(Duration::from_secs(1));
    let after = (mark(&raw.view(a)), mark(&raw.view(b)));
    c.check(
        "NK-nothing",
        before.0.is_some() && before == after,
        format!("applied and heads at alice and carol before {before:?} after {after:?}"),
    );

    // LP: a request from a non-loopback address of this host.
    let address = non_loopback_address();
    let outside = format!("http://{address}:{}", a.http);
    let reach = raw.get(&outside, "/api/health");
    if reach.status != 200 {
        harness_error(
            "non-loopback address",
            format!("alice does not answer /api/health at {outside}: {}", reach.status),
        );
    }
    let before = (mark(&raw.view(a)), mark(&raw.view(b)));
    for route in ROUTES {
        let role = (route != "revoke").then_some("member");
        let got = raw.admin(&outside, route, &body(&k(XAVIER), role));
        c.check(
            &format!("LP-{route}"),
            got.status == 403 && got.body["error"] == json!(LOOPBACK_ONLY),
            format!("alice via {address}: {} {}", got.status, got.body),
        );
    }
    thread::sleep(Duration::from_secs(1));
    let after = (mark(&raw.view(a)), mark(&raw.view(b)));
    c.check(
        "LP-nothing",
        before.0.is_some() && before == after,
        format!("applied and heads before {before:?} after {after:?}"),
    );

    // BD: a principal that is not 64 lowercase hex, or an unknown role.
    let kx = k(XAVIER);
    let bad_principals: Vec<(&str, Value)> = vec![
        ("uppercase", json!(kx.to_uppercase())),
        ("63-hex", json!(kx[..63].to_owned())),
        ("non-hex", json!("g".repeat(64))),
        ("number", json!(7)),
    ];
    let before = mark(&raw.view(a));
    for route in ROUTES {
        let mut results = Vec::new();
        for (name, principal) in &bad_principals {
            let mut b = json!({ "principal": principal });
            if route != "revoke" {
                b["role"] = json!("member");
            }
            results.push((name.to_string(), raw.admin(&a.base, route, &b).status));
        }
        let missing = if route == "revoke" { json!({}) } else { json!({ "role": "member" }) };
        results.push(("missing".into(), raw.admin(&a.base, route, &missing).status));
        if route != "revoke" {
            let got = raw.admin(&a.base, route, &body(&kx, Some("superuser")));
            results.push(("role-superuser".into(), got.status));
        }
        c.check(
            &format!("BD-{route}"),
            results.iter().all(|(_, s)| *s == 400),
            format!("statuses {results:?}"),
        );
    }
    thread::sleep(Duration::from_secs(1));
    let after = mark(&raw.view(a));
    c.check(
        "BD-nothing",
        before.is_some() && before == after,
        format!("applied and heads before {before:?} after {after:?}"),
    );

    // TW: invite jo (role omitted), approve jo as member, revoke bob; each
    // against gov-mint at the heads read just before the request.
    let steps: [(&str, &str, Option<&str>, &str); 3] = [
        ("invite", JO, None, "invited"),
        ("approve", JO, Some("member"), "Member"),
        ("revoke", BOB, None, "withdrawn"),
    ];
    let mut first_twin: Option<PathBuf> = None;
    let mut last_twin: Option<PathBuf> = None;
    for (n, (verb, subject, role, view_word)) in steps.iter().enumerate() {
        let view = raw.view(a).unwrap_or_else(|| harness_error("view", "alice"));
        let after_path = dir.join(format!("after-{n}.json"));
        fs::write(&after_path, view.to_string()).unwrap_or_else(|e| harness_error("view", e));
        let got = raw.admin(&a.base, verb, &body(&k(subject), *role));
        let hash = got.body["hash"].as_str().unwrap_or("").to_owned();
        c.check(
            &format!("TW-{verb}-status"),
            got.status == 200 && is_hex64(&got.body["hash"]),
            format!("{} {}", got.status, got.body),
        );
        let out = dir.join(format!("twin-{n}.json"));
        let twin = mint(
            &dir,
            &[
                verb,
                "--founder",
                &seed_path.to_string_lossy(),
                "--principal",
                &k(subject),
                "--role",
                "member",
                "--after",
                &after_path.to_string_lossy(),
                "--out",
                &out.to_string_lossy(),
            ],
        );
        let twin_hash = match &twin {
            Ok(ran) if ran.code == Some(0) => ran.last_line(),
            Ok(ran) => harness_error("gov-mint", format!("exit {:?}: {}", ran.code, ran.stderr)),
            Err(e) => harness_error("gov-mint", e),
        };
        if n == 0 {
            first_twin = Some(out.clone());
        }
        last_twin = Some(out.clone());
        c.check(
            &format!("TW-{verb}-twin"),
            !hash.is_empty() && hash == twin_hash,
            format!(
                "node {hash}, gov-mint {twin_hash} at heads {}",
                view["heads"]
            ),
        );
        let want = principal_effect(subject, view_word);
        let looked = raw.get(&a.base, &format!("/api/governance/ops/{hash}")).body;
        c.check(
            &format!("TW-{verb}-door"),
            got.body["receipt"] == json!("inserted")
                && got.body["authority"] == json!("authorized")
                && got.body["effect"] == want
                && looked["receipt"] == json!("present")
                && looked["authority"] == json!("authorized")
                && looked["effect"] == got.body["effect"],
            format!("answer {} ; GET ops {} ; want effect {want}", got.body, looked),
        );
        let now = raw.view(a);
        let applied_before = view["applied"].as_u64();
        c.check(
            &format!("TW-{verb}-heads"),
            now.as_ref().is_some_and(|v| {
                v["heads"] == json!([hash.clone()])
                    && v["applied"].as_u64() == applied_before.map(|x| x + 1)
            }),
            format!(
                "alice heads {} applied {} (before {})",
                now.as_ref().map(|v| v["heads"].clone()).unwrap_or(Value::Null),
                now.as_ref().map(|v| v["applied"].clone()).unwrap_or(Value::Null),
                view["applied"]
            ),
        );
        let seen_at_b = wait_for(Duration::from_secs(30), || {
            let op = raw.get(&b.base, &format!("/api/governance/ops/{hash}")).body;
            let v = raw.view(b)?;
            let shown = match *verb {
                "invite" => list_has(&v, "invited", subject),
                "approve" => member_role(&v, subject).as_deref() == Some("Member"),
                _ => list_has(&v, "withdrawn", subject),
            };
            (contains(&op, &json!({"receipt": "present", "authority": "authorized"})) && shown)
                .then_some(())
        });
        c.check(
            &format!("TW-{verb}-peer"),
            !hash.is_empty() && seen_at_b.is_some(),
            format!("carol holds {hash} and its view shows {view_word} for {subject}"),
        );
    }

    // OF: the offline path through POST /api/governance, beside the admin key.
    let mint_op: Option<SignedGovOp> = first_twin
        .as_ref()
        .and_then(|p| fs::read_to_string(p).ok())
        .and_then(|t| serde_json::from_str(&t).ok());
    let got = match &mint_op {
        Some(op) => raw.post(&a.base, "/api/governance", &json!({ "ops": [op] }).to_string()),
        None => Answer { status: 0, body: Value::Null },
    };
    c.check(
        "OF-mint",
        got.status == 200
            && contains(
                &got.body["results"][0],
                &json!({"receipt": "already_present", "authority": "authorized"}),
            ),
        format!("gov-mint's invite of jo, resubmitted: {} {}", got.status, got.body),
    );
    // Alice's heads are the last decision's, gov-mint's twin of which is on disk.
    let heads_now: Vec<Hash> = last_twin
        .as_ref()
        .and_then(|p| fs::read_to_string(p).ok())
        .and_then(|t| serde_json::from_str::<SignedGovOp>(&t).ok())
        .map(|op| vec![*op.hash()])
        .unwrap_or_default();
    let before = mark(&raw.view(a));
    let by_member = SignedGovOp::sign(approve(XAVIER, Role::Member), heads_now.clone(), &key(ALICE));
    let got = raw.post(&a.base, "/api/governance", &json!({ "ops": [by_member] }).to_string());
    thread::sleep(Duration::from_millis(500));
    let after = mark(&raw.view(a));
    c.check(
        "OF-member",
        !heads_now.is_empty()
            && got.status == 200
            && contains(
                &got.body["results"][0],
                &json!({"receipt": "refused", "reason": "insufficient_authority"}),
            )
            && before.is_some()
            && before == after,
        format!("alice's own approval of xavier: {} {}; applied and heads {before:?} -> {after:?}", got.status, got.body),
    );
    let fresh_after = dir.join("after-fresh.json");
    let fresh_out = dir.join("fresh.json");
    fs::write(&fresh_after, raw.view(a).unwrap_or(Value::Null).to_string())
        .unwrap_or_else(|e| harness_error("view", e));
    let fresh = mint(
        &dir,
        &[
            "invite",
            "--founder",
            &seed_path.to_string_lossy(),
            "--principal",
            &kx,
            "--role",
            "member",
            "--after",
            &fresh_after.to_string_lossy(),
            "--out",
            &fresh_out.to_string_lossy(),
        ],
    );
    let fresh_op: Option<SignedGovOp> = fresh
        .ok()
        .filter(|r| r.code == Some(0))
        .and_then(|_| fs::read_to_string(&fresh_out).ok())
        .and_then(|t| serde_json::from_str(&t).ok());
    let got = match &fresh_op {
        Some(op) => raw.post(&a.base, "/api/governance", &json!({ "ops": [op] }).to_string()),
        None => Answer { status: 0, body: Value::Null },
    };
    c.check(
        "OF-fresh",
        got.status == 200
            && contains(
                &got.body["results"][0],
                &json!({"receipt": "inserted", "authority": "authorized",
                        "effect": principal_effect(XAVIER, "invited")}),
            ),
        format!("gov-mint's invite of xavier, offline: {} {}", got.status, got.body),
    );

    // SC: the seed in no response and no log line.
    let _ = raw.view(a);
    let _ = raw.view(b);
    let hits: Vec<(usize, Vec<usize>)> = raw
        .seen
        .borrow()
        .iter()
        .enumerate()
        .map(|(i, t)| (i, seed.found_in(t)))
        .filter(|(_, f)| !f.is_empty())
        .collect();
    c.check(
        "SC-http",
        hits.is_empty(),
        format!(
            "{} responses read; responses carrying a spelling of the seed (index, spelling index): {hits:?}",
            raw.seen.borrow().len()
        ),
    );
    let log = fs::read_to_string(&a.log).unwrap_or_default();
    let in_log = seed.found_in(&log);
    c.check(
        "SC-log",
        !log.is_empty() && in_log.is_empty(),
        format!("alice's log, {} bytes; spelling indexes found: {in_log:?}", log.len()),
    );
    c.finish();
}

// -----------------------------------------------------------------------------
// START: the admin seed file is read at start, or the node does not start
// -----------------------------------------------------------------------------

struct Start {
    code: Option<i32>,
    exited: bool,
    output: String,
    ported: bool,
    governed: bool,
}

/// Start one governed node signing as alice with `ADMIN_VAR` naming `path`;
/// wait for it to exit or to come up governed, then stop it.
fn start(dir: &Path, name: &str, fixture: &Fixture, path: &Path) -> Start {
    let log = dir.join(format!("{name}.log"));
    let ports = dir.join(format!("{name}.ports.json"));
    let out = fs::File::create(&log).unwrap_or_else(|e| harness_error("log", e));
    let err = out.try_clone().unwrap_or_else(|e| harness_error("log", e));
    let mut child = Command::new(model_node())
        .current_dir(dir)
        .env("REPLICA_ID", name)
        .env("LISTEN_PORT", "0")
        .env("HTTP_PORT", "0")
        .env("HTTP_BIND_ADDR", "127.0.0.1")
        .env("PORTS_FILE", &ports)
        .env("LOG_ID", dt21_common::LOG_ID)
        .env_remove("PEERS")
        .env_remove("PEERS_FILE")
        .env_remove("BOOTNODE_URL")
        .env_remove("DASHBOARD_URL")
        .env_remove("METAMODEL_PATH")
        .env_remove("METAMODEL_DIR")
        .env_remove("MOIRAI_GOV_SEED_FILE")
        .envs(fixture.env(ALICE))
        .env(ADMIN_VAR, path)
        .stdin(Stdio::null())
        .stdout(Stdio::from(out))
        .stderr(Stdio::from(err))
        .spawn()
        .unwrap_or_else(|e| harness_error("spawn model_node", e));
    let http = Http::new();
    let deadline = Instant::now() + START_LIMIT;
    let mut governed = false;
    let (code, exited) = loop {
        if let Ok(Some(status)) = child.try_wait() {
            break (status.code(), true);
        }
        let port = fs::read_to_string(&ports)
            .ok()
            .and_then(|t| serde_json::from_str::<Value>(&t).ok())
            .and_then(|v| v["http_port"].as_u64());
        let answers = port.is_some_and(|port| {
            http.get(&format!("http://127.0.0.1:{port}"), "/api/governance")
                .is_ok_and(|(s, _)| s == 200)
        });
        if answers {
            governed = true;
            break (None, false);
        }
        if Instant::now() > deadline {
            break (None, false);
        }
        thread::sleep(Duration::from_millis(100));
    };
    if !exited {
        let _ = child.kill();
        let _ = child.wait();
    }
    Start {
        code,
        exited,
        output: fs::read_to_string(&log).unwrap_or_default(),
        ported: ports.exists(),
        governed,
    }
}

#[test]
fn dt26a_admin_seed_at_start() {
    no_admin_var_in_test_env();
    let dir = scratch("dt26a-start");
    let seed = AdminSeed::fresh();
    let fixture = Fixture::new(&seed.keypair());
    let mut c = Checks::new("START");

    let valid = dir.join("valid.seed");
    seed.write(&valid, 0o600);
    let got = start(&dir, "sr-valid", &fixture, &valid);
    c.check(
        "SR-valid",
        got.governed && !got.exited && seed.found_in(&got.output).is_empty(),
        format!(
            "mode 0600, a seed: governed {} exited {} code {:?}; spellings in output {:?}",
            got.governed,
            got.exited,
            got.code,
            seed.found_in(&got.output)
        ),
    );

    let group = dir.join("group.seed");
    seed.write(&group, 0o640);
    let other = dir.join("other.seed");
    seed.write(&other, 0o604);
    let text = dir.join("text.seed");
    write_file(&text, "not a seed\n", 0o600);
    let short = dir.join("short.seed");
    write_file(&short, &format!("{}\n", "a".repeat(63)), 0o600);
    let missing = dir.join("missing.seed");
    let cases: [(&str, &Path, &str); 5] = [
        ("SR-missing", &missing, "no such file"),
        ("SR-group", &group, "a seed, mode 0640"),
        ("SR-other", &other, "a seed, mode 0604"),
        ("SR-text", &text, "mode 0600, not a seed"),
        ("SR-short", &short, "mode 0600, 63 hex characters"),
    ];
    for (id, path, what) in cases {
        let got = start(&dir, &id.to_lowercase(), &fixture, path);
        let spelled = seed.found_in(&got.output);
        c.check(
            id,
            got.exited
                && got.code.is_some_and(|code| code != 0)
                && got.output.contains(ADMIN_VAR)
                && !got.ported
                && spelled.is_empty(),
            format!(
                "{what}: exited {} code {:?}, names the variable {}, reported ports {}, \
                 spellings of the seed in output {spelled:?}; last output: {}",
                got.exited,
                got.code,
                got.output.contains(ADMIN_VAR),
                got.ported,
                got.output
                    .lines()
                    .rev()
                    .take(3)
                    .collect::<Vec<_>>()
                    .join(" / ")
            ),
        );
    }
    c.finish();
}
