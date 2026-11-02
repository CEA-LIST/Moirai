//! DT.57 oracle, point 3 (vault `spec/items/DT.57.md`): an admin decision
//! whose request expires before the event loop takes it. In process (L2): one
//! governed `GenericNode` (DT.13's harness, included read-only), dt-alice of a
//! session founded by dt-admin with alice, bob and carol approved, holding
//! dt-admin's key as its admin key, its HTTP API on a loopback listener the
//! kernel picks, and its event loop held back until the test releases it.
//!
//! While the loop is held, every request that needs it waits the API's own
//! deadline (five seconds) and expires. The test sends, one after the other:
//!
//! - REF: `POST /api/governance` with an operation dt-admin signed (an
//!   invitation of dt-xavier at the roster's heads): the reference answer for
//!   an expired submission.
//! - `POST /api/governance/invite` (dt-jo), `/approve` (a fresh principal,
//!   member) and `/revoke` (dt-bob).
//!
//! Then it releases the loop, sends one more invitation (a second fresh
//! principal), and reads the node's governance view.
//!
//! Checks:
//! - EX-ref: the reference is 504 with `outcome` `expired`.
//! - EX-invite, EX-approve, EX-revoke: status and JSON body equal to the
//!   reference's.
//! - EX-later: the later invitation is 200, `inserted`, `authorized`, with a
//!   64-hex `hash` (the loop runs and the admin key is configured).
//! - EX-nothing: `applied` is the roster's count plus exactly one; the heads
//!   are exactly the later decision's hash; the four expired operations, as
//!   dt-admin would have signed them at the roster's heads, are `unknown`;
//!   dt-jo, the approved principal and dt-xavier are neither members nor
//!   invited; dt-bob is still a Member and not withdrawn.
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-network --test dt57_admin_expiry_l2 -- --test-threads=1 --show-output
//! ```

#[path = "dt13_common/mod.rs"]
mod dt13_common;

use std::{
    io::{Read as _, Write as _},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use dt13_common::*;
use moirai_governance::{
    policy::{Credential, Role},
    GovOp, SharedPlane, SignedGovOp,
};
use serde_json::{json, Value};

/// A fresh principal approved while the loop is held.
const ANN: &str = "dt57-ann";
/// A fresh principal invited once the loop runs.
const LATER: &str = "dt57-later";

fn harness(context: &str, detail: impl std::fmt::Display) -> ! {
    println!("DT.57 HARNESS ERROR {context}: {detail}");
    panic!("DT.57 harness error in {context}: {detail}");
}

struct Checks {
    failed: Vec<String>,
    passed: usize,
}

impl Checks {
    fn check(&mut self, id: &str, ok: bool, detail: impl std::fmt::Display) {
        println!(
            "DT.57 CHECK EXPIRY {id} {} {detail}",
            if ok { "PASS" } else { "FAIL" }
        );
        if ok {
            self.passed += 1;
        } else {
            self.failed.push(id.to_owned());
        }
    }
}

/// One HTTP/1.1 exchange on loopback, `Connection: close`: the status and the
/// body as JSON (`Value::Null` when it is not JSON).
fn http(port: u16, method: &str, path: &str, body: Option<&Value>) -> (u16, Value) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap_or_else(|e| harness("connect", e));
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
        .unwrap_or_else(|e| harness("timeout", e));
    let payload = body.map(Value::to_string).unwrap_or_default();
    let mut request = format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n");
    if body.is_some() {
        request.push_str("Content-Type: application/json\r\n");
    }
    request.push_str(&format!("Content-Length: {}\r\n\r\n{payload}", payload.len()));
    stream
        .write_all(request.as_bytes())
        .unwrap_or_else(|e| harness("write", e));
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .unwrap_or_else(|e| harness("read", e));
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, rest) = text
        .split_once("\r\n\r\n")
        .unwrap_or_else(|| harness("response", format!("no header end: {text}")));
    let status: u16 = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| harness("response", format!("no status: {head}")));
    let chunked = head
        .lines()
        .any(|l| l.to_ascii_lowercase().starts_with("transfer-encoding:") && l.contains("chunked"));
    let body = if chunked { dechunk(rest) } else { rest.to_owned() };
    (status, serde_json::from_str(&body).unwrap_or(Value::Null))
}

fn dechunk(mut rest: &str) -> String {
    let mut out = String::new();
    while let Some((size, tail)) = rest.split_once("\r\n") {
        let n = usize::from_str_radix(size.trim(), 16).unwrap_or(0);
        if n == 0 || tail.len() < n {
            break;
        }
        out.push_str(&tail[..n]);
        rest = tail[n..].trim_start_matches("\r\n");
    }
    out
}

fn principal_in(list: &Value, id: &str) -> bool {
    list.as_array()
        .is_some_and(|l| l.iter().any(|e| e["principal"] == json!(id)))
}

fn role_of(view: &Value, id: &str) -> Option<String> {
    view["members"].as_array().and_then(|l| {
        l.iter()
            .find(|e| e["principal"] == json!(id))
            .and_then(|e| e["role"].as_str().map(str::to_owned))
    })
}

fn is_hex64(v: &Value) -> bool {
    v.as_str()
        .is_some_and(|s| s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
}

#[test]
fn dt57_admin_decision_expires() {
    let g = roster(&[ALICE, BOB, CAROL]);

    // What the plane holds after the roster: its applied count.
    let reference = SharedPlane::from_genesis(g.cert.clone());
    for op in &g.roster {
        reference
            .apply(op.clone())
            .unwrap_or_else(|e| harness("reference", format!("{e:?}")));
    }
    let roster_applied = reference.applied();

    // The four operations the expired requests carry, as dt-admin signs them
    // at the roster's heads: the hashes the node must never hold.
    let admin = key(ADMIN);
    let member = |p: &str| (principal(p), Role::Member);
    let ref_op = SignedGovOp::sign(
        GovOp::Invite {
            invitee: member(XAVIER).0,
            role: Role::Member,
            credential: Credential::Human,
        },
        g.roster_heads.clone(),
        &admin,
    );
    let would_be: Vec<(&str, SignedGovOp)> = vec![
        ("ref", ref_op.clone()),
        (
            "invite",
            SignedGovOp::sign(
                GovOp::Invite {
                    invitee: member(JO).0,
                    role: member(JO).1,
                    credential: Credential::Human,
                },
                g.roster_heads.clone(),
                &admin,
            ),
        ),
        (
            "approve",
            SignedGovOp::sign(
                GovOp::Approve {
                    principal: member(ANN).0,
                    role: Role::Member,
                    credential: Credential::Human,
                },
                g.roster_heads.clone(),
                &admin,
            ),
        ),
        (
            "revoke",
            SignedGovOp::sign(
                GovOp::Revoke {
                    principal: principal(BOB),
                },
                g.roster_heads.clone(),
                &admin,
            ),
        ),
    ];

    // dt-alice, built and run on its own thread; the loop waits for `go`.
    let (port_tx, port_rx) = mpsc::channel::<u16>();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let gov = g;
    thread::spawn(move || {
        let peer = Peer::governed(ALICE, &gov, &f3(), &[]);
        let mut node = peer.node;
        node.set_governance_admin_key(key(ADMIN));
        let listener = TcpListener::bind("127.0.0.1:0").unwrap_or_else(|e| harness("bind", e));
        let port = listener
            .local_addr()
            .unwrap_or_else(|e| harness("bind", e))
            .port();
        node.start_http_on(listener);
        let _ = port_tx.send(port);
        if go_rx.recv().is_ok() {
            node.run();
        }
    });
    let port = port_rx
        .recv_timeout(Duration::from_secs(30))
        .unwrap_or_else(|e| harness("node", format!("no port: {e}")));
    let deadline = Instant::now() + Duration::from_secs(10);
    while http(port, "GET", "/api/health", None).0 != 200 {
        if Instant::now() > deadline {
            harness("node", "no health answer");
        }
        thread::sleep(Duration::from_millis(50));
    }

    let mut c = Checks {
        failed: Vec::new(),
        passed: 0,
    };

    // The loop is held: each of these waits the API's deadline and expires.
    let reference_answer = http(port, "POST", "/api/governance", Some(&json!({ "ops": [ref_op] })));
    c.check(
        "EX-ref",
        reference_answer.0 == 504 && reference_answer.1["outcome"] == json!("expired"),
        format!("POST /api/governance: {} {}", reference_answer.0, reference_answer.1),
    );
    let routes = [
        ("EX-invite", "/api/governance/invite", json!({ "principal": pid(JO) })),
        (
            "EX-approve",
            "/api/governance/approve",
            json!({ "principal": pid(ANN), "role": "member" }),
        ),
        ("EX-revoke", "/api/governance/revoke", json!({ "principal": pid(BOB) })),
    ];
    for (id, path, body) in routes {
        let answer = http(port, "POST", path, Some(&body));
        c.check(
            id,
            answer == reference_answer,
            format!(
                "{path}: {} {}; the reference: {} {}",
                answer.0, answer.1, reference_answer.0, reference_answer.1
            ),
        );
    }

    // Release the loop; it drains the abandoned commands before it answers
    // anything sent after them.
    let _ = go_tx.send(());
    let later = http(
        port,
        "POST",
        "/api/governance/invite",
        Some(&json!({ "principal": pid(LATER) })),
    );
    c.check(
        "EX-later",
        later.0 == 200
            && later.1["receipt"] == json!("inserted")
            && later.1["authority"] == json!("authorized")
            && is_hex64(&later.1["hash"]),
        format!("{} {}", later.0, later.1),
    );

    let (status, view) = http(port, "GET", "/api/governance", None);
    let mut unknown = Vec::new();
    for (name, op) in &would_be {
        let (s, v) = http(port, "GET", &format!("/api/governance/ops/{}", op.hash()), None);
        unknown.push((*name, s == 200 && v["receipt"] == json!("unknown"), v["receipt"].clone()));
    }
    let applied_ok = view["applied"].as_u64() == Some(roster_applied + 1);
    let heads_ok = view["heads"] == json!([later.1["hash"].clone()]);
    let all_unknown = unknown.iter().all(|(_, ok, _)| *ok);
    let absent = [pid(JO), pid(ANN), pid(XAVIER)]
        .iter()
        .all(|id| !principal_in(&view["members"], id) && !principal_in(&view["invited"], id));
    let bob_member =
        role_of(&view, &pid(BOB)).as_deref() == Some("Member") && !principal_in(&view["withdrawn"], &pid(BOB));
    c.check(
        "EX-nothing",
        status == 200 && applied_ok && heads_ok && all_unknown && absent && bob_member,
        format!(
            "view {status}; applied {} (roster {roster_applied}, want +1): {applied_ok}; heads {} \
             (want the later hash): {heads_ok}; expired operations unknown: {:?}; jo, ann, xavier \
             absent: {absent}; bob still Member: {bob_member}",
            view["applied"],
            view["heads"],
            unknown
                .iter()
                .map(|(n, _, r)| format!("{n}={r}"))
                .collect::<Vec<_>>()
        ),
    );

    let verdict = if c.failed.is_empty() { "PASS" } else { "FAIL" };
    println!(
        "DT.57 CASE EXPIRY: {verdict} ({} passed, failed: {:?})",
        c.passed, c.failed
    );
    assert!(c.failed.is_empty(), "DT.57 EXPIRY: {:?}", c.failed);
}
