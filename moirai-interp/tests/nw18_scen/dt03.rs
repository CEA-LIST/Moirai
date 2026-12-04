//! NW.18, P3: DT.03's frontier scenario (`dt03_frontier_l3.rs@08b6791`) over
//! a `nw18::Wire` (vault `spec/items/NW.18.md`, section 5). The scenario
//! below is DT.03's, copied line for line from its `scenario` with three
//! changes and no other: the two relays are the wire (on TCP the same two
//! relays, `nw18::TcpWire`; on Zenoh the frame bridge, `nw18z::Bridge`), the
//! hold is `nw18::MarkerHold` (DT.03's `Hold` as a rule: the same marker, the
//! same counters, the same release under one lock), and the relays'
//! `connect_to` calls are the wire's `attach`, which on Zenoh first
//! witnesses each node under its principal on its own router. Every check id,
//! condition and expected body is DT.03's. The checks print under the row's
//! prefix (`NW.18 TCP DT.03`, `NW.18 ZENOH DT.03`), never `DT.03`, so
//! DT.03's own oracle never counts them.
//!
//! DT.171: re-pointed to the model store (GV.13's version route). The row mints
//! the fixture before its wire starts and hands it in (`minted`), because a
//! governed node's Zenoh session is its genesis's hash, which the bridge must
//! know when it starts; the fixture and every check are as before.
#![allow(dead_code)]

use std::{
    collections::{BTreeMap, BTreeSet},
    thread,
    time::{Duration, Instant},
};

use crate::dt14_common::{
    ALICE, BOB, CAROL, Http, JO, Json, Minted, Proc, Program, Spec, await_health, await_mesh,
    holds, json_digest, k, launch, rules_dir, scratch, wait_for,
};
use crate::nw18::{Checks, MarkerHold, NodeRef, Side, Wire, instrument_error};
use serde_json::Value;

fn harness_error(context: &str, detail: impl std::fmt::Display) -> ! {
    instrument_error("NW.18 DT.03", context, detail)
}

pub fn node_ref(p: &Proc) -> NodeRef {
    NodeRef {
        name: p.name.clone(),
        principal: p.id.clone(),
        pid: p.child.id(),
        listen: p.listen,
        http: p.http,
    }
}

const PRED: &str = "DT03-PRED";
const DEP: &str = "DT03-DEP";

/// The registered checks, in the order they run (spec section 3).
pub const IDS: &[&str] = &[
    "UP",
    "F1",
    "Q0-alice",
    "Q0-bob",
    "Q1-DELIVERED",
    "Q1-alice",
    "Q1-bob",
    "H-HELD",
    "H-alice",
    "H-bob",
    "H-DIFF",
    "R-DELIVERED",
    "R-alice",
    "R-bob",
];

// -----------------------------------------------------------------------------
// The expected bytes: JCS of a frontier, by hand
// -----------------------------------------------------------------------------

/// RFC 8785 for the only shape a frontier has: an object from ASCII keys to
/// non-negative integers. For ASCII keys, byte order is UTF-16 code-unit
/// order, which a `BTreeMap<String, _>` iterates in; integers are decimal
/// with no sign, fraction or exponent; no whitespace; `{}` when empty.
fn jcs(frontier: &BTreeMap<String, u64>) -> Vec<u8> {
    let body: Vec<String> = frontier
        .iter()
        .map(|(key, count)| format!("\"{key}\":{count}"))
        .collect();
    format!("{{{}}}", body.join(",")).into_bytes()
}

fn frontier(entries: &[(&str, u64)]) -> BTreeMap<String, u64> {
    entries
        .iter()
        .filter(|(_, count)| *count > 0)
        .map(|(key, count)| (key.to_string(), *count))
        .collect()
}

fn show(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).chars().take(400).collect()
}

// -----------------------------------------------------------------------------
// HTTP reads that keep the bytes and the ETag
// -----------------------------------------------------------------------------

struct Raw {
    client: reqwest::blocking::Client,
}

impl Raw {
    fn new() -> Self {
        Self {
            client: reqwest::blocking::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .unwrap_or_else(|e| harness_error("http client", e)),
        }
    }

    /// `GET /api/model/{f1}/version`: the status and the body, byte for byte.
    fn version(&self, p: &Proc, f1: &str) -> (u16, Vec<u8>) {
        match self
            .client
            .get(format!("{}/api/model/{f1}/version", p.base))
            .send()
        {
            Ok(response) => {
                let status = response.status().as_u16();
                let bytes = response.bytes().map(|b| b.to_vec()).unwrap_or_default();
                (status, bytes)
            }
            Err(e) => (0, format!("request failed: {e}").into_bytes()),
        }
    }

    /// The delivered count in the `ETag` of `GET /api/model/{f1}/state`
    /// (`"<incarnation>.<delivered>"`, `GenericNode::version_of`).
    fn delivered(&self, p: &Proc, f1: &str) -> Option<u64> {
        let response = self
            .client
            .get(format!("{}/api/model/{f1}/state", p.base))
            .send()
            .ok()?;
        let etag = response.headers().get("ETag")?.to_str().ok()?.to_owned();
        etag.trim_matches('"').rsplit('.').next()?.parse().ok()
    }
}

/// One version read, checked against the expected frontier: status 200 and
/// the body equal to the hand-built JCS bytes.
fn expect_body(
    c: &mut Checks,
    raw: &Raw,
    id: &str,
    p: &Proc,
    f1: &str,
    want: &BTreeMap<String, u64>,
) -> Vec<u8> {
    let (status, body) = raw.version(p, f1);
    let expected = jcs(want);
    c.check(
        id,
        status == 200 && body == expected,
        format!(
            "{} answered {status} with `{}`; expected 200 with `{}`",
            p.name,
            show(&body),
            show(&expected)
        ),
    );
    body
}

fn pending(http: &Http, p: &Proc, f1: &str) -> Option<u64> {
    http.metrics(p, f1).and_then(|m| m["pending_ops"].as_u64())
}

fn doc(http: &Http, p: &Proc, f1: &str) -> Value {
    http.state(p, f1).unwrap_or(Value::Null)
}

// -----------------------------------------------------------------------------
// The scenario (DT.03's)
// -----------------------------------------------------------------------------

pub fn scenario(
    c: &mut Checks,
    wire: &dyn Wire,
    minted: Result<Minted, String>,
) -> Result<(), String> {
    let dir = scratch("dt03");
    let http = Http::new();
    let raw = Raw::new();
    let js = Json::new();
    let digest = json_digest();
    let rules = rules_dir(&dir, false).to_string_lossy().to_string();
    let (ka, kb) = (k(ALICE), k(BOB));
    let (kc, kj) = (k(CAROL), k(JO));

    // ---- UP: two governed model_node processes, every byte through a relay ----
    let minted = minted.map_err(|e| {
        c.check("UP", false, format!("gov-mint: {e}"));
        "UP failed".to_string()
    })?;
    let node_env = |phrase: &str| {
        let mut env = minted.env(phrase);
        env.push(("METAMODEL_DIR".into(), rules.clone()));
        env
    };
    // NW.18: the wire in place of DT.03's two relays (`nw18::Wire`); on TCP
    // the same two relays, on Zenoh the frame bridge. The hold is DT.03's.
    let hold = MarkerHold::install(&wire.interceptor(), PRED, DEP);
    let side_spec = |name: &str, id: &str, phrase: &str, side: Side, other: &str| {
        let mut env = node_env(phrase);
        env.extend(wire.node_env(side));
        let spec = Spec::new(name, id, Program::ModelNode, env);
        match wire.peer_port(side) {
            Some(port) => spec.extra(other, port),
            None => spec,
        }
    };
    let specs = vec![
        side_spec("alice", &ka, ALICE, Side::A, &kb),
        side_spec("bob", &kb, BOB, Side::B, &ka),
    ];
    let procs = launch(&dir, specs).map_err(|e| {
        c.check("UP", false, &e);
        "UP failed".to_string()
    })?;
    let (alice, bob) = (&procs[0], &procs[1]);
    let attached = wire.attach(&node_ref(alice), &node_ref(bob));
    let up = attached
        .clone()
        .and_then(|_| await_health(&http, &[alice, bob]))
        .and_then(|_| await_mesh(&http, &[(alice, vec![kb.clone()]), (bob, vec![ka.clone()])]));
    if !c.check(
        "UP",
        up.is_ok() && hold.frames_to_b() > 0,
        format!(
            "{up:?}; alice {ka} and bob {kb}, governed, session {}; {}: {attached:?}; {} frames to bob so far",
            minted.session(),
            wire.transport(),
            hold.frames_to_b()
        ),
    ) {
        return Err("UP failed".into());
    }

    // ---- F1: dt-bob creates F1 and writes B0; dt-alice joins and adopts it ----
    let created = http
        .register(bob, None, &digest)
        .and_then(|f1| http.write(bob, &f1, &js.put("B0", 'b')).map(|_| f1));
    let f1 = match created {
        Ok(f1) => f1,
        Err(e) => {
            c.check("F1", false, &e);
            return Err("F1 failed".into());
        }
    };
    // n0: every event dt-bob's log has delivered, all of them his own (the
    // opening operations and B0), read from his state route's ETag before
    // anyone else writes.
    let n0 = wait_for(Duration::from_secs(15), || {
        let d = http.state(bob, &f1)?;
        if !holds(&d, "B0") || pending(&http, bob, &f1)? != 0 {
            return None;
        }
        raw.delivered(bob, &f1)
    });
    let joined = http.register(alice, Some(&f1), &digest);
    let quiet = wait_for(Duration::from_secs(30), || {
        let (a, b) = (http.state(alice, &f1)?, http.state(bob, &f1)?);
        (a == b
            && holds(&a, "B0")
            && pending(&http, alice, &f1)? == 0
            && pending(&http, bob, &f1)? == 0)
            .then_some(())
    });
    let n0_after = raw.delivered(bob, &f1);
    if !c.check(
        "F1",
        joined.is_ok() && quiet.is_some() && n0.is_some_and(|n| n >= 1) && n0_after == n0,
        format!(
            "F1 {f1} created at bob under {digest}, B0 written; alice's join {:?}; alice serves {}, \
             bob {}; bob's ETag delivered count n0 = {n0:?}, after the join {n0_after:?}",
            joined.as_ref().map(|_| "registered"),
            doc(&http, alice, &f1),
            doc(&http, bob, &f1)
        ),
    ) {
        return Err("F1 failed".into());
    }
    let n0 = n0.expect("checked");
    c.report(
        "n0",
        format!("dt-bob's events before dt-alice joined: {n0}"),
    );
    c.report(
        "principals",
        format!("K_alice {ka}, K_bob {kb}; in the roster, never started: K_carol {kc}, K_jo {kj}"),
    );

    // ---- Q0: one writer so far; no zero entry, the joiner's frontier as the donor's ----
    let q0 = frontier(&[(&kb, n0), (&ka, 0), (&kc, 0), (&kj, 0)]);
    expect_body(c, &raw, "Q0-alice", alice, &f1, &q0);
    expect_body(c, &raw, "Q0-bob", bob, &f1, &q0);

    // ---- Q1: B1 at dt-bob, A0 at dt-alice, both delivered at both ----
    let wrote = http
        .write(bob, &f1, &js.put("B1", 'b'))
        .and_then(|_| http.write(alice, &f1, &js.put("A0", 'a')));
    let settled = wrote.is_ok()
        && wait_for(Duration::from_secs(30), || {
            let (a, b) = (http.state(alice, &f1)?, http.state(bob, &f1)?);
            (a == b
                && holds(&a, "A0")
                && holds(&a, "B1")
                && pending(&http, alice, &f1)? == 0
                && pending(&http, bob, &f1)? == 0)
                .then_some(())
        })
        .is_some();
    if !c.check(
        "Q1-DELIVERED",
        settled,
        format!(
            "writes {wrote:?}; alice serves {}, bob {}",
            doc(&http, alice, &f1),
            doc(&http, bob, &f1)
        ),
    ) {
        return Err("Q1-DELIVERED failed".into());
    }
    let q1 = frontier(&[(&ka, 1), (&kb, n0 + 1)]);
    expect_body(c, &raw, "Q1-alice", alice, &f1, &q1);
    expect_body(c, &raw, "Q1-bob", bob, &f1, &q1);

    // ---- H: PRED kept back on its way to dt-bob, DEP delivered to him ----
    hold.start();
    let wrote = http
        .write(alice, &f1, &js.put(PRED, 'p'))
        .and_then(|_| http.write(alice, &f1, &js.put(DEP, 'd')));
    let bob_holds_dep = || {
        let d = http.state(bob, &f1)?;
        (pending(&http, bob, &f1)? == 1 && !holds(&d, PRED) && !holds(&d, DEP)).then_some(())
    };
    let reached = wrote.is_ok()
        && wait_for(Duration::from_secs(15), || {
            let a = http.state(alice, &f1)?;
            (holds(&a, PRED) && holds(&a, DEP)).then_some(())
        })
        .is_some()
        && wait_for(Duration::from_secs(15), bob_holds_dep).is_some();
    // The window stays as it is for 3 s (a sync request answered meanwhile
    // carries PRED and is kept too), then the two reads, then once more.
    let mut steady = reached;
    let window = Instant::now();
    while steady && window.elapsed() < Duration::from_secs(3) {
        steady &= bob_holds_dep().is_some();
        thread::sleep(Duration::from_millis(250));
    }
    let bob_delivered = raw.delivered(bob, &f1);
    let h_alice_body = raw.version(alice, &f1);
    let h_bob_body = raw.version(bob, &f1);
    steady &= bob_holds_dep().is_some();
    let kept = hold.kept_total();
    let dep_through = hold.dependent_through();
    let held_ok = steady && kept >= 1 && dep_through >= 1 && bob_delivered == Some(n0 + 2);
    c.check(
        "H-HELD",
        held_ok,
        format!(
            "writes {wrote:?}; {kept} frames carrying {PRED} kept back, {dep_through} carrying {DEP} \
             passed; bob pending_ops {:?}, ETag delivered {bob_delivered:?} (n0 + 2 = {}), serves {}; \
             alice serves {}",
            pending(&http, bob, &f1),
            n0 + 2,
            doc(&http, bob, &f1),
            doc(&http, alice, &f1)
        ),
    );
    let h_alice = frontier(&[(&ka, 3), (&kb, n0 + 1)]);
    let h_bob = frontier(&[(&ka, 1), (&kb, n0 + 1)]);
    for (id, p, (status, body), want) in [
        ("H-alice", alice, &h_alice_body, &h_alice),
        ("H-bob", bob, &h_bob_body, &h_bob),
    ] {
        let expected = jcs(want);
        c.check(
            id,
            *status == 200 && *body == expected,
            format!(
                "{} answered {status} with `{}`; expected 200 with `{}`",
                p.name,
                show(body),
                show(&expected)
            ),
        );
    }
    // The two bodies differ at K_alice's entry and only there.
    let parse = |bytes: &[u8]| serde_json::from_slice::<BTreeMap<String, u64>>(bytes).ok();
    let diff = match (parse(&h_alice_body.1), parse(&h_bob_body.1)) {
        (Some(a), Some(b)) => {
            let keys: BTreeSet<String> = a.keys().chain(b.keys()).cloned().collect();
            let differing: Vec<String> = keys
                .into_iter()
                .filter(|key| a.get(key) != b.get(key))
                .collect();
            Ok(differing)
        }
        _ => Err("a body does not parse as a map from strings to integers".to_string()),
    };
    c.check(
        "H-DIFF",
        h_alice_body.0 == 200
            && h_bob_body.0 == 200
            && h_alice_body.1 != h_bob_body.1
            && matches!(&diff, Ok(keys) if keys.len() == 1 && keys[0] == ka),
        format!("entries that differ: {diff:?}; K_alice is {ka}"),
    );
    if !held_ok {
        hold.release();
        return Err("H-HELD failed".into());
    }

    // ---- R: PRED released; both delivered, both bodies equal again ----
    let released = hold.release();
    let delivered = wait_for(Duration::from_secs(30), || {
        let (a, b) = (http.state(alice, &f1)?, http.state(bob, &f1)?);
        (a == b
            && holds(&b, PRED)
            && holds(&b, DEP)
            && pending(&http, alice, &f1)? == 0
            && pending(&http, bob, &f1)? == 0)
            .then_some(())
    });
    let bob_delivered = raw.delivered(bob, &f1);
    if !c.check(
        "R-DELIVERED",
        delivered.is_some() && bob_delivered == Some(n0 + 4),
        format!(
            "{released} kept frames sent; bob pending_ops {:?}, ETag delivered {bob_delivered:?} \
             (n0 + 4 = {}), serves {}; alice serves {}",
            pending(&http, bob, &f1),
            n0 + 4,
            doc(&http, bob, &f1),
            doc(&http, alice, &f1)
        ),
    ) {
        return Err("R-DELIVERED failed".into());
    }
    let r = frontier(&[(&ka, 3), (&kb, n0 + 1)]);
    expect_body(c, &raw, "R-alice", alice, &f1, &r);
    expect_body(c, &raw, "R-bob", bob, &f1, &r);
    Ok(())
}
