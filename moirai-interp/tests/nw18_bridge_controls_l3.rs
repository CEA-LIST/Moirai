//! NW.18, the Zenoh frame bridge's own controls (vault `spec/items/NW.18.md`,
//! section 6.1; note 42 finding 1): established on any `model_node` that
//! runs Zenoh, before any result obtained through the bridge is trusted. Two
//! ungoverned `model_node` clients, `bc-a` on router `Ra` and `bc-b` on
//! router `Rb`, the routers never linked, joined only by `nw18z::Bridge`.
//!
//! - BC-UP, BC-WITNESS-*, BC-UNLINKED: each client is witnessed under its id
//!   on its own router before anything is mirrored (both token forms, its
//!   process linked to that router's port, no listener but HTTP), and the
//!   routers share no link.
//! - BC-CUT-*: tokens mirrored, data not forwarded. Both nodes list each
//!   other `Connected` (so the cut is not a discovery delay), `bc-a`
//!   creates a model and writes, `bc-b` joins it, and over 8 s `bc-b` holds
//!   nothing of it; nothing of `bc-a`'s reaches `Rb` and nothing of `bc-b`'s
//!   reaches `Ra`, the routers stay unlinked and each node is linked to its
//!   own router alone.
//! - BC-PASS-*: data forwarded. `bc-b` adopts the model (the addressed
//!   request and response, `to/<a>/<b>` and `to/<b>/<a>`), a write of each
//!   reaches the other (`all/<a>` forward, `all/<b>` reverse), the bytes on
//!   the far router are exactly the bytes the bridge received, and the
//!   bridge puts nothing back on a sample's own router.
//! - BC-HOLD-*: DT.03's marker hold through the bridge, on a JSON document
//!   (a key is one literal in a frame, where a SimpleUML name is written one
//!   character at a time): the predecessor held (every copy, sync batches
//!   included), the dependent through and pending at `bc-b` over 3 s, then
//!   released in order and delivered.
//! - BC-TOKENS-*: both token forms mirrored with the source's zid; `bc-a`
//!   killed, its tokens gone from both routers; `bc-a` restarted, its new
//!   session mirrored and listed `Connected` again, with no ghost token.
//!
//! ```bash
//! cargo test -j 2 -p moirai-router --test nw16b_router_config_l1        # first
//! cargo build -j 2 -p moirai-interp --features network --example model_node
//! cargo build -j 2 -p moirai-router
//! cargo test -j 2 -p moirai-interp --features network --test nw18_bridge_controls_l3 -- --test-threads=1 --nocapture
//! ```
#![cfg(feature = "network")]

mod nw16a;
mod nw16b;
mod nw18;
mod nw18z;

use std::collections::BTreeSet;
use std::thread;
use std::time::Duration;

use moirai_interp::leaf::{LeafOp, Scalar};
use moirai_interp::testing::JSON_DESCRIPTOR;
use moirai_interp::{InstanceOp, ModelOp};
use moirai_semantics::{MetamodelSemantics, from_descriptor, metamodel_digest};
use serde_json::{Value, json};

use nw16a::{Cluster, Transport};
use nw18::{Checks, MarkerHold, NodeRef, Side, Wire};
use nw18z::Bridge;

const P: &str = "NW.18 BRIDGE";
const S: &str = "default";

const IDS: &[&str] = &[
    "BC-UP",
    "BC-WITNESS-a",
    "BC-WITNESS-b",
    "BC-UNLINKED",
    "BC-CUT-MESH",
    "BC-CUT-HELD",
    "BC-CUT-NOBYPASS",
    "BC-PASS-ADOPT",
    "BC-PASS-FORWARD",
    "BC-PASS-REVERSE",
    "BC-PASS-ADDRESSED",
    "BC-PASS-BYTES",
    "BC-PASS-NOECHO",
    "BC-HOLD-HELD",
    "BC-HOLD-RELEASED",
    "BC-TOKENS-FORMS",
    "BC-TOKENS-GONE",
    "BC-TOKENS-RESTART",
    "BC-TOKENS-NOGHOST",
];

#[test]
fn nw18_bridge_controls() {
    let mut c = Checks::new(P, "CONTROLS", IDS);
    let stopped = scenario(&mut c).err();
    c.finish(stopped);
}

fn start_client(
    binary: &std::path::Path,
    scratch: &std::path::Path,
    id: &str,
    router: u16,
) -> Result<nw16a::Node, String> {
    let placeholder = nw18::placeholder_port();
    let mut started = nw16b::start(
        binary,
        scratch,
        &nw16b::Spec::client(id, router, placeholder),
    )?;
    let report = started.await_report(nw16b::REPORT_TIMEOUT)?;
    Ok(started.into_node(report.http, placeholder))
}

fn node_ref(n: &nw16a::Node) -> NodeRef {
    NodeRef {
        name: n.id.clone(),
        principal: n.id.clone(),
        pid: n.pid,
        listen: n.listen,
        http: n.http,
    }
}

/// DT.14's JSON write (`dt14_common::Json`, copied: that module needs the
/// governance crate, which the Zenoh branch lacks): `{key: "<ch>"}` on the
/// root object, one operation, the key a literal in the frame.
struct Json(MetamodelSemantics);

impl Json {
    fn new() -> Self {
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

    fn put(&self, key: &str, ch: char) -> ModelOp {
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

fn json_digest() -> String {
    metamodel_digest(&serde_json::from_str::<Value>(JSON_DESCRIPTOR).expect("JSON"))
}

fn json_doc(cl: &Cluster, i: usize, model: &str) -> Value {
    match cl.get(i, &format!("/api/model/{model}/state")) {
        Ok((200, v)) => v,
        _ => Value::Null,
    }
}

fn json_has(cl: &Cluster, i: usize, model: &str, key: &str) -> bool {
    json_doc(cl, i, model)
        .get(key)
        .is_some_and(Value::is_string)
}

fn names(cl: &Cluster, i: usize, model: &str) -> BTreeSet<String> {
    cl.names(i, model).unwrap_or_default()
}

fn pending(cl: &Cluster, i: usize, model: &str) -> Option<u64> {
    cl.get(i, &format!("/api/model/{model}/metrics"))
        .ok()
        .and_then(|(s, v)| (s == 200).then(|| v["pending_ops"].as_u64()).flatten())
}

fn tokens_of(set: &BTreeSet<String>, id: &str) -> BTreeSet<String> {
    let node = format!("moirai/{S}/node/{id}");
    set.iter()
        .filter(|k| **k == node || k.starts_with(&format!("{node}/")))
        .cloned()
        .collect()
}

fn scenario(c: &mut Checks) -> Result<(), String> {
    nw16a::guard_scouting(&[])?;
    let scratch = nw16a::scratch("nw18bc")?;
    // The JSON descriptor beside SimpleUML's, for the hold's document.
    std::fs::write(
        scratch.join("metamodels").join("json.json"),
        JSON_DESCRIPTOR,
    )
    .map_err(|e| e.to_string())?;
    let binary = nw16a::node_binary()?;
    let bridge = match Bridge::start(&scratch, S) {
        Ok(b) => b,
        Err(e) => {
            c.check("BC-UP", false, &e);
            return Err(format!("BC-UP: {e}"));
        }
    };
    let (ra, rb) = (bridge.ra.port, bridge.rb.port);
    let a = start_client(&binary, &scratch, "bc-a", ra);
    let b = start_client(&binary, &scratch, "bc-b", rb);
    let (a, b) = match (a, b) {
        (Ok(a), Ok(b)) => (a, b),
        (a, b) => {
            let why = format!("a {:?} b {:?}", a.err(), b.err());
            c.check("BC-UP", false, &why);
            return Err(format!("BC-UP: {why}"));
        }
    };
    let (ar, br) = (node_ref(&a), node_ref(&b));
    let mut cl = Cluster::from_nodes(
        Transport::Zenoh,
        vec![a, b],
        scratch.clone(),
        binary.clone(),
    )?;
    let healthy = cl.await_health(0).and_then(|_| cl.await_health(1));
    if !c.check(
        "BC-UP",
        healthy.is_ok() && ra != 7447 && rb != 7447 && ra != rb,
        format!("routers on {ra} and {rb}; nodes healthy {healthy:?}"),
    ) {
        return Err("BC-UP failed".into());
    }

    // ---- witnesses, before anything is mirrored ----
    let wa = nw18z::witness_client(S, ra, &ar.principal, ar.pid, ar.http);
    let wb = nw18z::witness_client(S, rb, &br.principal, br.pid, br.http);
    c.check("BC-WITNESS-a", wa.is_ok(), format!("{wa:?}"));
    c.check("BC-WITNESS-b", wb.is_ok(), format!("{wb:?}"));
    let unlinked = bridge.unlinked();
    let only_a = nw18z::only_linked_to(ar.pid, ra, ar.http);
    let only_b = nw18z::only_linked_to(br.pid, rb, br.http);
    c.check(
        "BC-UNLINKED",
        unlinked.is_ok() && only_a.is_ok() && only_b.is_ok(),
        format!("{unlinked:?}; a {only_a:?}; b {only_b:?}"),
    );
    if wa.is_err() || wb.is_err() {
        return Err("a client was not witnessed on its router".into());
    }

    // ---- CUT: tokens mirrored, data not forwarded ----
    bridge.open_tokens();
    let mesh = cl.await_mesh(&[0, 1]);
    c.check(
        "BC-CUT-MESH",
        mesh.is_ok(),
        format!(
            "{mesh:?}; a lists {:?}, b lists {:?}",
            cl.peers_of(0),
            cl.peers_of(1)
        ),
    );
    let model = cl.create_model(0)?;
    cl.write_class(0, &model, "BC-A0")?;
    cl.join_model(1, &model)?;
    thread::sleep(Duration::from_secs(8));
    let b_names = names(&cl, 1, &model);
    let cut_to_b = bridge.dir(Side::B).cut;
    let cut_to_a = bridge.dir(Side::A).cut;
    let on_rb_from_a = bridge.ob.from_sender("bc-a").len();
    let on_ra_from_b = bridge.oa.from_sender("bc-b").len();
    c.check(
        "BC-CUT-HELD",
        !b_names.contains("BC-A0") && cut_to_b >= 1 && cut_to_a >= 1 && on_rb_from_a == 0 && on_ra_from_b == 0,
        format!(
            "b holds {b_names:?} of {model}; cut toward B {cut_to_b}, toward A {cut_to_a}; samples of bc-a on Rb {on_rb_from_a}, of bc-b on Ra {on_ra_from_b}"
        ),
    );
    let unlinked = bridge.unlinked();
    let only_a = nw18z::only_linked_to(ar.pid, ra, ar.http);
    let only_b = nw18z::only_linked_to(br.pid, rb, br.http);
    c.check(
        "BC-CUT-NOBYPASS",
        unlinked.is_ok() && only_a.is_ok() && only_b.is_ok(),
        format!("{unlinked:?}; a {only_a:?}; b {only_b:?}"),
    );

    // ---- PASS: data forwarded ----
    bridge.open_data(true);
    let adopted = cl.await_names(1, &model, &nw16a::set(&["BC-A0"]));
    c.check(
        "BC-PASS-ADOPT",
        adopted.is_ok(),
        format!("{adopted:?}; b holds {:?}", names(&cl, 1, &model)),
    );
    cl.write_class(0, &model, "BC-A1")?;
    let fwd = cl.await_names(1, &model, &nw16a::set(&["BC-A0", "BC-A1"]));
    c.check("BC-PASS-FORWARD", fwd.is_ok(), format!("{fwd:?}"));
    cl.write_class(1, &model, "BC-B1")?;
    let rev = cl.await_names(0, &model, &nw16a::set(&["BC-A0", "BC-A1", "BC-B1"]));
    c.check("BC-PASS-REVERSE", rev.is_ok(), format!("{rev:?}"));
    let recs = bridge.interceptor().records();
    let addressed_to_b = recs
        .iter()
        .filter(|r| r.to == Side::B && r.key.as_deref() == Some("moirai/default/to/bc-b/bc-a"))
        .count();
    let addressed_to_a = recs
        .iter()
        .filter(|r| r.to == Side::A && r.key.as_deref() == Some("moirai/default/to/bc-a/bc-b"))
        .count();
    let all_to_b = recs
        .iter()
        .filter(|r| r.to == Side::B && r.key.as_deref() == Some("moirai/default/all/bc-a"))
        .count();
    let all_to_a = recs
        .iter()
        .filter(|r| r.to == Side::A && r.key.as_deref() == Some("moirai/default/all/bc-b"))
        .count();
    let kinds: BTreeSet<String> = recs
        .iter()
        .filter(|r| r.key.as_deref().is_some_and(|k| k.contains("/to/")))
        .map(|r| format!("{:?}:{}", r.to, r.kind))
        .collect();
    c.check(
        "BC-PASS-ADDRESSED",
        addressed_to_b >= 1 && addressed_to_a >= 1 && all_to_b >= 1 && all_to_a >= 1,
        format!(
            "to/bc-b/bc-a {addressed_to_b}, to/bc-a/bc-b {addressed_to_a}, all/bc-a {all_to_b}, all/bc-b {all_to_a}; addressed kinds {kinds:?}"
        ),
    );
    thread::sleep(Duration::from_secs(2));
    // The bytes: what reached Rb from bc-a is exactly what the bridge passed
    // toward B, and the bridge received each of bc-a's samples on Ra once.
    let mut passed_to_b: Vec<(String, u64)> = bridge
        .interceptor()
        .records()
        .iter()
        .filter(|r| r.to == Side::B && r.action == "pass")
        .map(|r| (r.key.clone().unwrap_or_default(), r.hash))
        .collect();
    passed_to_b.sort();
    let on_rb = bridge.ob.from_sender("bc-a");
    let mut received_from_a = bridge.dir(Side::B).received_hashes;
    received_from_a.sort();
    let on_ra = bridge.oa.from_sender("bc-a");
    c.check(
        "BC-PASS-BYTES",
        on_rb == passed_to_b && on_ra == received_from_a && !on_rb.is_empty(),
        format!(
            "bc-a's samples on Rb {} = passed toward B {}: {}; on Ra {} = received by the bridge {}: {}",
            on_rb.len(),
            passed_to_b.len(),
            on_rb == passed_to_b,
            on_ra.len(),
            received_from_a.len(),
            on_ra == received_from_a
        ),
    );
    // No echo: on Rb, samples under bc-b's name are exactly the ones the
    // bridge received from Rb (bc-b's own), and on Ra exactly the ones it
    // passed toward A.
    let mut received_from_b = bridge.dir(Side::A).received_hashes;
    received_from_b.sort();
    let mut passed_to_a: Vec<(String, u64)> = bridge
        .interceptor()
        .records()
        .iter()
        .filter(|r| r.to == Side::A && r.action == "pass")
        .map(|r| (r.key.clone().unwrap_or_default(), r.hash))
        .collect();
    passed_to_a.sort();
    let b_on_rb = bridge.ob.from_sender("bc-b");
    let b_on_ra = bridge.oa.from_sender("bc-b");
    c.check(
        "BC-PASS-NOECHO",
        b_on_rb == received_from_b && b_on_ra == passed_to_a,
        format!(
            "bc-b's samples on Rb {} = received from Rb {}: {}; on Ra {} = passed toward A {}: {}; own tokens not mirrored back: toward B {}, toward A {}",
            b_on_rb.len(),
            received_from_b.len(),
            b_on_rb == received_from_b,
            b_on_ra.len(),
            passed_to_a.len(),
            b_on_ra == passed_to_a,
            bridge.dir(Side::B).tokens_ignored_own,
            bridge.dir(Side::A).tokens_ignored_own
        ),
    );

    // ---- HOLD: DT.03's marker hold through the bridge, on a JSON document ----
    let js = Json::new();
    let jdoc = cl
        .post(
            0,
            "/api/models",
            json!({ "metamodel_id": json_digest() }).to_string(),
        )
        .ok()
        .and_then(|(s, v)| {
            (200..300)
                .contains(&s)
                .then(|| v["model_id"].as_str().map(str::to_owned))
                .flatten()
        })
        .ok_or("bc-a did not create the JSON document")?;
    cl.submit(0, &jdoc, &js.put("BC-J0", 'a'))?;
    let (s, v) = cl.post(
        1,
        "/api/models",
        json!({ "model_id": jdoc, "metamodel_id": json_digest() }).to_string(),
    )?;
    if !(200..300).contains(&s) {
        return Err(format!(
            "bc-b's join of the JSON document answered {s}: {v}"
        ));
    }
    nw18::wait_until(Duration::from_secs(30), || {
        json_has(&cl, 1, &jdoc, "BC-J0").then_some(())
    })
    .ok_or("bc-b never adopted the JSON document")?;
    let ic = bridge.interceptor();
    let hold = MarkerHold::install(&ic, "BC-PRED", "BC-DEP");
    hold.start();
    cl.submit(0, &jdoc, &js.put("BC-PRED", 'p'))?;
    cl.submit(0, &jdoc, &js.put("BC-DEP", 'd'))?;
    let b_waits = || {
        (pending(&cl, 1, &jdoc)? >= 1
            && !json_has(&cl, 1, &jdoc, "BC-PRED")
            && !json_has(&cl, 1, &jdoc, "BC-DEP"))
        .then_some(())
    };
    let reached = nw18::wait_until(Duration::from_secs(15), || {
        (json_has(&cl, 0, &jdoc, "BC-PRED") && json_has(&cl, 0, &jdoc, "BC-DEP")).then_some(())
    })
    .is_some()
        && nw18::wait_until(Duration::from_secs(15), b_waits).is_some();
    let mut steady = reached;
    let window = std::time::Instant::now();
    while steady && window.elapsed() < Duration::from_secs(3) {
        steady &= b_waits().is_some();
        thread::sleep(Duration::from_millis(250));
    }
    let (kept, dep) = (hold.kept_total(), hold.dependent_through());
    let held_ok = steady && kept >= 1 && dep >= 1;
    c.check(
        "BC-HOLD-HELD",
        held_ok,
        format!(
            "{kept} frames carrying BC-PRED held, {dep} carrying BC-DEP passed; b pending {:?}, serves {}",
            pending(&cl, 1, &jdoc),
            json_doc(&cl, 1, &jdoc)
        ),
    );
    let released = hold.release();
    let settled = nw18::wait_until(Duration::from_secs(30), || {
        (json_has(&cl, 1, &jdoc, "BC-PRED")
            && json_has(&cl, 1, &jdoc, "BC-DEP")
            && pending(&cl, 1, &jdoc)? == 0
            && json_doc(&cl, 0, &jdoc) == json_doc(&cl, 1, &jdoc))
        .then_some(())
    });
    c.check(
        "BC-HOLD-RELEASED",
        held_ok && released == kept && settled.is_some(),
        format!(
            "{released} released of {kept} held; b pending {:?}, serves {}",
            pending(&cl, 1, &jdoc),
            json_doc(&cl, 1, &jdoc)
        ),
    );
    ic.clear_rule();

    // ---- TOKENS ----
    let a_on_ra = tokens_of(&bridge.oa.tokens(), "bc-a");
    let a_on_rb = tokens_of(&bridge.ob.tokens(), "bc-a");
    let b_on_rb_t = tokens_of(&bridge.ob.tokens(), "bc-b");
    let b_on_ra_t = tokens_of(&bridge.oa.tokens(), "bc-b");
    c.check(
        "BC-TOKENS-FORMS",
        a_on_ra.len() >= 2 && a_on_ra == a_on_rb && b_on_rb_t.len() >= 2 && b_on_rb_t == b_on_ra_t,
        format!("bc-a on Ra {a_on_ra:?}, on Rb {a_on_rb:?}; bc-b on Rb {b_on_rb_t:?}, on Ra {b_on_ra_t:?}"),
    );
    cl.nodes[0].kill();
    let gone = nw18::wait_until(Duration::from_secs(20), || {
        (tokens_of(&bridge.oa.tokens(), "bc-a").is_empty()
            && tokens_of(&bridge.ob.tokens(), "bc-a").is_empty()
            && cl.status_of(1, "bc-a").as_deref() != Some("Connected"))
        .then_some(())
    });
    c.check(
        "BC-TOKENS-GONE",
        gone.is_some(),
        format!(
            "after bc-a's kill: Ra {:?}, Rb {:?}, b lists bc-a {:?}",
            tokens_of(&bridge.oa.tokens(), "bc-a"),
            tokens_of(&bridge.ob.tokens(), "bc-a"),
            cl.status_of(1, "bc-a")
        ),
    );
    let restarted = start_client(&binary, &scratch, "bc-a", ra);
    let restarted = match restarted {
        Ok(n) => n,
        Err(e) => {
            c.check("BC-TOKENS-RESTART", false, &e);
            return Err(format!("restart: {e}"));
        }
    };
    let r_ref = node_ref(&restarted);
    cl.nodes[0] = restarted;
    let healthy = cl.await_health(0);
    let rw = nw18z::witness_client(S, ra, &r_ref.principal, r_ref.pid, r_ref.http);
    let back = nw18::wait_until(Duration::from_secs(30), || {
        (cl.status_of(1, "bc-a").as_deref() == Some("Connected")).then_some(())
    });
    let new_on_ra = tokens_of(&bridge.oa.tokens(), "bc-a");
    c.check(
        "BC-TOKENS-RESTART",
        healthy.is_ok() && rw.is_ok() && back.is_some() && new_on_ra.len() >= 2 && new_on_ra != a_on_ra,
        format!("{healthy:?}; {rw:?}; b lists bc-a {:?}; tokens on Ra now {new_on_ra:?} (before {a_on_ra:?})", cl.status_of(1, "bc-a")),
    );
    thread::sleep(Duration::from_secs(2));
    let (ra_now, rb_now) = (
        tokens_of(&bridge.oa.tokens(), "bc-a"),
        tokens_of(&bridge.ob.tokens(), "bc-a"),
    );
    c.check(
        "BC-TOKENS-NOGHOST",
        ra_now == rb_now
            && ra_now.len() >= 2
            && ra_now.is_disjoint(
                &a_on_ra
                    .iter()
                    .filter(|k| k.matches('/').count() == 4)
                    .cloned()
                    .collect(),
            ),
        format!("bc-a on Ra {ra_now:?}, on Rb {rb_now:?}; the old session's tokens {a_on_ra:?}"),
    );
    c.report("bridge", bridge.report());
    Ok(())
}
