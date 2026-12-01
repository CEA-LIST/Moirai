//! GV.10 L2 checks (vault spec/items/GV.10.md): a governed model log holds at most 1024 remote ops
//! per origin and 16384 in all while their governance is missing; an op past a cap is dropped, not
//! held, counted per cap on G's read-out (GET /api/governance without "mode"), and fetched again by
//! the node's sync path once the governance arrives, so the receiver converges with a peer that has
//! everything while the writers stay offline. Driven in process as tests/gv04 does, through
//! governed(factory(), Some(genesis)) and the port traits only. The contract the spec registers:
//!   admission[<log>].dropped = {per_origin, per_log}: ops dropped since start, per cap
//!   admission[<log>].last_drop = the latest drop's cause, naming its origin, the cap
//!                                ("per-origin cap" or "per-log cap") and its size (1024 or 16384)
//! tests/gv10/gate.sh also counts the stderr lines of each test that name a drop (one per origin).

#[path = "../../adapters/interp/tests/nw31p/common.rs"]
mod common;

use common::{LOG as M, json, open_op, put};
use moirai_governance::policy::{Credential, Role};
use moirai_governance::{GenesisCertificate, GovOp, Policy, Principal};
use moirai_netstack::{LogId, Opaque, ReplicaFactory, ReplicaPort};
use moirai_netstack_governed::{GovernedFactory, governed, log_id};
use moirai_netstack_interp::{Factory, factory};
use serde_json::Value;

type Port = <GovernedFactory<Factory> as ReplicaFactory>::Replica;

/// The caps, from the Detune line (moirai-detune d300ea1, MAX_HELD_PER_ORIGIN and MAX_HELD).
const PER_ORIGIN: usize = 1024;
const PER_LOG: usize = 16_384;

struct Peer {
    id: &'static str,
    _factory: GovernedFactory<Factory>,
    model: Port,
    gov: Port,
}

fn principal(who: &str) -> Principal {
    Principal::new(who).expect("a principal")
}

fn peer(id: &'static str, genesis: &GenesisCertificate) -> Peer {
    let mut f = governed(factory(), Some(genesis.clone()));
    let me = [id.to_string()];
    let model = f.open(M, id, &me);
    let gov = f.open(log_id(&genesis.session_id()).as_str(), id, &me);
    Peer {
        id,
        _factory: f,
        model,
        gov,
    }
}

fn admit(p: &mut Peer, who: &str) -> Opaque {
    let op = GovOp::Approve {
        principal: principal(who),
        role: Role::Member,
        credential: Credential::Human,
    };
    p.gov
        .submit(serde_json::to_value(op).expect("a governance op serializes"))
        .unwrap_or_else(|e| panic!("set-up: {} refused a governance op: {e}", p.id))
}

fn g_take(to: &mut Peer, from: &str, body: &Opaque) {
    to.gov
        .apply_remote(from, body.clone())
        .unwrap_or_else(|e| panic!("set-up: {}'s G refused ops from {from}: {e}", to.id));
}

fn submit(p: &mut Peer, op: Value) -> Opaque {
    p.model
        .submit(op)
        .unwrap_or_else(|e| panic!("set-up: {} refused its write: {e}", p.id))
}

fn took(to: &mut Peer, from: &str, body: &Opaque) {
    to.model
        .apply_remote(from, body.clone())
        .unwrap_or_else(|e| panic!("set-up: {} refused a body from {from}: {e}", to.id));
}

/// What `asker` lacks of M, from `donor`, through the node's sync path, applied at `asker`.
fn sync(asker: &mut Peer, donor: &mut Peer) {
    let log = LogId::parse(M).expect("a log id");
    let since = asker.model.sync_body(&log);
    let frontier = donor.model.frontier_in(&since);
    let ops = donor
        .model
        .ops_since(frontier)
        .unwrap_or_else(|e| panic!("set-up: {} did not answer {}: {e}", donor.id, asker.id));
    let batch = donor.model.batch_body(&log, &[ops]);
    took(asker, donor.id, &batch);
}

fn keys(p: &Peer) -> Vec<String> {
    let mut keys: Vec<String> = match p.model.read_state() {
        Value::Object(map) => map.keys().cloned().collect(),
        _ => Vec::new(),
    };
    keys.sort();
    keys
}

fn short(v: &Value) -> String {
    v.to_string().chars().take(400).collect()
}

/// M's entry on `p`'s G read-out.
fn admission(p: &Peer) -> Value {
    let view = p.gov.read_state();
    let entry = view["admission"][M].clone();
    assert!(
        entry.is_object(),
        "{}'s G read-out has no admission.{M}: {}",
        p.id,
        short(&view)
    );
    entry
}

fn held(p: &Peer) -> u64 {
    let entry = admission(p);
    entry["held"]
        .as_u64()
        .unwrap_or_else(|| panic!("{}: no admission.{M}.held: {}", p.id, short(&entry)))
}

/// (per_origin, per_log, last_drop) from `p`'s read-out.
fn dropped(p: &Peer) -> (u64, u64, String) {
    let entry = admission(p);
    let n = |k: &str| {
        entry["dropped"][k].as_u64().unwrap_or_else(|| {
            panic!(
                "{}'s read-out has no admission.{M}.dropped.{k}: {}",
                p.id,
                short(&entry)
            )
        })
    };
    let last = entry["last_drop"]
        .as_str()
        .unwrap_or_else(|| {
            panic!(
                "{}'s read-out has no admission.{M}.last_drop: {}",
                p.id,
                short(&entry)
            )
        })
        .to_string();
    (n("per_origin"), n("per_log"), last)
}

fn key(origin: &str, i: usize) -> String {
    format!("{origin}-{i:05}")
}

/// The founder a, the receiver c, `writers` and e, all admitted by a. Everyone but c hears e's
/// admission, so every writer's op names a G head c lacks. Returns e's admission for c to take.
fn cluster(a: &mut Peer, c: &mut Peer, writers: &mut [Peer]) -> Opaque {
    let mut ids = vec!["c"];
    ids.extend(writers.iter().map(|w| w.id));
    for who in ids {
        let op = admit(a, who);
        g_take(c, "a", &op);
        for w in writers.iter_mut() {
            g_take(w, "a", &op);
        }
    }
    let open = submit(a, json(&open_op()));
    took(c, "a", &open);
    for w in writers.iter_mut() {
        took(w, "a", &open);
    }
    let e = admit(a, "e");
    for w in writers.iter_mut() {
        g_take(w, "a", &e);
    }
    e
}

/// `w` writes `n` ops, each sent to c at once (live gossip, every answer Ok: the node stops a batch
/// at the first Err); a takes them all afterwards through the sync path.
fn flood(w: &mut Peer, n: usize, c: &mut Peer, a: &mut Peer) {
    for i in 1..=n {
        let body = submit(w, json(&put(&key(w.id, i), 'x')));
        assert_eq!(
            c.model.apply_remote(w.id, body),
            Ok(()),
            "c answered Err to {}'s op {i}: a hold or a drop must answer Ok",
            w.id
        );
    }
    sync(a, w);
}

/// One origin sends 20,000 ops c cannot judge yet: c holds the first 1024 and drops the rest,
/// counted under the per-origin cap; once e's admission arrives c delivers the 1024 and, with the
/// writer offline, fetches the rest from a. The writer comes back and all three converge.
#[test]
fn gv10_one_origin_past_its_cap_is_dropped_counted_and_caught_up() {
    let g = GenesisCertificate::create_unsigned(principal("a"), "gv10", Policy::default());
    let (mut a, mut c) = (peer("a", &g), peer("c", &g));
    let mut ws = vec![peer("fl", &g)];
    let e = cluster(&mut a, &mut c, &mut ws);
    let mut fl = ws.pop().expect("the writer");
    const N: usize = 20_000;
    flood(&mut fl, N, &mut c, &mut a);
    assert_eq!(keys(&a).len(), N, "set-up: a did not deliver fl's {N} ops");
    assert!(
        keys(&c).is_empty(),
        "c delivered ops whose gref names a G head it lacks"
    );
    assert_eq!(
        held(&c),
        PER_ORIGIN as u64,
        "c holds {} of fl's ops, not the per-origin cap {PER_ORIGIN}",
        held(&c)
    );
    let (per_origin, per_log, last) = dropped(&c);
    assert_eq!(
        (per_origin, per_log),
        ((N - PER_ORIGIN) as u64, 0),
        "c's dropped counts (per_origin, per_log) are not ({}, 0)",
        N - PER_ORIGIN
    );
    for word in ["fl", "per-origin cap", "1024"] {
        assert!(
            last.contains(word),
            "c's last_drop does not name {word:?}: {last}"
        );
    }

    // e's admission alone: the held 1024 are the first ones fl wrote, so they deliver.
    g_take(&mut c, "a", &e);
    let first: Vec<String> = (1..=PER_ORIGIN).map(|i| key("fl", i)).collect();
    assert_eq!(
        keys(&c),
        first,
        "after e's admission c did not deliver exactly fl's first {PER_ORIGIN} ops"
    );
    assert_eq!(held(&c), 0, "c still holds ops after e's admission");

    // fl offline: c catches up from a.
    sync(&mut c, &mut a);
    assert_eq!(
        keys(&c).len(),
        N,
        "c did not fetch the dropped ops again from a"
    );
    assert_eq!(
        c.model.read_state(),
        a.model.read_state(),
        "c did not converge with a"
    );
    assert_eq!(c.model.progress().pending, 0, "c still has ops pending");
    assert_eq!(held(&c), 0, "c holds ops after the catch-up");
    assert_eq!(
        (dropped(&c).0, dropped(&c).1),
        ((N - PER_ORIGIN) as u64, 0),
        "a fetched-again op was counted as dropped again"
    );

    // fl back: one more op, taken live by c and a, and fl catches up with c.
    let last_op = submit(&mut fl, json(&put(&key("fl", N + 1), 'x')));
    took(&mut c, "fl", &last_op);
    took(&mut a, "fl", &last_op);
    sync(&mut fl, &mut c);
    assert_eq!(
        keys(&c).len(),
        N + 1,
        "c did not deliver fl's op after its return"
    );
    assert_eq!(
        c.model.read_state(),
        a.model.read_state(),
        "c and a differ after fl's return"
    );
    assert_eq!(
        fl.model.read_state(),
        c.model.read_state(),
        "fl and c differ after fl's return"
    );
}

/// Twenty origins send 1000 ops each, none past its own cap: c holds 16384 in all (w00 to w15 whole,
/// w16's first 384) and drops the other 3616 under the per-log cap; e's admission and a catch-up
/// from a, the writers offline, bring c to a's state.
#[test]
fn gv10_many_origins_reach_the_per_log_cap() {
    const WRITERS: [&str; 20] = [
        "w00", "w01", "w02", "w03", "w04", "w05", "w06", "w07", "w08", "w09", "w10", "w11", "w12",
        "w13", "w14", "w15", "w16", "w17", "w18", "w19",
    ];
    const EACH: usize = 1000;
    let g = GenesisCertificate::create_unsigned(principal("a"), "gv10", Policy::default());
    let (mut a, mut c) = (peer("a", &g), peer("c", &g));
    let mut ws: Vec<Peer> = WRITERS.iter().map(|id| peer(id, &g)).collect();
    let e = cluster(&mut a, &mut c, &mut ws);
    for w in ws.iter_mut() {
        flood(w, EACH, &mut c, &mut a);
    }
    let total = WRITERS.len() * EACH;
    assert_eq!(
        keys(&a).len(),
        total,
        "set-up: a did not deliver the {total} ops"
    );
    assert!(
        keys(&c).is_empty(),
        "c delivered ops whose gref names a G head it lacks"
    );
    assert_eq!(
        held(&c),
        PER_LOG as u64,
        "c holds {} ops, not the per-log cap {PER_LOG}",
        held(&c)
    );
    let (per_origin, per_log, last) = dropped(&c);
    assert_eq!(
        (per_origin, per_log),
        (0, (total - PER_LOG) as u64),
        "c's dropped counts (per_origin, per_log) are not (0, {})",
        total - PER_LOG
    );
    for word in ["w19", "per-log cap", "16384"] {
        assert!(
            last.contains(word),
            "c's last_drop does not name {word:?}: {last}"
        );
    }

    g_take(&mut c, "a", &e);
    assert_eq!(
        keys(&c).len(),
        PER_LOG,
        "after e's admission c did not deliver the {PER_LOG} held ops"
    );
    assert_eq!(held(&c), 0, "c still holds ops after e's admission");

    sync(&mut c, &mut a);
    assert_eq!(
        keys(&c).len(),
        total,
        "c did not fetch the dropped ops again from a"
    );
    assert_eq!(
        c.model.read_state(),
        a.model.read_state(),
        "c did not converge with a"
    );
    assert_eq!(c.model.progress().pending, 0, "c still has ops pending");
    assert_eq!(held(&c), 0, "c holds ops after the catch-up");
    assert_eq!(
        (dropped(&c).0, dropped(&c).1),
        (0, (total - PER_LOG) as u64),
        "a fetched-again op was counted as dropped again"
    );
}
