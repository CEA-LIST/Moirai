//! GV.20 oracle, the own-event half (vault spec/items/GV.20.md): a replica of the interpreted
//! adapter that receives an event of its own back drops it, and handles the other events of the
//! same frame. First the Detune line's
//! dt164a2_h14_an_operation_received_back_by_its_origin_is_dropped_silently (moirai-protocol/tests/
//! dt164a2_gate.rs at archive/detune-integration-d300ea1) driven through the port, then batches,
//! answers to a frontier, a replica restarted empty under its old id, and the governed modes.

#[path = "gv20/common.rs"]
mod common;

use common::*;
use moirai_netstack::{LogId, Opaque, ReplicaFactory, ReplicaPort};
use moirai_netstack_interp::{InterpReplica, installed};
use serde_json::Value;

fn open(id: &str) -> InterpReplica {
    let members = ["a", "b", "c"].map(String::from);
    installed(open_op()).open(LOG, id, &members)
}

/// Everything a replica shows, as text.
fn shown(r: &InterpReplica) -> String {
    format!(
        "{} {} {:?} {:?}",
        r.frontier(),
        r.read_state(),
        r.model().tcsb().stability(),
        r.operations().len()
    )
}

/// a wrote a1, b wrote b1 and b2 and then took a1: b's answer to a third replica carries all three.
fn off() -> (InterpReplica, Opaque, Opaque) {
    let (mut a, mut b) = (open("a"), open("b"));
    let a1 = submit(&mut a, "a1");
    submit(&mut b, "b1");
    submit(&mut b, "b2");
    take(&mut b, "a", &a1);
    let body = answer(&mut b, &open("c"));
    assert_eq!(len(&body), 3, "set-up: b's answer");
    (a, a1, body)
}

#[test]
fn gv20_off_own_event_alone_is_dropped() {
    let (mut a, a1, _) = off();
    let before = shown(&a);
    take(&mut a, "b", &a1);
    assert_eq!(shown(&a), before);
}

/// The answer reaches a with a's own op first, second or last: a ends as a twin that got the same
/// answer without it.
#[test]
fn gv20_off_own_event_in_a_batch_is_dropped_and_the_others_handled() {
    for by in 0..3 {
        let (mut a, a1, body) = off();
        let (mut twin, _, _) = off();
        let own = event(&a1)["op"].clone();
        let others = only(&body, |e| e["op"] != own);
        assert_eq!(len(&others), 2, "set-up: b's two ops are left");
        take(&mut a, "b", &rotated(&body, by));
        assert_eq!(keys(&a), ["a1", "b1", "b2"], "rotated by {by}");
        take(&mut twin, "b", &others);
        assert_eq!(shown(&a), shown(&twin), "rotated by {by}");
    }
}

/// a's own answer to c, and its own batch of two writes, come back to a whole.
#[test]
fn gv20_off_own_answer_and_own_batch_are_dropped() {
    let mut a = open("a");
    submit(&mut a, "a1");
    let (applied, refusal, events) =
        a.submit_batch(vec![json(&put("a2", 'x')), json(&put("a3", 'x'))]);
    assert_eq!((applied, refusal), (2, None), "set-up");
    let log = LogId::parse(LOG).expect("a log id");
    let batch = a.batch_body(&log, &events);
    let body = answer(&mut a, &open("c"));
    let before = shown(&a);
    take(&mut a, "b", &batch);
    assert_eq!(shown(&a), before, "its own batch");
    take(&mut a, "b", &body);
    assert_eq!(shown(&a), before, "its own answer");
}

/// a restarts empty: its old op is dropped, what does not follow from it is delivered, and an op
/// that follows from it waits.
#[test]
fn gv20_off_a_restarted_replica_drops_its_old_op() {
    let (_, a1, body) = off();
    for by in 0..3 {
        let mut a = open("a");
        take(&mut a, "b", &rotated(&body, by));
        assert_eq!(keys(&a), ["b1", "b2"], "rotated by {by}");
        take(&mut a, "b", &a1);
        assert_eq!(keys(&a), ["b1", "b2"], "a1 alone, rotated by {by}");
        assert_eq!(a.progress().pending, 0, "rotated by {by}");
    }
    let mut b = open("b");
    take(&mut b, "a", &a1);
    let after = submit(&mut b, "b1");
    let mut a = open("a");
    take(&mut a, "b", &after);
    assert_eq!(
        a.progress().pending,
        1,
        "an op that follows from the old one"
    );
}

struct Governed {
    /// The G ops a restarted a must hear, and a later admission it may miss.
    history: Vec<Opaque>,
    later: Opaque,
    a: Peer,
    a1: Opaque,
    /// a's op written after `later`.
    a2: Opaque,
    /// b's answer to c: b's Install, a1 and b1, where b1 does not follow from a1.
    body: Opaque,
}

fn governed(mode: Mode) -> Governed {
    let (mut a, mut b, mut c) = (peer(mode, "a"), peer(mode, "b"), peer(mode, "c"));
    let history = vec![admit(&mut a, "b"), admit(&mut a, "c")];
    for op in &history {
        g_take(&mut b, op);
        g_take(&mut c, op);
    }
    let open = install(&mut b.model);
    take(&mut a.model, &b.id, &open);
    let a1 = submit(&mut a.model, "a1");
    submit(&mut b.model, "b1");
    take(&mut b.model, &a.id, &a1);
    let body = answer(&mut b.model, &c.model);
    assert_eq!(len(&body), 3, "set-up: b's answer");
    let later = admit(&mut a, "e");
    let a2 = submit(&mut a.model, "a2");
    Governed {
        history,
        later,
        a,
        a1,
        a2,
        body,
    }
}

/// a, restarted empty under its id, with its governance log up to c's admission.
fn restarted(mode: Mode, g: &Governed) -> Peer {
    let mut a = peer(mode, "a");
    for op in &g.history {
        g_take(&mut a, op);
    }
    a
}

const NONE: [u64; 3] = [0, 0, 0];

#[test]
fn gv20_governed_own_event_is_dropped_and_the_others_handled() {
    for mode in MODES {
        let mut g = governed(mode);
        for by in 0..3 {
            let mut a = restarted(mode, &g);
            let b = id(mode, "b");
            take(&mut a.model, &b, &g.a1);
            assert_eq!(a.model.progress().delivered, 0, "{mode:?}, a1 alone");
            take(&mut a.model, &b, &rotated(&g.body, by));
            assert_eq!(keys(&a.model), ["b1"], "{mode:?}, rotated by {by}");
            assert_eq!(a.model.progress().delivered, 2, "{mode:?}, rotated by {by}");
            // A genuine own event is no decision: nothing on the read-out.
            assert_eq!(a.admission(), (NONE, vec![]), "{mode:?}, rotated by {by}");
        }
        // The a that still holds its op: the same answer, its own op a copy like any other.
        take(&mut g.a.model, &id(mode, "b"), &g.body);
        assert_eq!(keys(&g.a.model), ["a1", "a2", "b1"], "{mode:?}");
        assert_eq!(g.a.admission(), (NONE, vec![]), "{mode:?}");
    }
}

/// An own event written under a governance head the restarted a has not heard yet is dropped, not
/// held, and the head's arrival changes nothing.
#[test]
fn gv20_governed_own_event_is_never_held() {
    for mode in MODES {
        let g = governed(mode);
        let mut a = restarted(mode, &g);
        take(&mut a.model, &id(mode, "b"), &g.a2);
        assert_eq!(a.admission(), (NONE, vec![]), "{mode:?}");
        g_take(&mut a, &g.later);
        assert_eq!(a.model.progress().delivered, 0, "{mode:?}");
        assert_eq!(a.model.progress().pending, 0, "{mode:?}");
    }
}

/// Every cut in `body`, in order.
fn cuts(body: &mut Value) -> Vec<&mut Value> {
    fn walk<'a>(v: &'a mut Value, out: &mut Vec<&'a mut Value>) {
        if v.get("gref").is_some() {
            out.push(v);
            return;
        }
        match v {
            Value::Object(map) => map.values_mut().for_each(|x| walk(x, out)),
            Value::Array(items) => items.iter_mut().for_each(|x| walk(x, out)),
            _ => {}
        }
    }
    let mut out = Vec::new();
    walk(body, &mut out);
    out
}

/// `body` with every cut that carries `old` as its signature carrying `new` instead.
fn resigned(body: &Opaque, old: &Value, new: &Value) -> Opaque {
    let mut body = body.clone();
    let mut changed = 0;
    for cut in cuts(&mut body) {
        if cut["signature"] == *old {
            cut["signature"] = new.clone();
            changed += 1;
        }
    }
    assert_eq!(changed, 1, "set-up: one cut carries the signature");
    body
}

/// Signed: an event that claims a's id without a's signature over it is refused at a, counted and
/// named as a signature refusal, alone and in a batch whose other events are delivered. The
/// genuine copy is then dropped with nothing more on the read-out. An event at a sequence a has
/// already delivered is a copy like any other, dropped unjudged.
#[test]
fn gv20_signed_forged_event_claiming_the_local_origin_is_refused_visibly() {
    let mut g = governed(Mode::Signed);
    let sig = |body: &Opaque| cuts(&mut body.clone())[0]["signature"].clone();
    let (own, other) = (sig(&g.a1), sig(&g.a2));
    for (what, wrong) in [
        ("another op's signature", other),
        ("no signature", Value::Null),
    ] {
        for (shape, genuine, expect) in [
            ("alone", &g.a1, vec![]),
            ("in a batch", &g.body, vec!["b1"]),
        ] {
            let mut a = restarted(Mode::Signed, &g);
            let b = id(Mode::Signed, "b");
            let forged = resigned(genuine, &own, &wrong);
            take(&mut a.model, &b, &forged);
            let check = |a: &Peer, when: &str| {
                assert_eq!(keys(&a.model), expect, "{what}, {shape}, {when}");
                let (counts, decisions) = a.admission();
                assert_eq!(
                    counts,
                    [0, 0, 1],
                    "{what}, {shape}, {when}: held, fenced, refused"
                );
                assert_eq!(decisions.len(), 1, "{what}, {shape}, {when}: {decisions:?}");
                let (decision, cause) = &decisions[0];
                assert_eq!(decision, "refused", "{what}, {shape}, {when}");
                assert!(
                    cause.contains(&a.id) && cause.contains("signature"),
                    "{what}, {shape}, {when}: {cause}"
                );
            };
            check(&a, "the forged copy");
            take(&mut a.model, &b, genuine);
            check(&a, "the genuine copy after it");
        }
        let forged = resigned(&g.a1, &own, &wrong);
        let before = (
            keys(&g.a.model),
            g.a.model.progress().delivered,
            g.a.admission(),
        );
        take(&mut g.a.model, &id(Mode::Signed, "b"), &forged);
        let after = (
            keys(&g.a.model),
            g.a.model.progress().delivered,
            g.a.admission(),
        );
        assert_eq!(after, before, "{what}, at a sequence a delivered");
    }
}
