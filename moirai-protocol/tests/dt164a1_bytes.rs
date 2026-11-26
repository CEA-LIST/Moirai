//! DT.164a1 oracle (spec: cea-cdrt-knowledge/spec/items/DT.164a1.md): an
//! ungoverned event, and a matrix clock as 356242b puts it on the wire (the
//! `delivered`, `rows` and `stable` of a state snapshot), serialize byte for
//! byte as 356242b serialized them, and 356242b's bytes decode and re-encode
//! unchanged. The constants were printed by this file's `script` at 356242b
//! (the recording command is in the spec).

#![cfg(feature = "serde")]

use moirai_protocol::{
    broadcast::{
        internalizer::Interner,
        tcsb::{IsTcsb, StateSnapshot, Tcsb},
    },
    event::Event,
    replica::ReplicaId,
};
use serde::{Serialize, de::DeserializeOwned};

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct Op(u32);

const EVENTS_356242B: [(&str, &str); 4] = [
    (
        "a1",
        r#"{"id":{"idx":0,"seq":1,"resolver":["a","b"],"disambiguator":null},"lamport":1,"op":7,"version":{"entries":[1,0],"origin_idx":0,"resolver":["a","b"]}}"#,
    ),
    (
        "b1",
        r#"{"id":{"idx":0,"seq":1,"resolver":["b","a"],"disambiguator":null},"lamport":2,"op":8,"version":{"entries":[1,1],"origin_idx":0,"resolver":["b","a"]}}"#,
    ),
    (
        "a2",
        r#"{"id":{"idx":0,"seq":2,"resolver":["a","b"],"disambiguator":null},"lamport":3,"op":9,"version":{"entries":[2,1],"origin_idx":0,"resolver":["a","b"]}}"#,
    ),
    (
        "batch[0]",
        r#"{"id":{"idx":0,"seq":2,"resolver":["a","b"],"disambiguator":null},"lamport":3,"op":9,"version":{"entries":[2,1],"origin_idx":0,"resolver":["a","b"]}}"#,
    ),
];

const SNAPSHOTS_356242B: [(&str, &str); 2] = [
    (
        "a",
        r#"{"delivered":{"entries":[2,1],"origin_idx":0,"resolver":["a","b"]},"rows":[{"entries":[2,1],"origin_idx":0,"resolver":["a","b"]},{"entries":[1,1],"origin_idx":1,"resolver":["a","b"]}],"stable":{"entries":[1,1],"resolver":["a","b"]},"outbox":[{"id":{"idx":0,"seq":2,"resolver":["a","b"],"disambiguator":null},"lamport":3,"op":9,"version":{"entries":[2,1],"origin_idx":0,"resolver":["a","b"]}}]}"#,
    ),
    (
        "b",
        r#"{"delivered":{"entries":[1,1],"origin_idx":0,"resolver":["b","a"]},"rows":[{"entries":[1,1],"origin_idx":0,"resolver":["b","a"]},{"entries":[0,1],"origin_idx":1,"resolver":["b","a"]}],"stable":{"entries":[0,1],"resolver":["b","a"]},"outbox":[{"id":{"idx":0,"seq":1,"resolver":["b","a"],"disambiguator":null},"lamport":2,"op":8,"version":{"entries":[1,1],"origin_idx":0,"resolver":["b","a"]}}]}"#,
    ),
];

fn json<T: Serialize>(value: &T) -> String {
    serde_json::to_string(value).expect("encode")
}

/// `a` sends 7; `b` delivers it, stabilizes and sends 8; `a` delivers that,
/// stabilizes and sends 9; `a` answers `b`'s pull. No plane anywhere.
fn script() -> (Vec<(&'static str, String)>, Vec<(&'static str, String)>) {
    let mut ia = Interner::new();
    let (a_idx, _) = ia.intern(&ReplicaId::from("a"));
    ia.intern(&ReplicaId::from("b"));
    let mut a: Tcsb<Op> = Tcsb::new(a_idx, ia);
    let mut ib = Interner::new();
    let (b_idx, _) = ib.intern(&ReplicaId::from("b"));
    ib.intern(&ReplicaId::from("a"));
    let mut b: Tcsb<Op> = Tcsb::new(b_idx, ib);

    let a1 = a.send(Op(7));
    b.receive(a1.clone());
    while b.next_causally_ready().is_some() {}
    b.is_stable();
    let b1 = b.send(Op(8));
    a.receive(b1.clone());
    while a.next_causally_ready().is_some() {}
    a.is_stable();
    let a2 = a.send(Op(9));
    let batch = a.pull(b.since());
    let events = vec![
        ("a1", json(a1.event())),
        ("b1", json(b1.event())),
        ("a2", json(a2.event())),
        ("batch[0]", json(&batch.batch().events()[0])),
    ];
    let snapshots = vec![("a", json(&a.snapshot())), ("b", json(&b.snapshot()))];
    (events, snapshots)
}

fn same_bytes<T: Serialize + DeserializeOwned>(now: &[(&str, String)], then: &[(&str, &str)]) {
    assert_eq!(now.len(), then.len());
    for ((name, now), (_, then)) in now.iter().zip(then) {
        assert_eq!(
            now, then,
            "{name}: this tree wrote\n{now}\n356242b wrote\n{then}"
        );
        let back: T = serde_json::from_str(then).expect("356242b's bytes decode");
        assert_eq!(
            &json(&back),
            then,
            "{name}: 356242b's bytes do not re-encode unchanged"
        );
    }
}

#[test]
fn dt164a1_ungoverned_events_serialize_as_at_356242b() {
    same_bytes::<Event<Op>>(&script().0, &EVENTS_356242B);
}

#[test]
fn dt164a1_ungoverned_snapshots_serialize_as_at_356242b() {
    same_bytes::<StateSnapshot<Op>>(&script().1, &SNAPSHOTS_356242B);
}
