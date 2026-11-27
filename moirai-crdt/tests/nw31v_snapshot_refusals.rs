//! NW.31v oracle, the protocol path (vault spec/items/NW.31v.md). A donor's
//! state transfer (its snapshot and its JsonLog, as JSON) is altered in one
//! place (nw31v/cases.rs) and taken by the caller contract that
//! `StateSnapshot` documents: deserialize the snapshot, `validate_members`,
//! decode the log under `resolver().with_members`, then `Replica::adopt`.
//! Every altered transfer must be refused, with its cause, by one of the
//! first three steps, never accepted by adopt and never a panic. The sound
//! transfer goes through the same contract and the joiner takes part.

#[macro_use]
#[path = "nw31v/cases.rs"]
mod cases;

use std::panic::{AssertUnwindSafe, catch_unwind};

use cases::Case;
use moirai_crdt::{
    counter::update::CounterUpdate,
    json::{Json, JsonChildValue, JsonLog, JsonValue},
};
use moirai_protocol::{
    broadcast::tcsb::{StateSnapshot, Tcsb},
    data_type::query::Read,
    replica::{IsReplica, Replica, ReplicaId},
};
use serde_json::Value;

type R = Replica<JsonLog, Tcsb<Json>>;

fn inc() -> Json {
    Json::Number(CounterUpdate::Inc(1.0))
}

fn read(r: &R) -> Value {
    serde_json::to_value(r.query(&Read::<JsonValue>::new())).unwrap()
}

/// a, b and c each increment twice, every event delivered to the two others;
/// then a increments once more, delivered to b only. Returns the three and
/// a's transfer as JSON, [snapshot, log].
fn donor() -> (Vec<R>, Value) {
    let ids = ["a", "b", "c"];
    let mut r: Vec<R> = ids
        .iter()
        .map(|id| R::bootstrap(ReplicaId::from(*id), &ids))
        .collect();
    for _ in 0..2 {
        let sent: Vec<_> = r.iter_mut().map(|x| x.send(inc()).unwrap()).collect();
        for (i, m) in sent.iter().enumerate() {
            for (j, to) in r.iter_mut().enumerate() {
                if i != j {
                    to.receive(m.clone());
                }
            }
        }
    }
    let a3 = r[0].send(inc()).unwrap();
    r[1].receive(a3);
    let transfer = serde_json::to_value((r[0].snapshot(), r[0].log())).unwrap();
    (r, transfer)
}

/// The caller contract. Err(step, cause) when a step refuses or adopt panics.
fn take(transfer: Value) -> Result<R, (&'static str, String)> {
    let [snapshot, log]: [Value; 2] = serde_json::from_value(transfer).unwrap();
    let snapshot: StateSnapshot<Json> =
        serde_json::from_value(snapshot).map_err(|e| ("deserialize", e.to_string()))?;
    snapshot.validate_members().map_err(|m| {
        (
            "validate_members",
            format!("{m} is not in its member table"),
        )
    })?;
    let log: JsonLog = snapshot
        .resolver()
        .with_members(|| serde_json::from_value(log))
        .map_err(|e| ("decode the log", e.to_string()))?;
    let mut d = R::bootstrap(ReplicaId::from("d"), &["d"]);
    catch_unwind(AssertUnwindSafe(|| d.adopt(snapshot, log)))
        .map_err(|_| ("adopt", "adopt panicked".to_string()))?;
    Ok(d)
}

fn refused(case: &Case) {
    let (_, sound) = donor();
    let mut bad = sound.clone();
    let (mut s, mut l) = (bad[0].take(), bad[1].take());
    (case.alter)(&mut s, &mut l);
    (bad[0], bad[1]) = (s, l);
    assert_ne!(bad, sound, "set-up: {} changed nothing", case.name);
    let outcome = catch_unwind(AssertUnwindSafe(|| take(bad)))
        .unwrap_or_else(|_| panic!("{}: the contract panicked before adopt", case.name));
    match outcome {
        Ok(_) => panic!("{}: accepted", case.name),
        Err(("adopt", why)) => panic!("{}: reached adopt, which {why}", case.name),
        Err((step, why)) => {
            if let Some(cause) = case.cause {
                assert!(
                    why.contains(cause),
                    "{}: refused at {step} without naming {cause:?}: {why}",
                    case.name
                );
            }
        }
    }
}

nw31v_cases!(refused:
    nw31v_protocol_m1_row_outsider = "m1_row_outsider",
    nw31v_protocol_m2_outbox_id_outsider = "m2_outbox_id_outsider",
    nw31v_protocol_m3_outbox_version_outsider = "m3_outbox_version_outsider",
    nw31v_protocol_m4_stable_outsider = "m4_stable_outsider",
    nw31v_protocol_m5_log_event_id_outsider = "m5_log_event_id_outsider",
    nw31v_protocol_p1_row_appended_outsider_origin = "p1_row_appended_outsider_origin",
    nw31v_protocol_p2_row_member_inserted = "p2_row_member_inserted",
    nw31v_protocol_p3_outbox_version_member_inserted = "p3_outbox_version_member_inserted",
    nw31v_protocol_s1_rows_short = "s1_rows_short",
    nw31v_protocol_s2_rows_long = "s2_rows_long",
    nw31v_protocol_s3_rows_swapped = "s3_rows_swapped",
    nw31v_protocol_s4_outbox_version_origin = "s4_outbox_version_origin",
    nw31v_protocol_g1_log_event_id_index = "g1_log_event_id_index",
    nw31v_protocol_g2_log_version_origin_index = "g2_log_version_origin_index",
    nw31v_protocol_g3_log_version_entries = "g3_log_version_entries",
);

#[test]
fn nw31v_protocol_w0_sound_transfer_is_adopted() {
    let (mut r, sound) = donor();
    let mut d = take(sound)
        .unwrap_or_else(|(step, why)| panic!("the sound transfer refused at {step}: {why}"));
    assert_eq!(read(&d), read(&r[0]), "d reads as a");
    let d1 = d.send(inc()).unwrap();
    for x in r.iter_mut() {
        x.receive(d1.clone());
    }
    let eight = JsonValue::Value(Box::new(JsonChildValue::Number(8.0)));
    assert_eq!(
        read(&r[1]),
        serde_json::to_value(eight).unwrap(),
        "b after d's write"
    );
    assert_eq!(read(&d), read(&r[1]), "d reads as b");
}
