//! NW.31v oracle, the adapter path (vault spec/items/NW.31v.md). A donor's
//! state transfer, as `snapshot_for` makes it for a JsonLog, is altered in
//! one place (moirai-crdt/tests/nw31v/cases.rs) and sent to a fresh replica
//! through `apply_remote`. Every altered transfer must be refused with an
//! error naming the snapshot and its cause, never a panic, and leave the
//! replica as it was: no state, no outsider in its members, and the sound
//! transfer then adopted, after which its own write reaches the donors.
//! w1 holds the wire: the payloads and the snapshot equal those made at
//! f17980f (nw31v/wire-f17980f.json; NW31V_WIRE_OUT=<path> writes them).

#[macro_use]
#[path = "../../../moirai-crdt/tests/nw31v/cases.rs"]
mod cases;

use std::panic::{AssertUnwindSafe, catch_unwind};

use cases::{Case, OUTSIDER};
use moirai_crdt::json::{JsonLog, JsonValue};
use moirai_netstack::{ReplicaFactory, ReplicaPort};
use moirai_netstack_crdt::{UpstreamReplica, factory};
use serde_json::{Value, json};

type Port = UpstreamReplica<JsonLog>;

fn open(id: &str, members: &[String]) -> Port {
    factory::<JsonLog, JsonValue>().open("doc", id, members)
}

/// a, b and c each increment once and every increment reaches the two
/// others. Returns the three, the three payloads and a's transfer.
fn donor() -> (Vec<Port>, Vec<Value>, Value) {
    let ids = ["a", "b", "c"].map(String::from);
    let mut r: Vec<Port> = ids.iter().map(|id| open(id, &ids)).collect();
    let incs: Vec<Value> = r
        .iter_mut()
        .map(|x| {
            x.submit(json!({ "Number": { "Inc": 1.0 } }))
                .expect("the increment is taken")
        })
        .collect();
    for (i, inc) in incs.iter().enumerate() {
        for j in (0..3).filter(|&j| j != i) {
            r[j].apply_remote(&ids[i], inc.clone())
                .expect("the increment is applied");
        }
    }
    let transfer = r[0]
        .snapshot_for("g")
        .expect("a replica with history offers a snapshot")
        .expect("the snapshot is made");
    (r, incs, transfer)
}

fn refused(case: &Case) {
    let (mut r, _, sound) = donor();
    let mut bad = sound.clone();
    let part = &mut bad["snapshot"];
    let (mut s, mut l) = (part["tcsb"].take(), part["state"].take());
    (case.alter)(&mut s, &mut l);
    (part["tcsb"], part["state"]) = (s, l);
    assert_ne!(bad, sound, "set-up: {} changed nothing", case.name);

    let mut g = open("g", &["g".to_string()]);
    let before = g.read_state();
    let outcome = catch_unwind(AssertUnwindSafe(|| g.apply_remote("a", bad)))
        .unwrap_or_else(|_| panic!("{}: apply_remote panicked", case.name));
    let why = match outcome {
        Ok(()) => panic!("{}: accepted", case.name),
        Err(why) => why,
    };
    assert!(
        why.contains("snapshot"),
        "{}: the refusal does not name the snapshot: {why}",
        case.name
    );
    if let Some(cause) = case.cause {
        assert!(
            why.contains(cause),
            "{}: the refusal does not name {cause:?}: {why}",
            case.name
        );
    }
    assert_eq!(
        g.read_state(),
        before,
        "{}: a refused snapshot changed the state",
        case.name
    );
    assert!(
        !g.members().iter().any(|m| m == OUTSIDER),
        "{}: the outsider is left in the members: {:?}",
        case.name,
        g.members()
    );

    g.apply_remote("a", sound)
        .expect("the sound transfer is adopted after a refusal");
    assert_eq!(
        g.read_state(),
        r[0].read_state(),
        "{}: g reads as a",
        case.name
    );
    let inc = g
        .submit(json!({ "Number": { "Inc": 1.0 } }))
        .expect("g's increment is taken");
    r[1].apply_remote("g", inc)
        .expect("g's increment reaches b");
    assert_eq!(
        r[1].read_state(),
        g.read_state(),
        "{}: b reads as g",
        case.name
    );
    assert_ne!(
        r[1].read_state(),
        r[0].read_state(),
        "{}: g's increment counted at b",
        case.name
    );
}

nw31v_cases!(refused:
    nw31v_adapter_m1_row_outsider = "m1_row_outsider",
    nw31v_adapter_m2_outbox_id_outsider = "m2_outbox_id_outsider",
    nw31v_adapter_m3_outbox_version_outsider = "m3_outbox_version_outsider",
    nw31v_adapter_m4_stable_outsider = "m4_stable_outsider",
    nw31v_adapter_m5_log_event_id_outsider = "m5_log_event_id_outsider",
    nw31v_adapter_p1_row_appended_outsider_origin = "p1_row_appended_outsider_origin",
    nw31v_adapter_p2_row_member_inserted = "p2_row_member_inserted",
    nw31v_adapter_p3_outbox_version_member_inserted = "p3_outbox_version_member_inserted",
    nw31v_adapter_s1_rows_short = "s1_rows_short",
    nw31v_adapter_s2_rows_long = "s2_rows_long",
    nw31v_adapter_s3_rows_swapped = "s3_rows_swapped",
    nw31v_adapter_s4_outbox_version_origin = "s4_outbox_version_origin",
    nw31v_adapter_g1_log_event_id_index = "g1_log_event_id_index",
    nw31v_adapter_g2_log_version_origin_index = "g2_log_version_origin_index",
    nw31v_adapter_g3_log_version_entries = "g3_log_version_entries",
);

#[test]
fn nw31v_adapter_w1_wire_is_f17980f() {
    let (_, incs, transfer) = donor();
    let wire = json!({ "payloads": incs, "transfer": transfer });
    if let Ok(path) = std::env::var("NW31V_WIRE_OUT") {
        std::fs::write(path, serde_json::to_string_pretty(&wire).unwrap()).unwrap();
        return;
    }
    let base: Value = serde_json::from_str(include_str!("nw31v/wire-f17980f.json")).unwrap();
    assert_eq!(
        wire, base,
        "the payloads or the snapshot differ from f17980f's"
    );
}
