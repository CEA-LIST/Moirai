//! DT.12b oracle, clause 1's "held": an operation by an unapproved principal,
//! arriving by event, batch, after a sync request, or served by a third party,
//! is kept in the gate's hold, not dropped and not delivered (vault
//! `spec/items/DT.12b.md`). In process (L2), crypto build.
//!
//! The scenario is `tests/dt12b_gate.rs`'s clause 1 (shared through
//! `dt12b_common::door_world`); this target reads the hold through the
//! observables the port of the gate brings from `eab1c73`:
//! `StabilitySnapshot::held` and `dropped_holds`, and the test accessor
//! `IsTcsbTest::held`. It is kept apart from `dt12b_gate.rs` so that a tree
//! without those observables leaves the other cases compiling.

#![cfg(feature = "crypto")]

mod dt12b_common;

use dt12b_common::*;
use moirai_protocol::broadcast::tcsb::IsTcsbTest;

const A: &str = "F1";

/// dt-xavier's values in dt-alice's hold, sorted.
fn held_values(alice: &Node) -> Vec<i64> {
    let id = pid(XAVIER);
    let mut values: Vec<i64> = alice
        .r(A)
        .tcsb()
        .held()
        .filter(|e| e.id().origin_id() == id)
        .map(|e| e.op().0)
        .collect();
    values.sort_unstable();
    values
}

#[test]
fn dt12b_c1_unapproved_writes_are_held_by_every_door() {
    let mut cases = Vec::new();
    for door in [Door::Event, Door::Batch, Door::SyncRequest, Door::Relay] {
        let d = door.name();
        let mut c = Checks::new(&format!("c1-hold-{d}"));
        let mut w = door_world(door);
        let s = w.alice.r(A).stability();
        let held = held_values(&w.alice);
        c.check(
            &format!("C1H-{d}-held"),
            held == w.xvalues && s.held == w.xvalues.len() && s.dropped_holds == 0,
            format!(
                "right after the door, dt-alice holds dt-xavier's {held:?} (expected {:?}); \
                 held {}, dropped_holds {}",
                w.xvalues, s.held, s.dropped_holds
            ),
        );
        c.check(
            &format!("C1H-{d}-not-pending"),
            s.pending == 0 && origin_values(&w.alice, A, XAVIER).is_empty(),
            format!(
                "neither delivered nor waiting in the inbox: pending {}, delivered {:?}",
                s.pending,
                origin_values(&w.alice, A, XAVIER)
            ),
        );
        w.rounds_and_drain();
        let s = w.alice.r(A).stability();
        let held = held_values(&w.alice);
        c.check(
            &format!("C1H-{d}-still-held"),
            held == w.xvalues
                && s.held == w.xvalues.len()
                && origin_values(&w.alice, A, XAVIER).is_empty(),
            format!(
                "after two rounds, a governance drain and anti-entropy, dt-alice holds {held:?} \
                 (held {}) and delivered {:?}",
                s.held,
                origin_values(&w.alice, A, XAVIER)
            ),
        );
        cases.push(c);
    }
    finish_all(cases);
}
