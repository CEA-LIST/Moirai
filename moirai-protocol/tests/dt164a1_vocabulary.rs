//! DT.164a1 oracle (spec: cea-cdrt-knowledge/spec/items/DT.164a1.md), the
//! two hooks of the port design (DT.164a-port-design.md section 2.2) this piece
//! owns besides the vocabulary itself.
//!
//! H5: the stable frontier over a matrix clock with an admission mask. On
//! 356242b's own two matrix-clock cases (no mask) the rule answers what 356242b
//! answers; on a mask promotion it answers what 388715b answers: counted rows
//! only, never below the previous frontier, and the previous frontier when no
//! row is counted. Expected values are computed by hand in the spec.
//!
//! H1: the authenticator names the log by its text (`&str`), since the log id
//! lives in `moirai-network` on this line.

use moirai_protocol::{
    broadcast::internalizer::{Interner, Resolver},
    clock::{
        causal_frontier::CausalFrontier,
        matrix_clock::{Denominator, MatrixClock},
        version_vector::{Seq, Version},
    },
    event::{Event, id::EventId, lamport::Lamport},
    governance::signature::{Attestation, EventAuthenticator, Unauthenticated},
    replica::{ReplicaId, ReplicaIdx},
};

fn intern(interner: &mut Interner, ids: &[&str]) {
    for id in ids {
        interner.intern(&ReplicaId::from(*id));
    }
}

fn row(resolver: &Resolver, idx: usize, seqs: &[Seq]) -> Version {
    let mut version = Version::new(ReplicaIdx(idx), resolver.clone());
    for (col, seq) in seqs.iter().enumerate() {
        version.set_by_idx(ReplicaIdx(col), *seq);
    }
    version
}

fn frontier(resolver: &Resolver, seqs: &[Seq]) -> CausalFrontier {
    CausalFrontier::from(row(resolver, 0, seqs))
}

fn clock(resolver: &Resolver, rows: &[&[Seq]]) -> MatrixClock {
    let mut mc = MatrixClock::new(ReplicaIdx(0), resolver.clone());
    for (idx, seqs) in rows.iter().enumerate() {
        mc.set_by_idx(ReplicaIdx(idx), row(resolver, idx, seqs));
    }
    mc
}

/// 356242b's `column_wise_min` case, every column rescanned from an empty
/// frontier: the incremental rule gives the full minimum.
#[test]
#[allow(deprecated)]
fn dt164a1_h5_p_case_1_rescan_from_empty_is_the_full_minimum() {
    let mut interner = Interner::new();
    intern(&mut interner, &["A", "B", "C"]);
    let r = interner.resolver();
    let mc = clock(&r, &[&[10, 6, 5], &[8, 6, 3], &[9, 4, 5]]);
    let all = [ReplicaIdx(0), ReplicaIdx(1), ReplicaIdx(2)];
    let svv = mc.column_wise_min_incremental(&CausalFrontier::new(r.clone()), &all);
    assert_eq!(svv, frontier(&r, &[8, 4, 3]));
    assert_eq!(svv, mc.column_wise_min());
}

/// 356242b's `column_wise_min_incremental_advances_only_changed_columns` case.
#[test]
#[allow(deprecated)]
fn dt164a1_h5_p_case_2_advances_only_changed_columns() {
    let mut interner = Interner::new();
    intern(&mut interner, &["A", "B", "C"]);
    let r = interner.resolver();
    let mut mc = clock(&r, &[&[5, 11, 1], &[4, 11, 0], &[1, 8, 2]]);
    let baseline = frontier(&r, &[1, 8, 0]);
    assert_eq!(mc.column_wise_min(), baseline);
    mc.set_by_idx(ReplicaIdx(2), row(&r, 2, &[3, 10, 2]));
    let svv = mc.column_wise_min_incremental(&baseline, &[ReplicaIdx(0), ReplicaIdx(1)]);
    assert_eq!(svv, frontier(&r, &[3, 10, 0]));
    assert_eq!(svv, mc.column_wise_min());
}

/// A member added outside the denominator, promoted into it while its row sits
/// below the frontier, then every row masked. 356242b's rule (every row, stop
/// at `entry == svv`) answers [1, 1, 0] at each of the three steps.
#[test]
fn dt164a1_h5_mask_promotion_holds_the_frontier_at_its_floor() {
    let mut interner = Interner::new();
    intern(&mut interner, &["A", "B"]);
    let mut mc = MatrixClock::new(ReplicaIdx(0), interner.resolver());
    intern(&mut interner, &["C"]);
    let r = interner.resolver();
    mc.add_replica_with(ReplicaIdx(2), Denominator::Masked);
    assert!(mc.is_admitted(ReplicaIdx(0)) && mc.is_admitted(ReplicaIdx(1)));
    assert!(!mc.is_admitted(ReplicaIdx(2)));
    let cols = [ReplicaIdx(0), ReplicaIdx(1)];

    mc.set_by_idx(ReplicaIdx(0), row(&r, 0, &[5, 5, 0]));
    mc.set_by_idx(ReplicaIdx(1), row(&r, 1, &[5, 5, 0]));
    mc.set_by_idx(ReplicaIdx(2), row(&r, 2, &[1, 1, 0]));
    let svv = mc.column_wise_min_incremental(&frontier(&r, &[0, 0, 0]), &cols);
    assert_eq!(
        svv,
        frontier(&r, &[5, 5, 0]),
        "a masked row held the frontier back"
    );

    mc.set_denominator(ReplicaIdx(2), Denominator::Counted);
    assert!(mc.is_admitted(ReplicaIdx(2)));
    mc.set_by_idx(ReplicaIdx(0), row(&r, 0, &[6, 6, 0]));
    mc.set_by_idx(ReplicaIdx(1), row(&r, 1, &[6, 6, 0]));
    let svv = mc.column_wise_min_incremental(&svv, &cols);
    assert_eq!(
        svv,
        frontier(&r, &[5, 5, 0]),
        "a promoted row moved the frontier back"
    );

    for idx in 0..3 {
        mc.set_denominator(ReplicaIdx(idx), Denominator::Masked);
    }
    let svv = mc.column_wise_min_incremental(&svv, &cols);
    assert_eq!(
        svv,
        frontier(&r, &[5, 5, 0]),
        "an empty denominator moved the frontier"
    );
}

/// H1: every log-bound method takes the log as text, and the ungoverned
/// authenticator signs, names, proves and captures nothing for it.
#[test]
fn dt164a1_h1_the_authenticator_takes_the_log_as_text() {
    let mut interner = Interner::new();
    let (a, _) = interner.intern(&ReplicaId::from("a"));
    let mut version = Version::new(a, interner.resolver());
    version.set_by_idx(a, 1);
    let event = Event::new(
        EventId::new(a, 1, interner.resolver()),
        Lamport::from(&version),
        7u32,
        version,
    );
    let log: &str = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a";
    let auth = Unauthenticated;
    assert_eq!(auth.sign_for(log, &event), None);
    assert_eq!(auth.digest_for(log, &event), None);
    assert_eq!(auth.attest_for(log, &event), Attestation::default());
    assert_eq!(
        auth.attest_batch_for(log, &[event.clone(), event.clone()]),
        vec![Attestation::default(); 2]
    );
    assert_eq!(auth.capture_preimage_for(log, &event), None);
}
