//! GV.03 oracle, the mask half (vault spec/items/GV.03.md): model-store's Tcsb gains one setter,
//! `Tcsb::set_masked(&mut self, member: &ReplicaId, masked: bool)`, that takes a member's matrix
//! clock row out of (true) or back into (false) the stability denominator. Its row is still kept
//! up to date; only the minimum that makes the stable frontier stops reading it.
//!
//! Ground truth by hand (see gv03_no_mask.rs for the row arithmetic, which that file checks on
//! 2a4632f): three members, round 0 among all three, then c is silent and a and b exchange one op
//! each per round. With c masked on a and b the frontier is the minimum of a's and b's rows: on a
//! after round r it is {a: r, b: r + 1, c: 1}, mirrored on b. Every stability recomputation also
//! checks that no column moved back (gv03_support::Node::settle).

mod gv03_support;
use gv03_support::*;
use moirai_protocol::{broadcast::tcsb::IsTcsb, replica::ReplicaId};

fn c() -> ReplicaId {
    ReplicaId::from("c")
}

fn mask_c(n: &mut [Node], masked: bool, at: &str) {
    for i in [A, B] {
        n[i].t.set_masked(&c(), masked);
        n[i].settle(at);
    }
}

/// Round 0 among the three, c masked on a and b, then eight rounds between a and b.
fn masked_eight_rounds() -> Vec<Node> {
    let mut n = three();
    round(&mut n, &[A, B, C], "round 0");
    mask_c(&mut n, true, "mask");
    for r in 1..=8 {
        round(&mut n, &[A, B], &format!("round {r}"));
        // Never past what both survivors delivered: a's op of round r is not yet acknowledged by b.
        for (i, mine, peer) in [(A, "a", "b"), (B, "b", "a")] {
            let f = n[i].frontier();
            assert!(
                f[mine] <= r && f[peer] <= r + 1 && f["c"] <= 1,
                "round {r}: on {mine}, the frontier {f:?} passes what a and b both delivered"
            );
        }
    }
    n
}

#[test]
fn gv03_a_masked_member_no_longer_pins_the_frontier() {
    let n = masked_eight_rounds();
    assert_eq!(
        n[A].frontier(),
        frontier(&[("a", 8), ("b", 9), ("c", 1)]),
        "a after eight rounds with c masked (no mask: {{a: 0, b: 0, c: 1}})"
    );
    assert_eq!(
        n[B].frontier(),
        frontier(&[("a", 9), ("b", 8), ("c", 1)]),
        "b after eight rounds with c masked"
    );
    assert_eq!(n[A].t.stability().stable_prefix, 18, "a's stable prefix");
    assert_eq!(n[B].t.stability().stable_prefix, 18, "b's stable prefix");
}

/// Unmasking c puts its row {c: 1} back in the minimum: the frontier holds where it was, never
/// moves back, and does not advance over ops c lacks (everything after round 0) through two more
/// rounds. Masking c again lets it advance from there.
#[test]
fn gv03_unmask_and_remask_never_move_the_frontier_back() {
    let mut n = masked_eight_rounds();
    let held_a = frontier(&[("a", 8), ("b", 9), ("c", 1)]);
    let held_b = frontier(&[("a", 9), ("b", 8), ("c", 1)]);
    mask_c(&mut n, false, "unmask");
    for r in [0, 9, 10] {
        if r > 0 {
            round(&mut n, &[A, B], &format!("round {r}, c unmasked"));
        }
        assert_eq!(
            n[A].frontier(),
            held_a,
            "a, c unmasked, after round {r} (0: right after unmask)"
        );
        assert_eq!(
            n[B].frontier(),
            held_b,
            "b, c unmasked, after round {r} (0: right after unmask)"
        );
    }
    mask_c(&mut n, true, "remask");
    assert_eq!(
        n[A].frontier(),
        frontier(&[("a", 10), ("b", 11), ("c", 1)]),
        "a right after remask"
    );
    assert_eq!(
        n[B].frontier(),
        frontier(&[("a", 11), ("b", 10), ("c", 1)]),
        "b right after remask"
    );
    round(&mut n, &[A, B], "round 11, c masked again");
    assert_eq!(
        n[A].frontier(),
        frontier(&[("a", 11), ("b", 12), ("c", 1)]),
        "a after round 11"
    );
    assert_eq!(
        n[B].frontier(),
        frontier(&[("a", 12), ("b", 11), ("c", 1)]),
        "b after round 11"
    );
}

/// The same schedule with and without the mask (GV.03 round 2 ruling): the mask changes stability,
/// not the delivery rule. a and b deliver exactly what they deliver without it, in the same order,
/// except c's op c2, sent on c's old view {a: 1, b: 1, c: 2} after the masked rounds: its version
/// does not include the masked frontier ({a: 8, b: 9, c: 1} on a), so today's is_stale refuses it
/// as stale, as it refuses any such event. Without the mask c2 is delivered. A masked member that
/// keeps writing on its old view needs a state transfer to rejoin; the refusal is silent here.
#[test]
fn gv03_the_mask_changes_stability_not_delivery() {
    let run = |masked: bool| {
        let mut n = three();
        round(&mut n, &[A, B, C], "round 0");
        if masked {
            mask_c(&mut n, true, "mask");
        }
        for r in 1..=8 {
            round(&mut n, &[A, B], &format!("round {r}"));
        }
        let c2 = n[C].t.send(1);
        n[A].take(&c2, "c2");
        n[B].take(&c2, "c2");
        round(&mut n, &[A, B], "round 9");
        n
    };
    let (with, without) = (run(true), run(false));
    let c2 = ("c".to_string(), 2);
    for (i, id) in [(A, "a"), (B, "b")] {
        assert!(
            without[i].delivered.contains(&c2),
            "{id} did not deliver c2 without the mask"
        );
        assert!(
            !with[i].delivered.contains(&c2),
            "{id} delivered c2 under the mask, though its version does not include the masked frontier"
        );
        let expected: Vec<_> = without[i]
            .delivered
            .iter()
            .filter(|e| **e != c2)
            .cloned()
            .collect();
        assert_eq!(
            with[i].delivered, expected,
            "{id}'s deliveries under the mask differ from those without it other than c2"
        );
    }
}

/// Named consequence, not a delivery change: ops stable under the masked denominator are pruned
/// from the outbox (prune_outbox, as today), so when c pulls from a after the eight masked rounds
/// a serves only what is above a's frontier, a9; with no mask it serves a2 to a9 and b2 to b9.
#[test]
fn gv03_a_masked_member_pulls_only_above_the_masked_frontier() {
    let pulled = |masked: bool| {
        let mut n = three();
        round(&mut n, &[A, B, C], "round 0");
        if masked {
            mask_c(&mut n, true, "mask");
        }
        for r in 1..=8 {
            round(&mut n, &[A, B], &format!("round {r}"));
        }
        let since = n[C].t.since();
        let batch = n[A].t.pull(since);
        let mut ids: Vec<(String, usize)> = batch
            .batch()
            .events()
            .iter()
            .map(|e| (e.id().origin_id().to_string(), e.id().seq()))
            .collect();
        ids.sort();
        ids
    };
    assert_eq!(
        pulled(true),
        vec![("a".to_string(), 9)],
        "c's pull from a, c masked"
    );
    let mut all: Vec<(String, usize)> = (2..=9)
        .flat_map(|s| [("a".to_string(), s), ("b".to_string(), s)])
        .collect();
    all.sort();
    assert_eq!(pulled(false), all, "c's pull from a, no mask");
}
