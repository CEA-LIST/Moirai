//! GV.03 oracle, the no-mask half (vault spec/items/GV.03.md): with no mask ever set, an admitted
//! silent member pins the stable frontier, as at model-store 2a4632f. This file calls no setter, so
//! it passes on 2a4632f; it is the inert reference the mask must not move.
//!
//! Ground truth, by hand from the schedule (each round: every live node sends one op, then takes
//! the others'). On a, a peer's row is the version of the last op it sent, so after round r of a
//! and b exchanging, b's row on a is {a: r, b: r + 1} and a's own row is {a: r + 1, b: r + 1}.

mod gv03_support;
use gv03_support::*;

/// c sends and takes in round 0 only, then is silent: its row on a and b is {c: 1}, so the
/// frontier is {a: 0, b: 0, c: 1} on both after eight rounds between a and b.
#[test]
fn gv03_without_a_mask_a_silent_member_pins_the_frontier() {
    let mut n = three();
    round(&mut n, &[A, B, C], "round 0");
    for r in 1..=8 {
        round(&mut n, &[A, B], &format!("round {r}"));
    }
    let pinned = frontier(&[("a", 0), ("b", 0), ("c", 1)]);
    assert_eq!(n[A].frontier(), pinned, "a after eight rounds, no mask");
    assert_eq!(n[B].frontier(), pinned, "b after eight rounds, no mask");
}

/// c is a member that never sends or takes anything: its row is zero, so nothing is stable.
#[test]
fn gv03_without_a_mask_a_member_never_heard_pins_the_frontier() {
    let mut n = three();
    for r in 0..=8 {
        round(&mut n, &[A, B], &format!("round {r}"));
    }
    let none = frontier(&[("a", 0), ("b", 0), ("c", 0)]);
    assert_eq!(
        n[A].frontier(),
        none,
        "a after nine rounds, c never heard, no mask"
    );
    assert_eq!(
        n[B].frontier(),
        none,
        "b after nine rounds, c never heard, no mask"
    );
}

/// The same a and b schedule with only two members: the frontier the survivors' rows give,
/// {a: 8, b: 9} on a after round 8, mirrored on b. gv03_mask.rs expects these a and b columns.
#[test]
fn gv03_two_members_reference_frontier() {
    let ab = ["a", "b"];
    let mut n: Vec<Node> = ab.iter().map(|id| Node::new(id, &ab)).collect();
    for r in 0..=8 {
        round(&mut n, &[A, B], &format!("round {r}"));
    }
    assert_eq!(
        n[A].frontier(),
        frontier(&[("a", 8), ("b", 9)]),
        "a, two members"
    );
    assert_eq!(
        n[B].frontier(),
        frontier(&[("a", 9), ("b", 8)]),
        "b, two members"
    );
}
