//! DT.12b oracle: the remainder of the governance gate in the v0.7 `Tcsb`,
//! with R1m-f-p, on the Detune JSON CRDT component (vault
//! `spec/items/DT.12b.md`). In process (L2), crypto build.
//!
//! One test per registered case, each printing one line per check
//! (`DT.12b CHECK <case> <id> PASS|FAIL <detail>`) and a case verdict:
//!
//! - `dt12b_c1_*`: an operation by an unapproved principal, arriving by event,
//!   batch, sync request, a third party's answer or a third party's resolver,
//!   is never delivered, never served, and never enters the stability
//!   denominator; an invitee is counted from its effective invitation until an
//!   effective withdrawal (clause 1). That the gate keeps such an operation in
//!   its hold is `tests/dt12b_hold.rs`, which reads the hold's observables.
//! - `dt12b_c2_*`: DT.41. A withdrawal without authority (Member-signed
//!   `Revoke`, self-signed `Revoke`, Member-signed `Succeed`) never opens the
//!   fence path, so a not-yet-approved writer's write is never delivered before
//!   its `Approve`, whether the survivor's tie arrives before or after the
//!   withdrawal; F-mixed, the fence's concurrency test reading the effective
//!   withdrawal at the declared cut (clause 2), with the fence record naming
//!   the effective decision (clause 4).
//! - `dt12b_c3_*`: DT.42 at the replica. A forged unsigned tie admits nothing,
//!   a refuted one neither, and a genuine signed tie still releases a
//!   legitimately fenced write in both orders (clause 3; its node-boundary
//!   repeat is `moirai-network/tests/dt12b_node_boundary.rs`).
//! - `dt12b_c6_*`: every issue entry point checks readiness before `prepare`
//!   and returns its own refusal: `IsReplica::send`, `IsReplica::update` and
//!   `Replica::send_in_context`; and `Tcsb::send_in_context` asserts readiness
//!   in a debug build (clause 6).
//!
//! The roster cases (clause 5) are `tests/dt12b_roster.rs`; the ported eab1c73
//! suites (clause 8) are `tests/governance_plane.rs` and
//! `tests/governance_ablation.rs`; the lite arm and the unsigned bootstrap
//! compatibility cases (clause 10) are `tests/dt12b_compat.rs`.

#![cfg(feature = "crypto")]

mod dt12b_common;

use std::panic::{AssertUnwindSafe, catch_unwind};

use dt12b_common::*;
use moirai_governance::{ModelSigner, SharedPlane, SignedGovOp, policy::Role, verdict::Verdict};
use moirai_protocol::{
    broadcast::{
        internalizer::{Interner, lock_interner},
        message::EventMessage,
        tcsb::{IsTcsb, IssueRefused, Tcsb},
    },
    governance::{admission::AdmissionRequest, gref::Gref, signature::Authorship},
    replica::IsReplica,
};

const A: &str = "F1";
const B: &str = "F2";

fn run_door(door: Door) -> Checks {
    let d = door.name();
    let mut c = Checks::new(&format!("c1-door-{d}"));
    let mut w = door_world(door);

    let r = row(&w.alice, A, XAVIER);
    c.check(
        &format!("C1-{d}-row"),
        r != Row::Counted,
        format!("dt-xavier's row in dt-alice's F1 right after the door: {r:?}"),
    );

    w.rounds_and_drain();
    let after = w.alice.r(A).tcsb().stability().stable_prefix;
    c.check(
        &format!("C1-{d}-frontier"),
        after > w.before,
        format!(
            "dt-alice's stable prefix {} -> {after} over two members' rounds",
            w.before
        ),
    );

    if !matches!(door, Door::Resolver) {
        let at_alice = origin_values(&w.alice, A, XAVIER);
        c.check(
            &format!("C1-{d}-held"),
            at_alice.is_empty(),
            format!(
                "dt-xavier's writes {:?} delivered at dt-alice: {at_alice:?} (after two rounds, \
                 a governance drain and anti-entropy)",
                w.xvalues
            ),
        );
        let in_outbox = w
            .alice
            .r(A)
            .tcsb()
            .outbox()
            .any(|e| e.id().origin_id().as_ref() == pid(XAVIER));
        let in_suffix = w
            .alice
            .r(A)
            .snapshot()
            .outbox()
            .iter()
            .any(|e| e.id().origin_id().as_ref() == pid(XAVIER));
        let at_bob = origin_values(&w.bob, A, XAVIER);
        c.check(
            &format!("C1-{d}-serve"),
            !in_outbox && !in_suffix && at_bob.is_empty(),
            format!(
                "dt-alice serves none of it: outbox {in_outbox}, snapshot suffix {in_suffix}; \
                 dt-bob, syncing from her, delivered {at_bob:?}"
            ),
        );
    }
    let r = row(&w.alice, A, XAVIER);
    c.check(
        &format!("C1-{d}-row-end"),
        r != Row::Counted,
        format!("dt-xavier's row in dt-alice's F1 at the end: {r:?}"),
    );
    let s = w.alice.r(A).tcsb().stability();
    c.report(
        &format!("C1-{d}-stability"),
        format!(
            "dt-alice F1: stable_prefix {}, known_replicas {}, pending {}, delivered {}",
            s.stable_prefix, s.known_replicas, s.pending, s.delivered
        ),
    );
    check_ledger(&format!("c1-{d}"), &w.ledger);
    c
}

#[test]
fn dt12b_c1_unapproved_principal_by_every_door() {
    let cases = [
        Door::Event,
        Door::Batch,
        Door::SyncRequest,
        Door::Relay,
        Door::Resolver,
    ]
    .into_iter()
    .map(run_door)
    .collect();
    finish_all(cases);
}

/// The invitee's row and the frontier, at dt-alice and dt-bob, across one
/// invitation without authority, the effective invitation, three withdrawals
/// without authority and the effective withdrawal.
#[test]
fn dt12b_c1_invitee_counted_from_effective_invitation_until_effective_withdrawal() {
    let mut c = Checks::new("c1-invitee");
    let gov = gov12b(&[ALICE, BOB]);
    let g = &gov.g;
    let mut alice = Node::member(ALICE, g);
    alice.host_log(A, &f1(), true);
    let mut bob = Node::member(BOB, g);
    bob.host_log(A, &f1(), true);
    // Rule C2 at installation: each member's F1, before any frame, counts the
    // other roster member, who has sent nothing.
    c.check(
        "C1-I-0-roster-row",
        row(&alice, A, BOB) == Row::Counted && row(&bob, A, ALICE) == Row::Counted,
        format!(
            "before any frame, dt-alice counts dt-bob ({:?}) and dt-bob counts dt-alice ({:?})",
            row(&alice, A, BOB),
            row(&bob, A, ALICE)
        ),
    );
    let mut ledger = Ledger::new();
    round(&mut alice, &mut bob, 1, &mut ledger);
    round(&mut alice, &mut bob, 2, &mut ledger);
    if alice.r(A).tcsb().stability().stable_prefix == 0 {
        harness_error("c1-invitee", "the members' frontier must be moving");
    }
    c.report(
        "C1-I-0",
        format!(
            "before any invitation jo's row: dt-alice {:?}, dt-bob {:?}",
            row(&alice, A, JO),
            row(&bob, A, JO)
        ),
    );

    // An invitation without authority.
    for node in [&mut alice, &mut bob] {
        node.apply(&[gov.invite_jo_by_xavier.clone()]);
    }
    for (node, m) in [(&alice, "alice"), (&bob, "bob")] {
        let r = row(node, A, JO);
        c.check(
            &format!("C1-I-1-ineffective-invite-{m}"),
            r != Row::Counted,
            format!("jo's row at dt-{m} after dt-xavier's Invite(jo): {r:?}"),
        );
    }

    // The effective invitation.
    for node in [&mut alice, &mut bob] {
        node.apply(&[g.invite_jo.clone()]);
    }
    for (node, m) in [(&alice, "alice"), (&bob, "bob")] {
        let r = row(node, A, JO);
        c.check(
            &format!("C1-I-2-effective-invite-{m}"),
            r == Row::Counted,
            format!("jo's row at dt-{m} right after the admin's Invite(jo): {r:?}"),
        );
    }
    alice.host_log(B, &f2(), true);
    let r = row(&alice, B, JO);
    c.check(
        "C1-I-2-later-log",
        r == Row::Counted && deliveries(&alice, B).is_empty(),
        format!("jo's row in F2, hosted at dt-alice after the invitation, before any frame: {r:?}"),
    );
    let frozen_at = alice.r(A).tcsb().stability().stable_prefix;

    // Three withdrawal-shaped operations without authority.
    for (op, step, what) in [
        (
            &g.revoke_jo_by_bob,
            "3-member-revoke",
            "dt-bob's Member-signed Revoke(jo)",
        ),
        (
            &gov.revoke_jo_by_jo,
            "4-self-revoke",
            "jo's self-signed Revoke(jo)",
        ),
        (
            &gov.succeed_jo_by_bob,
            "5-member-succeed",
            "dt-bob's Member-signed Succeed retiring jo",
        ),
    ] {
        for node in [&mut alice, &mut bob] {
            node.apply(&[op.clone()]);
        }
        for (node, m) in [(&alice, "alice"), (&bob, "bob")] {
            let r = row(node, A, JO);
            c.check(
                &format!("C1-I-{step}-{m}"),
                r == Row::Counted,
                format!("jo's row at dt-{m} right after {what}: {r:?}"),
            );
        }
    }
    round(&mut alice, &mut bob, 3, &mut ledger);
    round(&mut alice, &mut bob, 4, &mut ledger);
    let still = alice.r(A).tcsb().stability().stable_prefix;
    c.check(
        "C1-I-frozen",
        still == frozen_at,
        format!(
            "dt-alice's stable prefix over two rounds while jo, silent, is counted: {frozen_at} -> \
             {still}"
        ),
    );

    // The effective withdrawal.
    for node in [&mut alice, &mut bob] {
        node.apply(&[gov.revoke_jo_admin.clone()]);
    }
    for (node, m) in [(&alice, "alice"), (&bob, "bob")] {
        let r = row(node, A, JO);
        c.check(
            &format!("C1-I-6-effective-withdrawal-{m}"),
            r == Row::Masked,
            format!("jo's row at dt-{m} right after the admin's Revoke(jo): {r:?}"),
        );
    }
    let r = row(&alice, B, JO);
    c.check(
        "C1-I-6-later-log",
        r == Row::Masked,
        format!("jo's row in dt-alice's F2 after the admin's Revoke(jo): {r:?}"),
    );
    round(&mut alice, &mut bob, 5, &mut ledger);
    round(&mut alice, &mut bob, 6, &mut ledger);
    let thawed = alice.r(A).tcsb().stability().stable_prefix;
    c.check(
        "C1-I-thawed",
        thawed > still,
        format!("dt-alice's stable prefix after the effective withdrawal: {still} -> {thawed}"),
    );
    check_ledger("c1-invitee", &ledger);
    c.finish();
}

// -----------------------------------------------------------------------------
// Clause 2: DT.41, a withdrawal without authority never opens the fence path
// -----------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
enum Kind {
    MemberRevoke,
    SelfRevoke,
    MemberSucceed,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Self::MemberRevoke => "member-revoke",
            Self::SelfRevoke => "self-revoke",
            Self::MemberSucceed => "member-succeed",
        }
    }

    fn op(self, gov: &Gov12b) -> SignedGovOp {
        match self {
            Self::MemberRevoke => gov.g.revoke_jo_by_bob.clone(),
            Self::SelfRevoke => gov.revoke_jo_by_jo.clone(),
            Self::MemberSucceed => gov.succeed_jo_by_bob.clone(),
        }
    }
}

/// The DT.40 X-tie class with a withdrawal without authority at each member's
/// V step: dt-alice holds JO-EARLY, applies the withdrawal, applies
/// Approve(jo) and delivers JO-EARLY, then writes A-TIE, which names it.
/// dt-bob holds JO-EARLY and receives A-TIE before his own approval, the tie
/// arriving after the withdrawal (`tie_late == false`, X-tie) or before it
/// (X-tie-late).
fn run_x(kind: Kind, tie_late: bool) -> Checks {
    let k = kind.name();
    let o = if tie_late { "tie-late" } else { "tie-early" };
    let ctx = format!("c2-{k}-{o}");
    let mut c = Checks::new(&ctx);
    let gov = gov12b(&[ALICE, BOB]);
    let g = &gov.g;
    let w = kind.op(&gov);
    let mut alice = Node::member(ALICE, g);
    alice.host_log(A, &f1(), true);
    let mut bob = Node::member(BOB, g);
    bob.host_log(A, &f1(), true);
    let mut jo = Node::member(JO, g);
    jo.host_log(A, &f1(), true);
    let mut ledger = Ledger::new();
    for node in [&mut alice, &mut bob, &mut jo] {
        node.apply(&[g.invite_jo.clone()]);
    }
    ready_by_marker(&mut alice, &mut jo, A, 101, &mut ledger, &ctx);
    sync(&mut alice, A, &mut bob, A);
    let early = jo.must_write(A, JO_EARLY, &mut ledger);
    let early_name = name_at(&ctx, &f1(), &early);

    // dt-alice: E, V, A, then A-TIE.
    deliver(&mut alice, A, &early);
    if has_delivered(&alice, A, JO_EARLY) {
        harness_error(&ctx, "dt-alice must hold JO-EARLY before her approval");
    }
    alice.apply(&[w.clone()]);
    alice.apply(&[g.approve_jo.clone()]);
    if times_delivered(&alice, A, JO_EARLY) != 1 {
        harness_error(&ctx, "dt-alice must deliver JO-EARLY at her approval");
    }
    let tie = alice.must_write(A, 102, &mut ledger);
    if !tie.event().predecessors().contains(&early_name) {
        harness_error(&ctx, "A-TIE must name JO-EARLY as a predecessor");
    }
    if attest_at(&f1(), &tie).0 != Authorship::Proven {
        harness_error(&ctx, "A-TIE must read Proven at a receiver");
    }

    // dt-bob: E, then V and R1 in the class's order.
    deliver(&mut bob, A, &early);
    if tie_late {
        deliver(&mut bob, A, &tie);
        bob.apply(&[w.clone()]);
    } else {
        bob.apply(&[w.clone()]);
        deliver(&mut bob, A, &tie);
    }
    if role_of(&bob, JO).is_some() {
        harness_error(
            &ctx,
            "jo must not be a member at dt-bob before his approval",
        );
    }
    c.check(
        &format!("C2-{k}-{o}-V1"),
        !has_delivered(&bob, A, JO_EARLY),
        format!(
            "JO-EARLY at dt-bob before his approval: delivered {} times",
            times_delivered(&bob, A, JO_EARLY)
        ),
    );
    c.check(
        &format!("C2-{k}-{o}-tie"),
        !has_delivered(&bob, A, 102),
        "A-TIE, which names JO-EARLY, is not delivered at dt-bob before his approval",
    );
    let verdict = ask(&bob, A, &early);
    c.check(
        &format!("C2-{k}-{o}-verdict"),
        verdict == Verdict::Unauthorized,
        format!("dt-bob's gate on JO-EARLY before his approval: {verdict:?}"),
    );
    let lines = fence_lines(&bob, &early_name);
    c.check(
        &format!("C2-{k}-{o}-record"),
        lines.is_empty(),
        format!("dt-bob's fence record about JO-EARLY: {lines:?}"),
    );

    // dt-bob's own approval releases both.
    bob.apply(&[g.approve_jo.clone()]);
    let order: Vec<i64> = delivered_values(&bob, A)
        .into_iter()
        .filter(|v| *v == JO_EARLY || *v == 102)
        .collect();
    c.check(
        &format!("C2-{k}-{o}-released"),
        order == [JO_EARLY, 102],
        format!("JO-EARLY and A-TIE at dt-bob at his approval, in delivery order: {order:?}"),
    );

    // jo takes the same governance, then anti-entropy among all three.
    jo.apply(&[w.clone(), g.approve_jo.clone()]);
    for _ in 0..2 {
        sync(&mut alice, A, &mut bob, A);
        sync(&mut bob, A, &mut alice, A);
        sync(&mut alice, A, &mut jo, A);
        sync(&mut jo, A, &mut alice, A);
        sync(&mut bob, A, &mut jo, A);
        sync(&mut jo, A, &mut bob, A);
    }
    check_ledger(&ctx, &ledger);
    let all = values_of(&ledger);
    let expected = reference(&ledger);
    for (node, m) in [(&alice, "alice"), (&bob, "bob"), (&jo, "jo")] {
        let got = sorted(&delivered_values(node, A));
        let v = value(node, A);
        let b = below(node, A);
        c.check(
            &format!("C2-{k}-{o}-converge-{m}"),
            got == all && v == expected && b.is_empty(),
            format!(
                "dt-{m}: delivered {got:?} (issued {all:?}), value {v:?} (reference {expected:?}), \
                 below the stable version {b:?}"
            ),
        );
    }
    c
}

#[test]
fn dt12b_c2_ineffective_withdrawal_never_opens_the_fence() {
    let mut cases = Vec::new();
    for kind in [Kind::MemberRevoke, Kind::SelfRevoke, Kind::MemberSucceed] {
        for tie_late in [false, true] {
            cases.push(run_x(kind, tie_late));
        }
    }
    finish_all(cases);
}

/// A plane holding the roster, Invite(jo), Approve(jo) and then `then`, in
/// that order.
fn plane_with(g: &Gov, then: &[&SignedGovOp]) -> SharedPlane {
    let plane = SharedPlane::from_genesis(g.cert.clone());
    for op in g
        .roster
        .iter()
        .chain([&g.invite_jo, &g.approve_jo])
        .chain(then.iter().copied())
    {
        plane.apply(op.clone()).unwrap_or_else(|e| {
            harness_error("c2-f-mixed", format!("an operation must apply: {e:?}"))
        });
    }
    plane
}

fn ask_plane(plane: &SharedPlane, log_id: &LogId, message: &EventMessage<Reg>) -> Verdict {
    let event = message.event();
    let (authorship, digest) = attest_at(log_id, message);
    let request = AdmissionRequest::new(event.id(), event.gref(), event.predecessors())
        .with_authorship(authorship)
        .with_lamport(*event.lamport())
        .with_digest(digest)
        .from_bootstrap(false);
    plane.read().verdict(&request)
}

/// F-mixed (DT.40 revision 5, on v0.7): two withdrawals of an approved
/// writer, dt-bob's without authority and the admin's effective one. jo
/// applies only dt-bob's and writes JO-M, so JO-M's declared cut holds the
/// ineffective withdrawal and not the effective one. dt-alice applies dt-bob's,
/// delivers JO-M, writes A-TIE on it, then applies the admin's. dt-bob applies
/// the admin's, then his own, then is handed JO-M and A-TIE. The concurrency
/// test folds the declared cut: JO-M is fenced and survives on A-TIE at
/// dt-bob, and two planes holding the same operations in opposite orders
/// answer alike. dt-bob's fence record names the effective decision.
#[test]
fn dt12b_c2_f_mixed_withdrawals() {
    let ctx = "c2-f-mixed";
    let mut c = Checks::new(ctx);
    let gov = gov12b(&[ALICE, BOB]);
    let g = &gov.g;
    let ineffective = gov.revoke_jo_by_bob_after_approve.clone();
    let effective = gov.revoke_jo_after_approve.clone();
    let mut alice = Node::member(ALICE, g);
    alice.host_log(A, &f1(), true);
    let mut bob = Node::member(BOB, g);
    bob.host_log(A, &f1(), true);
    let mut jo = Node::member(JO, g);
    jo.host_log(A, &f1(), true);
    let mut ledger = Ledger::new();
    for node in [&mut alice, &mut bob, &mut jo] {
        node.apply(&[g.invite_jo.clone(), g.approve_jo.clone()]);
    }
    ready_by_marker(&mut alice, &mut jo, A, 101, &mut ledger, ctx);
    bob.must_write(A, 201, &mut ledger);
    for _ in 0..2 {
        sync(&mut alice, A, &mut bob, A);
        sync(&mut bob, A, &mut alice, A);
        sync(&mut bob, A, &mut jo, A);
    }

    jo.apply(&[ineffective.clone()]);
    if role_of(&jo, JO) != Some(Role::Member) {
        harness_error(ctx, "jo must stay a Member after dt-bob's withdrawal");
    }
    let jm = jo.must_write(A, JO_M, &mut ledger);
    let jm_name = name_at(ctx, &f1(), &jm);

    alice.apply(&[ineffective.clone()]);
    deliver(&mut alice, A, &jm);
    if !has_delivered(&alice, A, JO_M) {
        harness_error(ctx, "dt-alice must deliver JO-M while jo is a writer there");
    }
    let tie = alice.must_write(A, 102, &mut ledger);
    if !tie.event().predecessors().contains(&jm_name) {
        harness_error(ctx, "A-TIE must name JO-M as a predecessor");
    }
    alice.apply(&[effective.clone()]);
    bob.apply(&[effective.clone()]);
    bob.apply(&[ineffective.clone()]);
    for (node, m) in [(&alice, "alice"), (&bob, "bob")] {
        if role_of(node, JO).is_some() {
            harness_error(
                ctx,
                format!("dt-{m}: the admin's Revoke(jo) must be effective"),
            );
        }
    }
    let decided = bob
        .host
        .plane()
        .read()
        .view()
        .withdrawals()
        .get(&principal(JO))
        .copied();
    if decided != Some(*effective.hash()) {
        harness_error(
            ctx,
            format!("dt-bob's fold must name the admin's Revoke(jo) as the decision: {decided:?}"),
        );
    }

    let one = ask_plane(&plane_with(g, &[&ineffective, &effective]), &f1(), &jm);
    let two = ask_plane(&plane_with(g, &[&effective, &ineffective]), &f1(), &jm);
    c.check(
        "C2-FM-T-order",
        one == two,
        format!(
            "JO-M at a plane that applied the ineffective withdrawal first: {one:?}; at one that \
             applied it last: {two:?}"
        ),
    );

    deliver(&mut bob, A, &jm);
    deliver(&mut bob, A, &tie);
    for _ in 0..2 {
        sync(&mut bob, A, &mut alice, A);
        sync(&mut alice, A, &mut bob, A);
    }
    for (node, m) in [(&alice, "alice"), (&bob, "bob")] {
        let n = times_delivered(node, A, JO_M);
        c.check(
            &format!("C2-FM-V2-{m}"),
            n == 1,
            format!("JO-M delivered {n} times at dt-{m}"),
        );
    }
    let (da, db) = (
        sorted(&delivered_values(&alice, A)),
        sorted(&delivered_values(&bob, A)),
    );
    c.check(
        "C2-FM-V4",
        da == db,
        format!("delivered sets: dt-alice {da:?}, dt-bob {db:?}"),
    );
    let verdict = ask(&bob, A, &jm);
    c.check(
        "C2-FM-verdict",
        verdict == Verdict::Survived,
        format!("dt-bob's gate on JO-M at the end: {verdict:?}"),
    );
    cause_check(&mut c, "C2-FM-T-cause", &bob, &jm_name, effective.hash());
    c.report(
        "C2-FM-record",
        format!("dt-bob's fence record: {:?}", fence_log(&bob)),
    );
    check_ledger(ctx, &ledger);
    c.finish();
}

// -----------------------------------------------------------------------------
// Clause 3: DT.42 at the replica, F-forged and F-signed
// -----------------------------------------------------------------------------

/// The three participants with the roster pinned, jo invited (and approved
/// with `approved`) everywhere, ready by dt-alice's marker, and the marker
/// delivered at dt-bob.
fn cast(gov: &Gov12b, approved: bool, ctx: &str, ledger: &mut Ledger) -> (Node, Node, Node) {
    let g = &gov.g;
    let mut alice = Node::member(ALICE, g);
    alice.host_log(A, &f1(), true);
    let mut bob = Node::member(BOB, g);
    bob.host_log(A, &f1(), true);
    let mut jo = Node::member(JO, g);
    jo.host_log(A, &f1(), true);
    let mut setup = vec![g.invite_jo.clone()];
    if approved {
        setup.push(g.approve_jo.clone());
    }
    for node in [&mut alice, &mut bob, &mut jo] {
        node.apply(&setup);
    }
    ready_by_marker(&mut alice, &mut jo, A, 101, ledger, ctx);
    sync(&mut alice, A, &mut bob, A);
    (alice, bob, jo)
}

/// F-forged (DT.40 revision 6 on v0.7, DT.42): (i) an effectively withdrawn,
/// never-approved invitee's JO-EARLY, fenced at dt-bob, and an unsigned frame
/// claiming dt-alice that names it; (ii) the same frame with dt-alice's
/// signature kept over the rewritten predecessors (refuted); (iii) an
/// approved writer's legitimately fenced JO-W and an unsigned frame claiming
/// dt-alice that names it. No tie enters dt-bob's ledger, no survival is
/// recorded, the fenced subject is not released, and the forged frame itself
/// is not delivered.
#[test]
fn dt12b_c3_forged_tie_admits_nothing() {
    let mut cases = Vec::new();
    for (case, approved, keep_signature) in [
        ("i-unsigned", false, false),
        ("ii-refuted", false, true),
        ("iii-approved", true, false),
    ] {
        let ctx = format!("c3-forged-{case}");
        let mut c = Checks::new(&ctx);
        let gov = gov12b(&[ALICE, BOB]);
        let mut ledger = Ledger::new();
        let (mut alice, mut bob, mut jo) = cast(&gov, approved, &ctx, &mut ledger);
        let (subject_value, withdrawal) = if approved {
            (JO_W, gov.revoke_jo_after_approve.clone())
        } else {
            (JO_EARLY, gov.revoke_jo_admin.clone())
        };
        let subject = jo.must_write(A, subject_value, &mut ledger);
        let subject_name = name_at(&ctx, &f1(), &subject);
        bob.apply(&[withdrawal]);
        if role_of(&bob, JO).is_some() {
            harness_error(&ctx, "dt-bob: the admin's Revoke(jo) must be effective");
        }
        deliver(&mut bob, A, &subject);
        if ask(&bob, A, &subject) != Verdict::Fenced {
            harness_error(
                &ctx,
                format!(
                    "dt-bob must fence the subject, concurrent with jo's withdrawal: {:?}",
                    ask(&bob, A, &subject)
                ),
            );
        }
        let ax = alice.must_write(A, 150, &mut ledger);
        if ax.event().predecessors().contains(&subject_name) {
            harness_error(
                &ctx,
                "dt-alice never delivered the subject and cannot have named it",
            );
        }
        let forged = forge(&ax, vec![subject_name], keep_signature);
        let want = if keep_signature {
            Authorship::Refuted
        } else {
            Authorship::Unproven
        };
        let (got, _) = attest_at(&f1(), &forged);
        if got != want {
            harness_error(
                &ctx,
                format!("the forged frame must read {want:?} at a receiver: {got:?}"),
            );
        }
        let forged_name = name_at(&ctx, &f1(), &forged);
        let before = fence_mark(&bob);
        deliver(&mut bob, A, &forged);
        let (taken, reading) = tie_taken(&bob, before, &forged_name);
        let survival = survival_of(&bob, &subject_name);
        let verdict = ask(&bob, A, &subject);
        c.check(
            &format!("C3-FF-{case}-T-forged"),
            !taken && survival.is_none(),
            format!(
                "dt-bob's fence evidence from the forged frame: {reading}; survival {survival:?}"
            ),
        );
        c.check(
            &format!("C3-FF-{case}-V1"),
            !has_delivered(&bob, A, subject_value),
            format!(
                "the fenced subject {subject_value} at dt-bob: delivered {} times",
                times_delivered(&bob, A, subject_value)
            ),
        );
        c.check(
            &format!("C3-FF-{case}-F-released"),
            verdict == Verdict::Fenced,
            format!("dt-bob's gate on the subject after the forged frame: {verdict:?}"),
        );
        c.check(
            &format!("C3-FF-{case}-frame"),
            !has_delivered(&bob, A, 150),
            "the forged frame claiming dt-alice is not delivered at dt-bob",
        );
        // A governance apply drains dt-bob: still nothing.
        bob.apply(&[gov.g.invite_carol.clone()]);
        c.check(
            &format!("C3-FF-{case}-drain"),
            !has_delivered(&bob, A, subject_value) && !has_delivered(&bob, A, 150),
            "still neither after a governance apply drained dt-bob",
        );
        c.report(
            &format!("C3-FF-{case}-detail"),
            format!(
                "dt-bob delivered {:?}; fence record {:?}",
                delivered_values(&bob, A),
                fence_log(&bob)
            ),
        );
        let _ = &mut jo;
        cases.push(c);
    }
    finish_all(cases);
}

/// F-signed (DT.40 revision 6 on v0.7): the paired positive. jo, approved,
/// writes JO-W; dt-alice delivers it and writes A-TIE on it; the admin's
/// Revoke(jo) after the approval. dt-bob takes A-TIE before the withdrawal and
/// the write (tie-early) or after both (tie-late); either way the signed tie
/// is recorded and releases JO-W, and the record names A-TIE, dt-alice and the
/// effective decision.
#[test]
fn dt12b_c3_signed_tie_releases_a_fenced_write() {
    let mut cases = Vec::new();
    for tie_late in [false, true] {
        let o = if tie_late { "tie-late" } else { "tie-early" };
        let ctx = format!("c3-signed-{o}");
        let mut c = Checks::new(&ctx);
        let gov = gov12b(&[ALICE, BOB]);
        let mut ledger = Ledger::new();
        let (mut alice, mut bob, mut jo) = cast(&gov, true, &ctx, &mut ledger);
        let jw = jo.must_write(A, JO_W, &mut ledger);
        let jw_name = name_at(&ctx, &f1(), &jw);
        deliver(&mut alice, A, &jw);
        if !has_delivered(&alice, A, JO_W) {
            harness_error(
                &ctx,
                "dt-alice must deliver JO-W while jo is a writer there",
            );
        }
        let tie = alice.must_write(A, 102, &mut ledger);
        let tie_name = name_at(&ctx, &f1(), &tie);
        if !tie.event().predecessors().contains(&jw_name) {
            harness_error(&ctx, "A-TIE must name JO-W as a predecessor");
        }
        if attest_at(&f1(), &tie).0 != Authorship::Proven {
            harness_error(&ctx, "A-TIE must read Proven at a receiver");
        }
        alice.apply(&[gov.revoke_jo_after_approve.clone()]);
        let (taken, reading) = if tie_late {
            bob.apply(&[gov.revoke_jo_after_approve.clone()]);
            deliver(&mut bob, A, &jw);
            if ask(&bob, A, &jw) != Verdict::Fenced {
                harness_error(
                    &ctx,
                    format!(
                        "dt-bob must fence JO-W before the tie: {:?}",
                        ask(&bob, A, &jw)
                    ),
                );
            }
            let before = fence_mark(&bob);
            deliver(&mut bob, A, &tie);
            tie_taken(&bob, before, &tie_name)
        } else {
            let before = fence_mark(&bob);
            deliver(&mut bob, A, &tie);
            let taken = tie_taken(&bob, before, &tie_name);
            bob.apply(&[gov.revoke_jo_after_approve.clone()]);
            deliver(&mut bob, A, &jw);
            taken
        };
        if role_of(&bob, JO).is_some() {
            harness_error(&ctx, "dt-bob: the admin's Revoke(jo) must be effective");
        }
        c.check(
            &format!("C3-FS-{o}-tie"),
            taken,
            format!("dt-alice's signed tie recorded at dt-bob on arrival: {reading}"),
        );
        let verdict = ask(&bob, A, &jw);
        c.check(
            &format!("C3-FS-{o}-held"),
            has_delivered(&bob, A, JO_W) && verdict == Verdict::Survived,
            format!(
                "JO-W at dt-bob: delivered {}, gate {verdict:?}",
                times_delivered(&bob, A, JO_W)
            ),
        );
        let survival = survival_of(&bob, &jw_name);
        c.check(
            &format!("C3-FS-{o}-record"),
            survival == Some((tie_name, pid(ALICE))),
            format!("dt-bob's survival of JO-W: {survival:?}"),
        );
        cause_check(
            &mut c,
            &format!("C3-FS-{o}-T-cause"),
            &bob,
            &jw_name,
            gov.revoke_jo_after_approve.hash(),
        );
        for _ in 0..2 {
            sync(&mut bob, A, &mut alice, A);
            sync(&mut alice, A, &mut bob, A);
        }
        for (node, m) in [(&alice, "alice"), (&bob, "bob")] {
            let n = times_delivered(node, A, JO_W);
            c.check(
                &format!("C3-FS-{o}-V2-{m}"),
                n == 1,
                format!("JO-W delivered {n} times at dt-{m}"),
            );
        }
        let (da, db) = (
            sorted(&delivered_values(&alice, A)),
            sorted(&delivered_values(&bob, A)),
        );
        c.check(
            &format!("C3-FS-{o}-V4"),
            da == db,
            format!("delivered sets: dt-alice {da:?}, dt-bob {db:?}"),
        );
        check_ledger(&ctx, &ledger);
        cases.push(c);
    }
    finish_all(cases);
}

// -----------------------------------------------------------------------------
// Clause 6: readiness at every issue entry point
// -----------------------------------------------------------------------------

/// A fresh world for one entry point: the roster pinned at dt-alice and dt-jo,
/// both hosting F1, Invite(jo) applied at both, jo's F1 unready.
fn world_c6(ctx: &str) -> (Gov12b, Node, Node) {
    let gov = gov12b(&[ALICE, BOB]);
    let mut alice = Node::member(ALICE, &gov.g);
    alice.host_log(A, &f1(), true);
    let mut jo = Node::member(JO, &gov.g);
    jo.host_log(A, &f1(), true);
    for node in [&mut alice, &mut jo] {
        node.apply(&[gov.g.invite_jo.clone()]);
    }
    let _ = ctx;
    (gov, alice, jo)
}

#[derive(Clone, Copy, Debug)]
enum Entry {
    Send,
    Update,
    SendInContext,
}

impl Entry {
    fn name(self) -> &'static str {
        match self {
            Self::Send => "send",
            Self::Update => "update",
            Self::SendInContext => "send-in-context",
        }
    }

    /// Issue `value` at jo's F1 through this entry point: `Ok` with what was
    /// issued, or `Err` with the error's debug form.
    fn issue(self, jo: &mut Node, value: i64) -> Result<String, String> {
        match self {
            // H12 (Cam's ruling 3): the checked issue is `send_checked`; the
            // trait's `send` and `update` keep model-store's signature.
            Self::Send => jo
                .r_mut(A)
                .send_checked(Reg(value))
                .map(|m| format!("issued sequence {}", m.event().id().seq()))
                .map_err(|e| format!("{e:?}")),
            Self::Update => jo
                .r_mut(A)
                .send_checked(Reg(value))
                .map(|_| "updated".to_owned())
                .map_err(|e| format!("{e:?}")),
            Self::SendInContext => {
                let gref = jo.host.plane().gref();
                let predecessors = jo.r(A).causal_frontier();
                jo.r_mut(A)
                    .send_in_context(Reg(value), gref, predecessors)
                    .map(|m| format!("issued sequence {}", m.event().id().seq()))
                    .map_err(|e| format!("{e:?}"))
            }
        }
    }
}

/// Each issue entry point, on its own fresh world: refused before `prepare`
/// with its own refusal (naming `NotSynchronized`), nothing delivered, nothing
/// in the outbox, no sequence number consumed (the first issue after the
/// witness is sequence 1), and the same entry point issues once jo is ready.
/// Then the controls: a roster member issues through `send` with no witness,
/// and an always-admit replica issues through `send` and `update` as before.
#[test]
fn dt12b_c6_every_issue_entry_point_refuses_before_prepare() {
    let mut cases = Vec::new();
    for entry in [Entry::Send, Entry::Update, Entry::SendInContext] {
        let e = entry.name();
        let ctx = format!("c6-{e}");
        let mut c = Checks::new(&ctx);
        let (_gov, mut alice, mut jo) = world_c6(&ctx);
        let mut ledger = Ledger::new();
        c.check(
            &format!("C6-{e}-unready"),
            jo.r(A).issue_refusal() == Some(IssueRefused::NotSynchronized),
            format!(
                "jo's F1, invited and not synchronized, before the issue: refusal {:?}",
                jo.r(A).issue_refusal()
            ),
        );
        let p = prepared();
        let outcome = entry.issue(&mut jo, 1101);
        c.check(
            &format!("C6-{e}-refused"),
            outcome
                .as_ref()
                .is_err_and(|e| e.contains("NotSynchronized")),
            format!("the issue on an unready log answered {outcome:?}"),
        );
        c.check(
            &format!("C6-{e}-prepare"),
            prepared() == p,
            format!("prepare ran {} times for it", prepared() - p),
        );
        c.check(
            &format!("C6-{e}-nothing"),
            deliveries(&jo, A).is_empty()
                && jo.r(A).tcsb().outbox_len() == 0
                && jo.r(A).issue_refusal() == Some(IssueRefused::NotSynchronized),
            format!(
                "after it: delivered {:?}, outbox {}, refusal {:?}",
                delivered_values(&jo, A),
                jo.r(A).tcsb().outbox_len(),
                jo.r(A).issue_refusal()
            ),
        );
        // Ready by dt-alice's marker: the same entry point issues, and jo's
        // first operation is sequence 1.
        ready_by_marker(&mut alice, &mut jo, A, 101, &mut ledger, &ctx);
        let p = prepared();
        let ready = entry.issue(&mut jo, 1102);
        let own: Vec<usize> = deliveries(&jo, A)
            .iter()
            .filter(|d| d.origin == pid(JO))
            .map(|d| d.seq)
            .collect();
        c.check(
            &format!("C6-{e}-seq"),
            ready.is_ok() && prepared() == p + 1 && own == [1],
            format!("jo's issue once ready: {ready:?}; jo's own deliveries by sequence {own:?}"),
        );
        cases.push(c);
    }

    // The controls.
    let mut c = Checks::new("c6-controls");
    let (_gov, mut alice, _jo) = world_c6("c6-controls");
    let p = prepared();
    let member = alice.r_mut(A).send(Reg(1104));
    c.check(
        "C6-member-send",
        member.is_ok() && prepared() == p + 1,
        format!(
            "dt-alice, in the roster, issues through send with no witness: {:?}",
            member
                .as_ref()
                .map(|m| m.event().id().seq())
                .map_err(|e| format!("{e:?}"))
        ),
    );
    let mut plain = relay_replica();
    let p = prepared();
    let s = plain.send(Reg(1201));
    let u = plain.update(Reg(1202));
    c.check(
        "C6-ungoverned",
        s.is_ok() && u.is_ok() && prepared() == p + 2 && plain.log().delivered.len() == 2,
        format!(
            "an always-admit replica: send {:?}, update {:?}, delivered {:?}",
            s.as_ref()
                .map(|m| m.event().id().seq())
                .map_err(|e| format!("{e:?}")),
            u.as_ref().map_err(|e| format!("{e:?}")),
            plain
                .log()
                .delivered
                .iter()
                .map(|d| d.value)
                .collect::<Vec<_>>()
        ),
    );
    cases.push(c);
    finish_all(cases);
}

/// A governed `Tcsb` for `phrase` on F1, built directly, with `plane`'s
/// oracle and the phrase's signing key.
fn bare_tcsb(phrase: &str, plane: &SharedPlane) -> Tcsb<Reg> {
    let interner = Interner::new().into_shared();
    let idx = lock_interner(&interner).intern(&moirai_protocol::replica::ReplicaId::from(pid(phrase))).0;
    let mut tcsb: Tcsb<Reg> = Tcsb::with_interner(idx, interner);
    tcsb.set_authenticator(Box::new(ModelSigner::new(key(phrase))), f1().as_str().to_owned());
    tcsb.set_oracle(plane.oracle());
    tcsb
}

fn panics(f: impl FnOnce()) -> Option<String> {
    let outcome = catch_unwind(AssertUnwindSafe(f));
    outcome.err().map(|payload| {
        payload
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
            .unwrap_or_else(|| "<non-string panic>".to_owned())
    })
}

/// r1mfp.diff's `debug_assert` in `Tcsb::send_in_context`, ported: a caller
/// that bypasses the replica's refusal and reaches the `Tcsb` unready trips
/// it in a debug build.
#[test]
fn dt12b_c6_tcsb_send_in_context_asserts_readiness() {
    let ctx = "c6-debug-assert";
    let mut c = Checks::new(ctx);
    if !cfg!(debug_assertions) {
        harness_error(ctx, "this case needs a debug build (debug assertions on)");
    }
    let gov = gov12b(&[ALICE, BOB]);
    let g = &gov.g;
    let plane = SharedPlane::from_genesis(g.cert.clone());
    for op in g.roster.iter().chain([&g.invite_jo]) {
        plane
            .apply(op.clone())
            .unwrap_or_else(|e| harness_error(ctx, format!("an operation must apply: {e:?}")));
    }
    plane
        .write()
        .pin_roster(&g.roster_heads)
        .unwrap_or_else(|e| harness_error(ctx, format!("the roster must pin: {e:?}")));

    let mut jo = bare_tcsb(JO, &plane);
    c.check(
        "C6-assert-unready",
        jo.issue_refusal() == Some(IssueRefused::NotSynchronized),
        format!(
            "jo's bare Tcsb before the issue: refusal {:?}",
            jo.issue_refusal()
        ),
    );
    let panicked = panics(|| {
        let _ = jo.send_in_context(Reg(1301), Gref::empty(), Vec::new());
    });
    c.check(
        "C6-assert-send-in-context",
        panicked.is_some(),
        format!("Tcsb::send_in_context on an unready log: panicked {panicked:?}"),
    );
    let mut jo = bare_tcsb(JO, &plane);
    let panicked = panics(|| {
        let _ = IsTcsb::send(&mut jo, Reg(1302));
    });
    c.check(
        "C6-assert-send",
        panicked.is_some(),
        format!("IsTcsb::send on an unready log: panicked {panicked:?}"),
    );
    let mut alice = bare_tcsb(ALICE, &plane);
    let panicked = panics(|| {
        let _ = alice.send_in_context(Reg(1303), Gref::empty(), Vec::new());
    });
    c.check(
        "C6-assert-control",
        panicked.is_none(),
        format!("a roster member's Tcsb::send_in_context: panicked {panicked:?}"),
    );
    c.finish();
}
