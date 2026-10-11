//! DT.12a oracle: the feasibility slice of the governance gate port, with
//! R1m-f-p, on the Detune JSON CRDT component (vault `spec/items/DT.12a.md`).
//!
//! One test per case of the claim, (i) to (vii), each printing one line per
//! check and a case verdict:
//!
//! - (i)   `dt12a_i_*`: dt-bob's signed operation reaches dt-alice through the
//!   shared member table's translation and is delivered with its signature
//!   verified; a tampered copy is not delivered.
//! - (ii)  `dt12a_ii_*`: an operation naming a governance head the receiver
//!   lacks is held, and delivered only after that head applies.
//! - (iii) `dt12a_iii_*`: an F1 operation re-addressed to F2 hosted beside it
//!   is never delivered to F2 (note 28 N1 only).
//! - (iv)  `dt12a_iv_*`: approved dt-jo joins F1 by an unauthenticated state
//!   transfer while dt-alice holds history in F2, and converges.
//! - (v)   `dt12a_v_*`: R1m-f-p's case as note 30 section 6 restates it, both
//!   approval orders, and a Member-signed Revoke(jo) that changes nothing.
//! - (vi)  `dt12a_vi_*`: a log hosted after an identity entered the shared
//!   member table counts every principal the plane names before its first
//!   frame.
//! - (vii) `dt12a_vii_*`: BS1, the governed bootstrap rule.
//!
//! Crypto build only: every case is about signed authorship.

#![cfg(feature = "crypto")]

mod dt12a_common;

use dt12a_common::*;
use moirai_protocol::{
    broadcast::{
        message::EventMessage,
        tcsb::{IsTcsbTest, IssueRefused, IssueWitness},
    },
    event::Event,
    governance::signature::{Authorship, EventSignature},
    replica::IsReplica,
};

const A: &str = "F1";
const B: &str = "F2";

// -----------------------------------------------------------------------------
// (i) a signed receive through the shared member table's translation
// -----------------------------------------------------------------------------

/// dt-alice hosts F1 and F2 on one member table and dt-carol writes in F2
/// before dt-bob writes in F1, so the table dt-bob's operation is translated
/// into is one a sibling log has already grown. Each node's own id is index 0
/// of its own table, so dt-bob's index differs between his table and
/// dt-alice's: the translation is never the identity.
struct WorldI {
    gov: Gov,
    alice: Node,
    bob: Node,
    carol: Node,
    ledger: Ledger,
}

fn world_i() -> WorldI {
    let gov = gov(&[ALICE, BOB, CAROL]);
    let mut alice = Node::member(ALICE, &gov);
    alice.host_log(A, &f1(), true);
    alice.host_log(B, &f2(), true);
    let mut bob = Node::member(BOB, &gov);
    bob.host_log(A, &f1(), true);
    let mut carol = Node::member(CAROL, &gov);
    carol.host_log(A, &f1(), true);
    carol.host_log(B, &f2(), true);
    WorldI {
        gov,
        alice,
        bob,
        carol,
        ledger: Vec::new(),
    }
}

fn same_delivery(c: &mut Checks, id: &str, at: Option<&Delivery>, writer: &Delivery) {
    let Some(at) = at else {
        c.check(id, false, "not delivered");
        return;
    };
    c.check(
        &format!("{id}-proven"),
        at.authorship == Authorship::Proven,
        format!("authorship at delivery {:?}", at.authorship),
    );
    c.check(
        &format!("{id}-signature"),
        at.signature.is_some() && at.signature == writer.signature,
        format!(
            "signature carried to delivery: {}; equal to the writer's: {}",
            at.signature.is_some(),
            at.signature == writer.signature
        ),
    );
    c.check(
        &format!("{id}-digest"),
        at.digest.is_some() && at.digest == writer.digest,
        format!(
            "digest {:?} against the writer's {:?}",
            at.digest, writer.digest
        ),
    );
    c.check(
        &format!("{id}-context"),
        at.gref == writer.gref && at.predecessors == writer.predecessors,
        format!(
            "gref {} of {} heads and predecessors {} of {} carried",
            at.gref == writer.gref,
            writer.gref.len(),
            at.predecessors == writer.predecessors,
            writer.predecessors.len()
        ),
    );
    c.check(
        &format!("{id}-version"),
        at.version == writer.version && at.origin == writer.origin && at.seq == writer.seq,
        format!(
            "{}:{} {} at delivery against {}:{} {} as written",
            short(&at.origin),
            at.seq,
            show(&at.version),
            short(&writer.origin),
            writer.seq,
            show(&writer.version)
        ),
    );
}

#[test]
fn dt12a_i_signed_receive_through_translation() {
    let mut w = world_i();
    let mut c = Checks::new("i");

    let c1 = w.carol.must_write(B, 301, &mut w.ledger);
    deliver(&mut w.alice, B, &c1);
    c.check(
        "I-0-carol-F2",
        times_delivered(&w.alice, B, 301) == 1,
        "dt-carol's signed F2 operation delivered once at dt-alice",
    );

    let w1 = w.bob.must_write(A, 201, &mut w.ledger);
    let bob_w1 = delivery_of(&w.bob, A, 201)
        .cloned()
        .unwrap_or_else(|| harness_error("i", "dt-bob's own write is not in his log"));
    c.check(
        "I-0-writer-signed",
        bob_w1.signature.is_some() && bob_w1.digest.is_some(),
        format!(
            "dt-bob's local delivery carries a signature ({}) and a digest ({})",
            bob_w1.signature.is_some(),
            bob_w1.digest.is_some()
        ),
    );
    deliver(&mut w.alice, A, &w1);
    let delivered = times_delivered(&w.alice, A, 201);
    c.check(
        "I-1-delivered",
        delivered == 1,
        format!("dt-bob's F1 operation delivered {delivered} times at dt-alice"),
    );
    if delivered == 1 {
        // The fixture's premise: the two tables disagree on dt-bob's index.
        let (at_alice, at_bob) = (w.alice.index_of(BOB), w.bob.index_of(BOB));
        if at_alice.is_none() || at_alice == at_bob {
            harness_error(
                "i",
                format!("translation is the identity (bob at {at_alice:?} and {at_bob:?})"),
            );
        }
        c.report(
            "I-translation",
            format!(
                "bob is index {at_bob:?} at dt-bob and {at_alice:?} at dt-alice, carol {:?} at dt-alice",
                w.alice.index_of(CAROL)
            ),
        );
    }
    let at_alice = delivery_of(&w.alice, A, 201).cloned();
    same_delivery(&mut c, "I-2", at_alice.as_ref(), &bob_w1);

    // A local F1 operation also carries its signature at delivery (note 28
    // section 5.9).
    let _l1 = w.alice.must_write(A, 101, &mut w.ledger);
    let local = delivery_of(&w.alice, A, 101).cloned();
    c.check(
        "I-3-local",
        local.as_ref().is_some_and(|d| {
            d.authorship == Authorship::Proven
                && d.digest.is_some()
                && d.signature
                    .is_some_and(|s| s.author() == principal(ALICE).as_bytes())
        }),
        format!(
            "dt-alice's local delivery: {:?}",
            local
                .as_ref()
                .map(|d| (d.authorship, d.signature.is_some(), d.digest.is_some()))
        ),
    );

    let w2 = w.bob.must_write(A, 202, &mut w.ledger);
    let bob_w2 = delivery_of(&w.bob, A, 202)
        .cloned()
        .unwrap_or_else(|| harness_error("i", "dt-bob's second write is not in his log"));
    deliver(&mut w.alice, A, &w2);
    let at_alice2 = delivery_of(&w.alice, A, 202).cloned();
    same_delivery(&mut c, "I-4", at_alice2.as_ref(), &bob_w2);

    // dt-carol pulls F1 from dt-alice: dt-bob's operations reach her through
    // dt-alice's outbox and member table, translated twice.
    sync(&mut w.alice, A, &mut w.carol, A);
    for (id, value, writer) in [("I-5a", 201, &bob_w1), ("I-5b", 202, &bob_w2)] {
        let at_carol = delivery_of(&w.carol, A, value).cloned();
        c.check(
            &format!("{id}-once"),
            times_delivered(&w.carol, A, value) == 1,
            format!(
                "{value} delivered {} times at dt-carol",
                times_delivered(&w.carol, A, value)
            ),
        );
        same_delivery(&mut c, id, at_carol.as_ref(), writer);
    }
    c.check(
        "I-6-values",
        value(&w.alice, A) == value(&w.carol, A),
        format!(
            "F1 at dt-alice {:?}, at dt-carol {:?}",
            value(&w.alice, A),
            value(&w.carol, A)
        ),
    );
    c.finish();
}

/// A frame whose signature bytes were changed in transit: refuted, so never
/// delivered, before or after a governance apply drains the node.
#[test]
fn dt12a_i_tampered_signature_is_not_delivered() {
    let mut w = world_i();
    let mut c = Checks::new("i-tampered");
    let w1 = w.bob.must_write(A, 201, &mut w.ledger);
    let event = w1.event().clone();
    let Some(signature) = event.signature().copied() else {
        c.check(
            "IT-0-signed",
            false,
            "dt-bob's operation carries no signature",
        );
        c.finish();
        return;
    };
    let mut bytes = *signature.bytes();
    bytes[0] ^= 0x01;
    let forged = EventMessage::new(
        event.with_signature(Some(EventSignature::from_parts(*signature.author(), bytes))),
        w1.resolver().clone(),
        w1.log_id().clone(),
    );
    deliver(&mut w.alice, A, &forged);
    c.check(
        "IT-1",
        !has_delivered(&w.alice, A, 201) && value(&w.alice, A).is_empty(),
        format!(
            "F1 at dt-alice after the tampered frame: {:?}",
            value(&w.alice, A)
        ),
    );
    w.alice.apply(&[w.gov.invite_jo.clone()]);
    c.check(
        "IT-2",
        !has_delivered(&w.alice, A, 201),
        "still not delivered after a governance apply drained dt-alice",
    );
    c.finish();
}

/// A frame whose operation was changed in transit under the writer's genuine
/// signature: refuted, so never delivered.
#[test]
fn dt12a_i_altered_operation_is_not_delivered() {
    let mut w = world_i();
    let mut c = Checks::new("i-altered");
    let w1 = w.bob.must_write(A, 201, &mut w.ledger);
    let event = w1.event().clone();
    c.check(
        "IA-0-signed",
        event.signature().is_some(),
        "dt-bob's operation carries a signature",
    );
    let altered = Event::governed(
        event.id().clone(),
        *event.lamport(),
        Reg(299),
        event.version().clone(),
        event.gref().clone(),
        event.predecessors().to_vec(),
    )
    .with_signature(event.signature().copied());
    let forged = EventMessage::new(altered, w1.resolver().clone(), w1.log_id().clone());
    deliver(&mut w.alice, A, &forged);
    c.check(
        "IA-1",
        !has_delivered(&w.alice, A, 299) && !has_delivered(&w.alice, A, 201),
        format!(
            "F1 at dt-alice after the altered frame: {:?}",
            value(&w.alice, A)
        ),
    );
    w.alice.apply(&[w.gov.invite_jo.clone()]);
    c.check(
        "IA-2",
        !has_delivered(&w.alice, A, 299),
        "still not delivered after a governance apply drained dt-alice",
    );
    c.finish();
}

// -----------------------------------------------------------------------------
// (ii) an unknown governance head: held, then drained
// -----------------------------------------------------------------------------

#[test]
fn dt12a_ii_unknown_gref_held_then_drained() {
    let gov = gov(&[ALICE, BOB]);
    let mut alice = Node::member(ALICE, &gov);
    alice.host_log(A, &f1(), true);
    let mut bob = Node::member(BOB, &gov);
    bob.host_log(A, &f1(), true);
    let mut ledger = Vec::new();
    let mut c = Checks::new("ii");

    alice.must_write(A, 101, &mut ledger);
    bob.must_write(A, 201, &mut ledger);
    sync(&mut alice, A, &mut bob, A);
    sync(&mut bob, A, &mut alice, A);
    c.check(
        "II-0",
        has_delivered(&alice, A, 201) && has_delivered(&bob, A, 101),
        "the members exchange their first writes",
    );

    // dt-bob applies Invite(jo), which dt-alice does not have, then writes
    // twice under a cut that names it.
    bob.apply(&[gov.invite_jo.clone()]);
    if alice.holds_gov(&gov.invite_jo) {
        harness_error("ii", "dt-alice must not hold the head yet");
    }
    let w1 = bob.must_write(A, 202, &mut ledger);
    let w2 = bob.must_write(A, 203, &mut ledger);
    c.check(
        "II-0-gref",
        w1.event().gref().contains(gov.invite_jo.hash()),
        "dt-bob's write declares the head dt-alice lacks",
    );
    let before = value(&alice, A);

    deliver(&mut alice, A, &w1);
    c.check(
        "II-1",
        !has_delivered(&alice, A, 202),
        "202 is not delivered while its head is missing",
    );
    deliver(&mut alice, A, &w2);
    c.check(
        "II-2",
        !has_delivered(&alice, A, 203),
        "203, behind it, is not delivered either",
    );
    sync(&mut bob, A, &mut alice, A);
    c.check(
        "II-3",
        !has_delivered(&alice, A, 202)
            && !has_delivered(&alice, A, 203)
            && value(&alice, A) == before,
        format!(
            "anti-entropy re-offers both and neither is delivered; F1 at dt-alice {:?}",
            value(&alice, A)
        ),
    );

    // The head applies at dt-alice, with no new frame: what was held is
    // delivered by the drain, in order, once each.
    alice.apply(&[gov.invite_jo.clone()]);
    let after = delivered_values(&alice, A);
    let p202 = after.iter().position(|v| *v == 202);
    let p203 = after.iter().position(|v| *v == 203);
    c.check(
        "II-4",
        times_delivered(&alice, A, 202) == 1 && times_delivered(&alice, A, 203) == 1 && p202 < p203,
        format!("dt-alice's deliveries after the apply: {after:?}"),
    );
    c.check(
        "II-5",
        delivery_of(&alice, A, 202).is_some_and(|d| d.authorship == Authorship::Proven)
            && delivery_of(&alice, A, 203).is_some_and(|d| d.authorship == Authorship::Proven),
        "both delivered with their signatures verified",
    );
    check_ledger("ii", &ledger);
    let reference = reference(&ledger);
    c.check(
        "II-6",
        value(&alice, A) == reference && value(&bob, A) == reference,
        format!(
            "F1 at dt-alice {:?}, at dt-bob {:?}, reference {reference:?}",
            value(&alice, A),
            value(&bob, A)
        ),
    );
    c.check(
        "II-7",
        below(&alice, A).is_empty() && below(&bob, A).is_empty(),
        format!(
            "below-frontier deliveries: {:?} {:?}",
            below(&alice, A),
            below(&bob, A)
        ),
    );
    c.finish();
}

// -----------------------------------------------------------------------------
// (iii) an F1 operation re-addressed to F2, hosted beside it (N1 only)
// -----------------------------------------------------------------------------

#[test]
fn dt12a_iii_readdressed_operation_is_not_delivered() {
    let gov = gov(&[ALICE, BOB]);
    let mut alice = Node::member(ALICE, &gov);
    alice.host_log(A, &f1(), true);
    alice.host_log(B, &f2(), true);
    let mut bob = Node::member(BOB, &gov);
    bob.host_log(A, &f1(), true);
    bob.host_log(B, &f2(), true);
    let mut ledger = Vec::new();
    let mut c = Checks::new("iii");

    let a1 = alice.must_write(A, 101, &mut ledger);
    deliver(&mut bob, A, &a1);
    let b1 = alice.must_write(B, 151, &mut ledger);
    deliver(&mut bob, B, &b1);
    c.check(
        "III-0",
        has_delivered(&bob, A, 101) && has_delivered(&bob, B, 151),
        "dt-bob holds dt-alice's first operation in each log",
    );
    let a2 = alice.must_write(A, 102, &mut ledger);

    // The premise: in F2, dt-bob has delivered exactly what dt-alice's second
    // F1 operation depends on, so it is causally ready there.
    let version = by_ids(a2.event().version());
    let expected: std::collections::BTreeMap<String, usize> = [(pid(ALICE), 2)].into();
    if version != expected || delivered_values(&bob, B) != [151] {
        harness_error(
            "iii",
            format!(
                "the re-addressed operation is not causally ready at F2: version {}, F2 delivered {:?}",
                show(&version),
                delivered_values(&bob, B)
            ),
        );
    }

    let before_delivered = delivered_values(&bob, B);
    let before_value = value(&bob, B);
    let readdressed = EventMessage::new(a2.event().clone(), a2.resolver().clone(), f2());
    deliver(&mut bob, B, &readdressed);
    c.check(
        "III-1",
        !has_delivered(&bob, B, 102)
            && delivered_values(&bob, B) == before_delivered
            && value(&bob, B) == before_value,
        format!(
            "F2 at dt-bob after the re-addressed frame: delivered {:?}, value {:?}",
            delivered_values(&bob, B),
            value(&bob, B)
        ),
    );
    deliver(&mut bob, A, &a2);
    c.check(
        "III-2",
        times_delivered(&bob, A, 102) == 1
            && delivery_of(&bob, A, 102).is_some_and(|d| d.authorship == Authorship::Proven),
        "the genuine operation is delivered once at F1, verified",
    );
    bob.apply(&[gov.invite_carol.clone()]);
    c.check(
        "III-3",
        !has_delivered(&bob, B, 102) && value(&bob, B) == before_value,
        "F2 still unchanged after a governance apply drained dt-bob",
    );
    c.finish();
}

// -----------------------------------------------------------------------------
// (iv) an approved join by unauthenticated transfer, beside a sibling log
// -----------------------------------------------------------------------------

#[test]
fn dt12a_iv_join_by_transfer_beside_a_sibling_log() {
    let gov = gov(&[ALICE, BOB]);
    let mut alice = Node::member(ALICE, &gov);
    alice.host_log(A, &f1(), true);
    alice.host_log(B, &f2(), true);
    let mut bob = Node::member(BOB, &gov);
    bob.host_log(A, &f1(), true);
    bob.host_log(B, &f2(), true);
    let mut ledger_a = Vec::new();
    let mut ledger_b = Vec::new();
    let mut c = Checks::new("iv");

    // History before jo exists for the cluster: two rounds in each log, so
    // that F1 has a folded prefix a delta sync could not serve.
    for k in 0..2 {
        alice.must_write(A, 101 + k, &mut ledger_a);
        bob.must_write(A, 201 + k, &mut ledger_a);
        sync(&mut alice, A, &mut bob, A);
        sync(&mut bob, A, &mut alice, A);
        alice.must_write(B, 151 + k, &mut ledger_b);
        bob.must_write(B, 251 + k, &mut ledger_b);
        sync(&mut alice, B, &mut bob, B);
        sync(&mut bob, B, &mut alice, B);
    }
    if alice.r(A).stability().stable_prefix == 0 {
        harness_error("iv", "F1 at dt-alice has no folded prefix before the join");
    }

    // jo is invited and approved at both members.
    alice.apply(&[gov.invite_jo.clone(), gov.approve_jo.clone()]);
    bob.apply(&[gov.invite_jo.clone(), gov.approve_jo.clone()]);

    // dt-alice writes in F1 and dt-bob does not see it from her: from here dt-bob
    // reaches dt-alice's F1 work only through jo. F2 goes on between them.
    alice.must_write(A, 103, &mut ledger_a);
    alice.must_write(B, 153, &mut ledger_b);
    sync(&mut alice, B, &mut bob, B);

    // dt-jo: roster pinned, invited and approved, hosting F1 fresh.
    let mut jo = Node::member(JO, &gov);
    jo.apply(&[gov.invite_jo.clone(), gov.approve_jo.clone()]);
    jo.host_log(A, &f1(), true);

    // The transfer request, as a donor serves one: the requester interned in
    // the node-wide member table, then the snapshot and the log, each across
    // the wire. Nothing authenticates it (DT.20 pending).
    let f2_before = (delivered_values(&alice, B), value(&alice, B));
    lock_interner_intern(&alice, JO);
    let snapshot = wire(&alice.r(A).snapshot());
    let mut state = Rec::from_state(wire(&alice.r(A).log().inner));
    // V6 at the joiner is read against the donor's stable version from the
    // moment of adoption.
    state.stable = Some(by_ids(snapshot.last_stable_version()));
    let donor_value = value(&alice, A);
    c.report(
        "IV-transfer",
        "bootstrap unauthenticated, DT.20 pending: no statement, nonce or signature is checked",
    );
    {
        let joiner = jo.r_mut(A);
        let _ = joiner.adopt(snapshot, state);
    }
    c.check(
        "IV-1-adopted",
        value(&jo, A) == donor_value && !donor_value.is_empty(),
        format!(
            "F1 at dt-jo after adoption {:?}, at the donor {donor_value:?}",
            value(&jo, A)
        ),
    );
    c.check(
        "IV-2-sibling",
        (delivered_values(&alice, B), value(&alice, B)) == f2_before,
        "dt-alice's F2 history is unchanged by serving the transfer",
    );
    c.check(
        "IV-3-rows",
        row(&jo, A, ALICE) == Row::Counted
            && row(&jo, A, BOB) == Row::Counted
            && row(&jo, A, JO) == Row::Counted,
        format!(
            "dt-jo's F1 rows after adoption: alice {:?}, bob {:?}, jo {:?}",
            row(&jo, A, ALICE),
            row(&jo, A, BOB),
            row(&jo, A, JO)
        ),
    );

    // A marker after the transfer, by delta sync, then jo's first write.
    alice.must_write(A, 104, &mut ledger_a);
    sync(&mut alice, A, &mut jo, A);
    let j1 = match jo.write(A, 1004) {
        Ok(message) => {
            ledger_a.push(record(&message));
            c.check("IV-4-ready", true, "dt-jo issues after the marker");
            message
        }
        Err(e) => {
            c.check(
                "IV-4-ready",
                false,
                format!("dt-jo's first issue was refused: {e}"),
            );
            c.finish();
            return;
        }
    };
    let _ = j1;

    // dt-bob catches up through dt-jo alone: dt-alice's 103 comes from the
    // adopted suffix, 104 from what dt-jo delivered, 1004 is dt-jo's own.
    sync(&mut jo, A, &mut bob, A);
    for value_id in [103, 104, 1004] {
        let d = delivery_of(&bob, A, value_id);
        c.check(
            &format!("IV-5-relay-{value_id}"),
            times_delivered(&bob, A, value_id) == 1
                && d.is_some_and(|d| d.authorship == Authorship::Proven && d.signature.is_some()),
            format!(
                "{value_id} at dt-bob through dt-jo: delivered {} times, {:?}",
                times_delivered(&bob, A, value_id),
                d.map(|d| (d.authorship, d.signature.is_some()))
            ),
        );
    }

    // Everyone exchanges both logs, and each member writes once more in F2.
    for _ in 0..2 {
        sync(&mut alice, A, &mut bob, A);
        sync(&mut bob, A, &mut alice, A);
        sync(&mut alice, A, &mut jo, A);
        sync(&mut jo, A, &mut alice, A);
        sync(&mut bob, A, &mut jo, A);
        sync(&mut jo, A, &mut bob, A);
    }
    alice.must_write(B, 154, &mut ledger_b);
    bob.must_write(B, 254, &mut ledger_b);
    for _ in 0..2 {
        sync(&mut alice, B, &mut bob, B);
        sync(&mut bob, B, &mut alice, B);
    }

    check_ledger("iv F1", &ledger_a);
    check_ledger("iv F2", &ledger_b);
    let ref_a = reference(&ledger_a);
    let ref_b = reference(&ledger_b);
    let accepted_a = values_of(&ledger_a);
    c.check(
        "IV-6-converged-F1",
        value(&alice, A) == ref_a && value(&bob, A) == ref_a && value(&jo, A) == ref_a,
        format!(
            "F1 at dt-alice {:?}, dt-bob {:?}, dt-jo {:?}, reference {ref_a:?}",
            value(&alice, A),
            value(&bob, A),
            value(&jo, A)
        ),
    );
    c.check(
        "IV-7-sets-F1",
        sorted(&delivered_values(&alice, A)) == accepted_a
            && sorted(&delivered_values(&bob, A)) == accepted_a,
        format!(
            "F1 delivered sets: dt-alice {:?}, dt-bob {:?}, accepted {accepted_a:?}",
            sorted(&delivered_values(&alice, A)),
            sorted(&delivered_values(&bob, A))
        ),
    );
    c.check(
        "IV-8-converged-F2",
        value(&alice, B) == ref_b && value(&bob, B) == ref_b,
        format!(
            "F2 at dt-alice {:?}, dt-bob {:?}, reference {ref_b:?}",
            value(&alice, B),
            value(&bob, B)
        ),
    );
    c.check(
        "IV-9-V6",
        below(&alice, A).is_empty()
            && below(&bob, A).is_empty()
            && below(&jo, A).is_empty()
            && below(&alice, B).is_empty()
            && below(&bob, B).is_empty(),
        format!(
            "below-frontier deliveries: alice F1 {:?}, bob F1 {:?}, jo F1 {:?}, alice F2 {:?}, bob F2 {:?}",
            below(&alice, A),
            below(&bob, A),
            below(&jo, A),
            below(&alice, B),
            below(&bob, B)
        ),
    );
    c.report(
        "IV-frontiers",
        format!(
            "stable prefix F1: alice {}, bob {}, jo {}; F2: alice {}, bob {}",
            alice.r(A).stability().stable_prefix,
            bob.r(A).stability().stable_prefix,
            jo.r(A).stability().stable_prefix,
            alice.r(B).stability().stable_prefix,
            bob.r(B).stability().stable_prefix
        ),
    );
    c.finish();
}

/// The donor's half of a transfer request: `GenericNode::state_response`
/// interns the requester into the node-wide member table before it answers
/// (`moirai-network/src/generic.rs:1973@425602e`).
fn lock_interner_intern(node: &Node, phrase: &str) {
    moirai_protocol::broadcast::internalizer::lock_interner(&node.interner).intern(&pid(phrase));
}

// -----------------------------------------------------------------------------
// (v) R1m-f-p: late approval over the members' concurrent rounds
// -----------------------------------------------------------------------------

const JO_PRE: i64 = 1000;
const JO_EARLY: i64 = 1001;
const TIE: i64 = 3001;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum First {
    Alice,
    Bob,
}

/// What a run of (v) ends with, for the Member-signed revocation comparison.
#[derive(Debug, PartialEq, Eq)]
struct VOutcome {
    sets: Vec<Vec<i64>>,
    values: Vec<Vec<i64>>,
}

/// Note 30 section 6's restatement, on one schedule: jo invited at both
/// members; jo's first issue refused before it synchronizes F1; a marker by
/// dt-alice after her invitation apply, which jo delivers by delta sync; then
/// JO-EARLY, which reaches dt-alice before the members' rounds and dt-bob
/// after them; three concurrent rounds that fold, by the members' rows alone,
/// past JO-EARLY's context; Approve(jo) at the first member, which then writes
/// a tie naming JO-EARLY to the second member before the second approves; and
/// anti-entropy between all three. With `member_revoke`, dt-bob's
/// Member-signed Revoke(jo) is applied at all three right after JO-EARLY is
/// issued.
fn run_v(c: &mut Checks, first: First, member_revoke: bool) -> Option<VOutcome> {
    let gov = gov(&[ALICE, BOB]);
    let mut alice = Node::member(ALICE, &gov);
    alice.host_log(A, &f1(), true);
    let mut bob = Node::member(BOB, &gov);
    bob.host_log(A, &f1(), true);
    let mut jo = Node::member(JO, &gov);
    jo.host_log(A, &f1(), true);
    let mut ledger: Ledger = Vec::new();

    c.check(
        "V-0-T-row-roster",
        row(&alice, A, BOB) == Row::Counted && row(&bob, A, ALICE) == Row::Counted,
        format!(
            "before any frame, dt-alice counts bob ({:?}) and dt-bob counts alice ({:?})",
            row(&alice, A, BOB),
            row(&bob, A, ALICE)
        ),
    );

    // Invite(jo) at dt-alice, dt-bob and dt-jo. Neither member has heard of jo.
    for (node, id) in [(&mut alice, "alice"), (&mut bob, "bob")] {
        node.apply(&[gov.invite_jo.clone()]);
        let r = row(node, A, JO);
        c.check(
            &format!("V-1-T-mask-{id}"),
            r == Row::Counted,
            format!("jo's row at dt-{id} right after the invitation: {r:?}"),
        );
    }
    jo.apply(&[gov.invite_jo.clone()]);

    // jo's first issue, before it has synchronized F1.
    let prepared_before = prepared();
    let attempt = jo.write(A, JO_PRE);
    if let Ok(message) = &attempt {
        ledger.push(record(message));
    }
    c.check(
        "V-2-RD-refuse",
        attempt.is_err(),
        format!(
            "jo's issue before synchronizing: {:?}",
            attempt.as_ref().map(|_| "issued")
        ),
    );
    c.check(
        "V-2-RD-reason",
        jo.r(A).issue_refusal() == Some(IssueRefused::NotSynchronized),
        format!("the refusal reads {:?}", jo.r(A).issue_refusal()),
    );
    c.check(
        "V-2-RD-prepare",
        prepared() == prepared_before,
        format!(
            "prepare ran {} times for the refused issue",
            prepared() - prepared_before
        ),
    );
    c.check(
        "V-2-RD-nothing",
        deliveries(&jo, A).is_empty(),
        "nothing was delivered at dt-jo by the refused issue",
    );

    // dt-alice's marker, written after her invitation apply; jo synchronizes
    // F1 by delta from her.
    let a1 = alice.must_write(A, 101, &mut ledger);
    c.check(
        "V-3-marker",
        a1.event().gref().contains(gov.invite_jo.hash()),
        "dt-alice's write declares a cut that holds Invite(jo)",
    );
    sync(&mut alice, A, &mut jo, A);
    c.check(
        "V-4-sync",
        delivery_of(&jo, A, 101).is_some_and(|d| d.authorship == Authorship::Proven),
        "dt-jo delivered dt-alice's marker, verified",
    );
    let witness = jo.r(A).issue_witness().cloned();
    c.check(
        "V-4-RD-witness",
        matches!(&witness, Some(IssueWitness::Marker { origin, seq, .. }) if *origin == alice.id && *seq == 1),
        format!("dt-jo's witness: {witness:?}"),
    );

    // JO-EARLY.
    let early = match jo.write(A, JO_EARLY) {
        Ok(message) => {
            ledger.push(record(&message));
            c.check("V-5-RD-ready", true, "JO-EARLY issued after the marker");
            message
        }
        Err(e) => {
            c.check(
                "V-5-RD-ready",
                false,
                format!("JO-EARLY refused after the marker: {e}"),
            );
            return None;
        }
    };
    c.check(
        "V-5-RD-seq",
        early.event().id().seq() == 1,
        format!("JO-EARLY has sequence {}", early.event().id().seq()),
    );
    let mut context = by_ids(early.event().version());
    context.remove(&pid(JO));

    if member_revoke {
        for (node, id) in [(&mut alice, "alice"), (&mut bob, "bob")] {
            node.apply(&[gov.revoke_jo_by_bob.clone()]);
            let r = row(node, A, JO);
            c.check(
                &format!("V-6-T-withdraw-{id}"),
                r == Row::Counted,
                format!("jo's row at dt-{id} right after dt-bob's Member-signed Revoke(jo): {r:?}"),
            );
        }
        jo.apply(&[gov.revoke_jo_by_bob.clone()]);
    }

    // JO-EARLY reaches dt-alice before the rounds.
    deliver(&mut alice, A, &early);
    c.check(
        "V-7-V1-alice-early",
        !has_delivered(&alice, A, JO_EARLY),
        "dt-alice does not deliver JO-EARLY before her approval",
    );

    // Three concurrent rounds of the members.
    for k in 0..3 {
        bob.must_write(A, 201 + k, &mut ledger);
        alice.must_write(A, 102 + k, &mut ledger);
        sync(&mut alice, A, &mut bob, A);
        sync(&mut bob, A, &mut alice, A);
    }
    // The schedule is the dangerous one: folded over the members' rows alone,
    // as eab1c73 would, each member's frontier is past JO-EARLY's context.
    for (node, id) in [(&alice, "alice"), (&bob, "bob")] {
        let (ra, rb) = (row_of(node, A, ALICE), row_of(node, A, BOB));
        let base: std::collections::BTreeMap<String, usize> = [ALICE, BOB]
            .iter()
            .map(|p| {
                let k = pid(p);
                let s = ra
                    .get(&k)
                    .copied()
                    .unwrap_or(0)
                    .min(rb.get(&k).copied().unwrap_or(0));
                (k, s)
            })
            .collect();
        let past = base
            .iter()
            .any(|(k, s)| *s > context.get(k).copied().unwrap_or(0));
        if !past {
            harness_error(
                "v",
                format!(
                    "at dt-{id} the members' rows fold to {} and do not pass JO-EARLY's context {}",
                    show(&base),
                    show(&context)
                ),
            );
        }
        c.report(
            &format!("V-danger-{id}"),
            format!(
                "members' rows fold to {} against JO-EARLY's context {}",
                show(&base),
                show(&context)
            ),
        );
    }
    c.check(
        "V-8-V1-rounds",
        !has_delivered(&alice, A, JO_EARLY) && !has_delivered(&bob, A, JO_EARLY),
        "neither member delivered JO-EARLY during the rounds",
    );

    // JO-EARLY reaches dt-bob after the rounds, by anti-entropy from dt-jo.
    sync(&mut jo, A, &mut bob, A);
    c.check(
        "V-9-V1-bob-late",
        !has_delivered(&bob, A, JO_EARLY),
        "dt-bob does not deliver JO-EARLY before his approval",
    );

    // Approve(jo) at the first member, its tie to the second, then the second.
    let (x, y, xid, yid) = match first {
        First::Alice => (&mut alice, &mut bob, "alice", "bob"),
        First::Bob => (&mut bob, &mut alice, "bob", "alice"),
    };
    x.apply(&[gov.approve_jo.clone()]);
    c.check(
        &format!("V-10-release-{xid}"),
        times_delivered(x, A, JO_EARLY) == 1,
        format!("dt-{xid} delivers JO-EARLY once at her or his approval"),
    );
    let tie = x.must_write(A, TIE, &mut ledger);
    c.report(
        "V-tie",
        format!(
            "the tie names {} predecessors; JO-EARLY's digest among them: {}",
            tie.event().predecessors().len(),
            delivery_of(x, A, JO_EARLY)
                .and_then(|d| d.digest)
                .is_some_and(|h| tie.event().predecessors().contains(&h))
        ),
    );
    deliver(y, A, &tie);
    c.check(
        &format!("V-11-V1-{yid}-tie"),
        !has_delivered(y, A, JO_EARLY) && !has_delivered(y, A, TIE),
        format!("dt-{yid} delivers neither JO-EARLY nor the tie before its own approval"),
    );
    y.apply(&[gov.approve_jo.clone()]);
    c.check(
        &format!("V-12-release-{yid}"),
        times_delivered(y, A, JO_EARLY) == 1 && times_delivered(y, A, TIE) == 1,
        format!("dt-{yid} delivers JO-EARLY and the tie once each at its approval"),
    );
    jo.apply(&[gov.approve_jo.clone()]);

    // Anti-entropy between all three, every ordered pair, twice.
    for _ in 0..2 {
        sync(&mut alice, A, &mut bob, A);
        sync(&mut bob, A, &mut alice, A);
        sync(&mut alice, A, &mut jo, A);
        sync(&mut jo, A, &mut alice, A);
        sync(&mut bob, A, &mut jo, A);
        sync(&mut jo, A, &mut bob, A);
    }

    check_ledger("v", &ledger);
    let accepted = values_of(&ledger);
    let reference = reference(&ledger);
    for (node, id) in [(&alice, "alice"), (&bob, "bob"), (&jo, "jo")] {
        let set = sorted(&delivered_values(node, A));
        c.check(
            &format!("V-13-set-{id}"),
            set == accepted,
            format!("dt-{id} delivered {set:?}; accepted {accepted:?}"),
        );
        c.check(
            &format!("V-14-value-{id}"),
            value(node, A) == reference,
            format!(
                "dt-{id} reads {:?}; reference {reference:?}",
                value(node, A)
            ),
        );
        c.check(
            &format!("V-15-V6-{id}"),
            below(node, A).is_empty(),
            format!("below-frontier deliveries at dt-{id}: {:?}", below(node, A)),
        );
    }
    Some(VOutcome {
        sets: [&alice, &bob, &jo]
            .iter()
            .map(|n| sorted(&delivered_values(n, A)))
            .collect(),
        values: [&alice, &bob, &jo].iter().map(|n| value(n, A)).collect(),
    })
}

#[test]
fn dt12a_v_approve_alice_first() {
    let mut c = Checks::new("v-alice-first");
    let _ = run_v(&mut c, First::Alice, false);
    c.finish();
}

#[test]
fn dt12a_v_approve_bob_first() {
    let mut c = Checks::new("v-bob-first");
    let _ = run_v(&mut c, First::Bob, false);
    c.finish();
}

/// A Member-signed Revoke(jo) changes nothing: jo stays counted, no member
/// delivers JO-EARLY before its own approval when the other member's tie
/// names it, and every replica ends with the same delivered set and value as
/// the same schedule without the revocation, in both approval orders.
#[test]
fn dt12a_v_member_revoke_changes_nothing() {
    let mut cases = Vec::new();
    for first in [First::Alice, First::Bob] {
        let mut plain_checks = Checks::new(&format!("v-without-revoke-{first:?}"));
        let plain = run_v(&mut plain_checks, first, false);
        let mut c = Checks::new(&format!("v-member-revoke-{first:?}"));
        let revoked = run_v(&mut c, first, true);
        c.check(
            "V-16-same",
            plain.is_some() && plain == revoked,
            format!("with the revocation {revoked:?}; without {plain:?}"),
        );
        if !plain_checks.failed().is_empty() {
            c.report(
                "V-baseline",
                format!(
                    "the run without the revocation failed {:?}",
                    plain_checks.failed()
                ),
            );
        }
        cases.push(c);
    }
    finish_all(cases);
}

// -----------------------------------------------------------------------------
// (vi) and (vii): a log hosted after identities entered the member table
// -----------------------------------------------------------------------------

/// dt-alice, invited jo applied, hosts F1. dt-xavier, never invited, signs a
/// write that reaches her F1 and asks her F1 for a delta sync; dt-jo asks her
/// F1 for one too. Both are now in her node's member table (dt-bob, a roster
/// member who has sent nothing, may or may not be, by what F1 did when it was
/// hosted). Then dt-alice hosts F2.
struct WorldVi {
    gov: Gov,
    alice: Node,
    xavier: Node,
}

fn world_vi() -> WorldVi {
    let gov = gov(&[ALICE, BOB]);
    let mut alice = Node::member(ALICE, &gov);
    alice.apply(&[gov.invite_jo.clone()]);
    alice.host_log(A, &f1(), true);

    // dt-xavier holds the roster but pins nothing: his node has no guard.
    let mut xavier = Node::new(XAVIER, &gov);
    xavier.apply(&gov.roster);
    xavier.host_log(A, &f1(), true);
    let mut scratch = Vec::new();
    let x1 = xavier.must_write(A, 9001, &mut scratch);
    deliver(&mut alice, A, &x1);
    let since = wire(&xavier.r(A).since());
    let _ = alice.r_mut(A).pull(since);

    let mut jo = Node::member(JO, &gov);
    jo.apply(&[gov.invite_jo.clone()]);
    jo.host_log(A, &f1(), true);
    let since = wire(&jo.r(A).since());
    let _ = alice.r_mut(A).pull(since);

    if !(alice.knows(XAVIER) && alice.knows(JO)) {
        harness_error(
            "vi",
            format!(
                "dt-alice's member table must hold xavier and jo: xavier {:?}, jo {:?}",
                alice.index_of(XAVIER),
                alice.index_of(JO)
            ),
        );
    }
    println!(
        "DT.12a REPORT vi table before F2: xavier {:?}, jo {:?}, bob {:?}",
        alice.index_of(XAVIER),
        alice.index_of(JO),
        alice.index_of(BOB)
    );
    alice.host_log(B, &f2(), true);
    WorldVi { gov, alice, xavier }
}

#[test]
fn dt12a_vi_later_log_counts_every_named_principal() {
    let w = world_vi();
    let mut c = Checks::new("vi");
    c.check(
        "VI-0-no-frame",
        deliveries(&w.alice, B).is_empty() && w.alice.r(B).tcsb().inbox_len() == 0,
        "F2 at dt-alice has processed no frame",
    );
    for (phrase, id, why) in [
        (ALICE, "alice", "the node itself"),
        (BOB, "bob", "a roster member who has sent nothing"),
        (JO, "jo", "a pending invitee the table holds through F1"),
    ] {
        let r = row(&w.alice, B, phrase);
        c.check(
            &format!("VI-1-{id}"),
            r == Row::Counted,
            format!("{why}: {r:?}"),
        );
    }
    c.report(
        "VI-xavier",
        format!(
            "dt-xavier, never named, has row {:?} in F2 (not a criterion of this case)",
            row(&w.alice, B, XAVIER)
        ),
    );
    c.finish();
}

#[test]
fn dt12a_vii_bs1_unsigned_operation_claiming_an_inherited_identity() {
    let mut w = world_vi();
    let mut c = Checks::new("vii");

    // An unsigned F2 operation claiming dt-xavier, causally ready at F2.
    w.xavier.host_log("F2-unsigned", &f2(), false);
    let unsigned = w
        .xavier
        .write("F2-unsigned", 9002)
        .unwrap_or_else(|e| harness_error("vii", format!("the unsigned forgery must issue: {e}")));
    let event = unsigned.event();
    if event.signature().is_some()
        || event.id().origin_id() != pid(XAVIER)
        || event.id().seq() != 1
        || by_ids(event.version()) != std::collections::BTreeMap::from([(pid(XAVIER), 1usize)])
    {
        harness_error(
            "vii",
            "the forgery must be unsigned, by xavier, sequence 1, with no other dependency",
        );
    }
    deliver(&mut w.alice, B, &unsigned);
    c.check(
        "VII-1-unsigned",
        !has_delivered(&w.alice, B, 9002) && deliveries(&w.alice, B).is_empty(),
        format!(
            "F2 at dt-alice after the unsigned operation: {:?}",
            delivered_values(&w.alice, B)
        ),
    );
    let served = w
        .alice
        .r(B)
        .tcsb()
        .outbox()
        .any(|event| event.op().0 == 9002);
    c.check(
        "VII-2-not-served",
        !served,
        "dt-alice's F2 outbox does not hold it",
    );

    // Then a valid F2 operation signed by dt-bob, a Member.
    let mut bob = Node::member(BOB, &w.gov);
    bob.host_log(B, &f2(), true);
    let mut ledger = Vec::new();
    let b1 = bob.must_write(B, 251, &mut ledger);
    deliver(&mut w.alice, B, &b1);
    c.check(
        "VII-3-signed",
        times_delivered(&w.alice, B, 251) == 1
            && delivery_of(&w.alice, B, 251).is_some_and(|d| d.authorship == Authorship::Proven),
        format!(
            "F2 at dt-alice after dt-bob's operation: {:?}",
            delivered_values(&w.alice, B)
        ),
    );
    w.alice.apply(&[w.gov.invite_carol.clone()]);
    c.check(
        "VII-4-after-drain",
        !has_delivered(&w.alice, B, 9002) && value(&w.alice, B) == [251],
        format!(
            "after a governance apply drained dt-alice, F2 reads {:?}",
            value(&w.alice, B)
        ),
    );
    c.finish();
}
