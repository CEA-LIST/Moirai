//! DT.18 oracle: a model operation signed for one log is never delivered into
//! another, on the event, batch, sync-pull and transferred-suffix paths; the
//! old signing domain and other domains' signatures are refused; a refuted
//! copy never occupies a hold slot, so it cannot stall the genuine operations
//! behind it (vault `spec/items/DT.18.md`; note 28 section 2.5, N1 to N7c and
//! P1, with Cam's O8). In process (L2), crypto build, every frame a transport
//! line (`dt18_lines`).
//!
//! The refuted counter of N1 is read by `dt18_refuted_counter.rs`, so that
//! this target compiles before the counter exists and its behavioural checks
//! run on the tree as it stands.
//!
//! Amended by DT.20 (vault `spec/items/DT.20.md`, section 5, P-DT20): a
//! `StateResponse` line is written and read as text (`transfer_line`,
//! `read_transfer`, `snapshot_of_line` in `dt18_lines`), in the frame form
//! note 28 section 3.4 to 3.5 gives it. No check changes.
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-network --test dt18_destination -- --test-threads=1 --show-output
//! ```

mod dt18_lines;
// DT.164a5b: the port design's shim (section 2.4), S1 and S8; `dt18_lines` reads it as `super::side`.
#[path = "dt164/side.rs"]
mod side;

use dt18_lines::*;
use side::Net;
use moirai_governance::{GovOp, SignedGovOp};
use moirai_network::transport::TransportMessage;
use moirai_protocol::broadcast::tcsb::Tcsb;
use moirai_network::message::EventMessage;
use moirai_protocol::{
    governance::signature::EventSignature,
    replica::{IsReplica, Replica},
};
use moirai_protocol::{data_type::query::Read, state::log::IsLog};
use serde_json::Value;

fn values(list: &[i64]) -> String {
    format!("{list:?}")
}

/// The no-slot reading: nothing held, nothing pending in the inbox, the hold
/// bound not consulted.
fn no_slot(node: &Node, label: &str, dropped_before: u64) -> (bool, String) {
    let (held, inbox, dropped) = slots(node, label);
    (
        held == 0 && inbox == 0 && dropped == dropped_before,
        format!("held {held}, inbox {inbox}, dropped_holds {dropped} (before {dropped_before})"),
    )
}

// -----------------------------------------------------------------------------
// N1 on the event path, the misrouted frame, then N7 under withheld stability
// -----------------------------------------------------------------------------

#[test]
fn dt18_n1_event_path_then_n7() {
    let mut w = world("n1");
    let mut c = Checks::new("n1-n7");
    let a6 = w.write(A, 106);
    let b6 = w.write(B, 156);
    let b7 = w.write(B, 157);

    // The relay's edit: dt-alice's sixth F1 operation, its envelope's log id
    // rewritten from F1 to F2.
    let genuine = line_of(&TransportMessage::Event { event: a6.clone() });
    let forged_line = retarget(&genuine, &f1(), &f2());
    let decoded = read_line(&forged_line);
    let forged = message_in(&decoded, 106);
    if *forged.log_id() != f2().net()
        || !v2_verifies(&f1(), forged.event())
        || v2_verifies(&f2(), forged.event())
        || by_ids(forged.event().version()) != [(pid(ALICE), 6)].into()
    {
        harness_error(
            "n1",
            "the forged line must carry dt-alice's genuine F1 operation 6, signed for F1 and not F2, causally ready at F2",
        );
    }
    let delivered_before = delivered_values(&w.bob, B);
    let value_before = value(&w.bob, B);
    let served_before = served(&mut w.bob, B, &w.carol);
    let (_, _, dropped_before) = slots(&w.bob, B);

    dispatch(&mut w.bob, decoded);

    c.check(
        "N1-not-delivered",
        !has_delivered(&w.bob, B, 106)
            && delivered_values(&w.bob, B) == delivered_before
            && value(&w.bob, B) == value_before,
        format!(
            "F2 at dt-bob after the re-addressed frame: delivered {}, value {:?}",
            values(&delivered_values(&w.bob, B)),
            value(&w.bob, B)
        ),
    );
    let at_b = authorship_as(&f2(), &side::opened(&forged));
    let at_a = authorship_as(&f1(), &side::opened(&forged));
    c.check(
        "N1-refuted",
        at_b == Authorship::Refuted && at_a == Authorship::Proven,
        format!("the receiver's verifier on the forged frame: as F2 {at_b:?}, as F1 {at_a:?}"),
    );
    let (ok, detail) = no_slot(&w.bob, B, dropped_before);
    c.check("N1-no-slot", ok, format!("F2 at dt-bob: {detail}"));
    let served_after = served(&mut w.bob, B, &w.carol);
    c.check(
        "N1-served",
        served_after == served_before,
        format!(
            "F2's answer to a sync request and its snapshot suffix: {} and {} events, unchanged: {}",
            served_after.0.len(),
            served_after.1.len(),
            served_after == served_before
        ),
    );

    // The genuine operation at F1 (P1, event path).
    event_line(&mut w.bob, &a6);
    let (ok, detail) = p1_holds(&w.bob, A, std::slice::from_ref(&a6));
    c.check("N1-genuine", ok, format!("F1 at dt-bob: {detail}"));

    // N7: with the refuted copy of (dt-alice, 6) refused at F2 and dt-carol
    // withholding her acknowledgements, dt-alice's genuine F2 operations 6
    // and 7 deliver at once.
    w.stability_cannot_prune("n7");
    c.report(
        "N7-stability",
        format!(
            "dt-bob's F2 stable version {:?}; dt-carol's row {:?}",
            w.bob.r(B).stability().stable_version,
            row(&w.bob, B, CAROL)
        ),
    );
    let before_n7 = delivered_values(&w.bob, B);
    event_line(&mut w.bob, &b6);
    event_line(&mut w.bob, &b7);
    let (ok_p1, detail_p1) = p1_holds(&w.bob, B, &[b6.clone(), b7.clone()]);
    c.check(
        "N7",
        delivered_in_order(&w.bob, B, &before_n7, &[156, 157]) && ok_p1,
        format!(
            "F2 at dt-bob after genuine 6 and 7: delivered {}; {detail_p1}",
            values(&delivered_values(&w.bob, B))
        ),
    );
    let (ok, detail) = no_slot(&w.bob, B, dropped_before);
    c.check("N7-no-slot", ok, format!("F2 at dt-bob: {detail}"));
    check_ledger("n7 F2", &w.ledger_b);
    c.check(
        "N7-value",
        value(&w.bob, B) == reference(&w.ledger_b),
        format!(
            "F2 at dt-bob reads {:?}, reference {:?}",
            value(&w.bob, B),
            reference(&w.ledger_b)
        ),
    );

    // An F1 frame, envelope unedited, handed to dt-bob's F2 log directly: a
    // node that dispatched by anything but the envelope. Operation 8 of F1 is
    // causally ready at F2, which holds dt-alice's 1 to 7 there.
    let a7 = w.write(A, 107);
    let a8 = w.write(A, 108);
    if by_ids(a8.event().version()) != [(pid(ALICE), 8)].into() {
        harness_error(
            "n1",
            "dt-alice's eighth F1 operation must depend on her own alone",
        );
    }
    let f2_before = delivered_values(&w.bob, B);
    // DT.164a5b, S8/S9: a protocol replica holds no log id and no envelope reaches
    // it, so the foreign-log counter lives on `LogReplica`, not here; reported only.
    let foreign_before = "n/a";
    let frame = read_line(&line_of(&TransportMessage::Event { event: a8.clone() }));
    let TransportMessage::Event { event } = frame else {
        harness_error("n1", "an event line decodes as one");
    };
    w.bob.r_mut(B).receive(side::opened(&event));
    c.check(
        "N1-misrouted",
        !has_delivered(&w.bob, B, 108) && delivered_values(&w.bob, B) == f2_before,
        format!(
            "F2 at dt-bob after an F1 frame handed to it: delivered {}; foreign-log refusals {} -> {}",
            values(&delivered_values(&w.bob, B)),
            foreign_before,
            "n/a"
        ),
    );
    event_line(&mut w.bob, &a7);
    event_line(&mut w.bob, &a8);
    let (ok, detail) = p1_holds(&w.bob, A, &[a7, a8]);
    c.check("N1-genuine-after", ok, format!("F1 at dt-bob: {detail}"));
    c.finish();
}

// -----------------------------------------------------------------------------
// N2: one re-addressed member inside a batch frame
// -----------------------------------------------------------------------------

#[test]
fn dt18_n2_batch_frame_with_one_readdressed_member() {
    let mut w = world("n2");
    let mut c = Checks::new("n2");
    let a: Vec<EventMessage<Reg>> = (106..=108).map(|v| w.write(A, v)).collect();
    let b: Vec<EventMessage<Reg>> = (156..=158).map(|v| w.write(B, v)).collect();

    // dt-alice's genuine answers to dt-bob's sync requests: F2 [6, 7, 8] and
    // F1 [6, 7, 8]. The forged F2 frame carries F1's operation 8 in place of
    // F2's.
    let b_line = answer_line(&mut w.alice, &w.bob, B);
    let a_line = answer_line(&mut w.alice, &w.bob, A);
    let mut b_ops = ops_in(&read_line(&b_line));
    let mut a_ops = ops_in(&read_line(&a_line));
    b_ops.sort_unstable();
    a_ops.sort_unstable();
    if b_ops != [156, 157, 158] || a_ops != [106, 107, 108] {
        harness_error(
            "n2",
            format!("the genuine answers: F2 {b_ops:?}, F1 {a_ops:?}"),
        );
    }
    let a8 = event_json(&a_line, 108);
    let b8 = event_json(&b_line, 158);
    let keys = ["id", "lamport", "version", "gref"];
    if resolver_json(&a_line) != resolver_json(&b_line)
        || fields_json(&a8, &keys) != fields_json(&b8, &keys)
    {
        harness_error(
            "n2",
            "F1's operation 8 must have F2's operation 8's identity, clock and cut in one resolver",
        );
    }
    let forged_line = swap_event(&b_line, 158, &a8);
    let decoded = read_line(&forged_line);
    let mut forged_ops = ops_in(&decoded);
    forged_ops.sort_unstable();
    if forged_ops != [108, 156, 157] {
        harness_error("n2", format!("the forged frame carries {forged_ops:?}"));
    }
    let TransportMessage::Batch { batch } = &decoded else {
        harness_error("n2", "the forged line is a batch");
    };
    let attested: Vec<(i64, Authorship)> = {
        use moirai_governance::ModelSigner;
        use moirai_protocol::governance::signature::EventAuthenticator;
        let verdicts = EventAuthenticator::<Reg>::attest_batch_for(
            &ModelSigner::verifier(),
            f2().as_str(),
            batch.batch().events(),
        );
        batch
            .batch()
            .events()
            .iter()
            .map(|e| e.op().0)
            .zip(verdicts.iter().map(|a| a.authorship))
            .collect()
    };
    let before = delivered_values(&w.bob, B);
    let (_, _, dropped_before) = slots(&w.bob, B);

    dispatch(&mut w.bob, decoded);

    let (ok_p1, detail_p1) = p1_holds(&w.bob, B, &b[..2]);
    c.check(
        "N2-genuine",
        delivered_in_order(&w.bob, B, &before, &[156, 157]) && ok_p1,
        format!(
            "F2 at dt-bob after the frame: delivered {}; {detail_p1}",
            values(&delivered_values(&w.bob, B))
        ),
    );
    c.check(
        "N2-refused",
        !has_delivered(&w.bob, B, 108),
        format!(
            "F1's operation 8 at dt-bob's F2: delivered {} times",
            times_delivered(&w.bob, B, 108)
        ),
    );
    let mut want: Vec<(i64, Authorship)> = vec![
        (156, Authorship::Proven),
        (157, Authorship::Proven),
        (108, Authorship::Refuted),
    ];
    let mut got = attested.clone();
    want.sort_by_key(|(v, _)| *v);
    got.sort_by_key(|(v, _)| *v);
    c.check(
        "N2-attest",
        got == want,
        format!("the receiver's verifier on the frame, as F2: {attested:?}"),
    );
    let (ok, detail) = no_slot(&w.bob, B, dropped_before);
    c.check("N2-no-slot", ok, format!("F2 at dt-bob: {detail}"));

    // dt-alice's genuine F2 operation 8 then delivers, with nothing to wait for.
    event_line(&mut w.bob, &b[2]);
    c.check(
        "N2-after",
        times_delivered(&w.bob, B, 158) == 1,
        format!(
            "F2's operation 8 at dt-bob: delivered {} times",
            times_delivered(&w.bob, B, 158)
        ),
    );

    // P1, batch path: the genuine F1 frame delivers all three at F1.
    dispatch(&mut w.bob, read_line(&a_line));
    let (ok, detail) = p1_holds(&w.bob, A, &a);
    c.check("N2-genuine-F1", ok, format!("F1 at dt-bob: {detail}"));
    c.finish();
}

// -----------------------------------------------------------------------------
// N3: the answer to dt-bob's F2 sync request carries F1's operations
// -----------------------------------------------------------------------------

#[test]
fn dt18_n3_sync_answer_with_another_logs_events() {
    let mut w = world("n3");
    let mut c = Checks::new("n3");
    let a: Vec<EventMessage<Reg>> = (106..=107).map(|v| w.write(A, v)).collect();
    let _b: Vec<EventMessage<Reg>> = (156..=157).map(|v| w.write(B, v)).collect();

    // dt-bob's sync request for F2, as a line; the answering peer reads it as
    // a request for F1, answers from F1, and stamps the answer F2.
    let request = line_of(&TransportMessage::SyncRequest {
        since: side::since_envelope(&w.bob.r(B).since(), w.bob.log_id(B)),
    });
    let TransportMessage::SyncRequest { since } = read_line(&retarget(&request, &f2(), &f1()))
    else {
        harness_error("n3", "the retargeted request decodes as a sync request");
    };
    let answer = line_of(&TransportMessage::Batch {
        batch: side::batch_envelope(&w.alice.r_mut(A).pull(side::opened_since(&since)), w.alice.log_id(A)),
    });
    let forged_line = retarget(&answer, &f1(), &f2());
    let decoded = read_line(&forged_line);
    let mut ops = ops_in(&decoded);
    ops.sort_unstable();
    if ops != [106, 107] {
        harness_error("n3", format!("the answer must carry F1's 6 and 7: {ops:?}"));
    }
    let before = delivered_values(&w.bob, B);
    let value_before = value(&w.bob, B);
    let (_, _, dropped_before) = slots(&w.bob, B);

    dispatch(&mut w.bob, decoded);

    c.check(
        "N3-none",
        !has_delivered(&w.bob, B, 106)
            && !has_delivered(&w.bob, B, 107)
            && delivered_values(&w.bob, B) == before
            && value(&w.bob, B) == value_before,
        format!(
            "F2 at dt-bob after the answer: delivered {}, value {:?}",
            values(&delivered_values(&w.bob, B)),
            value(&w.bob, B)
        ),
    );
    let (ok, detail) = no_slot(&w.bob, B, dropped_before);
    c.check("N3-no-slot", ok, format!("F2 at dt-bob: {detail}"));

    // The genuine answer to dt-bob's next F2 sync request delivers
    // dt-alice's F2 operations 6 and 7.
    sync_lines(&mut w.alice, &mut w.bob, B);
    c.check(
        "N3-then",
        delivered_in_order(&w.bob, B, &before, &[156, 157]),
        format!(
            "F2 at dt-bob after the genuine answer: delivered {}",
            values(&delivered_values(&w.bob, B))
        ),
    );

    // P1, sync-pull path, at F1.
    sync_lines(&mut w.alice, &mut w.bob, A);
    let (ok, detail) = p1_holds(&w.bob, A, &a);
    c.check("N3-genuine-F1", ok, format!("F1 at dt-bob: {detail}"));
    c.finish();
}

// -----------------------------------------------------------------------------
// N4 and N5 on the transferred suffix, and P1 there
// -----------------------------------------------------------------------------

/// A fresh joiner: dt-carol's node hosting F2 alone.
fn fresh_joiner(gov: &Gov) -> Node {
    let mut carol = Node::member(CAROL, gov);
    carol.host_log(B, &f2(), true);
    carol
}

#[test]
fn dt18_n4_transfer_with_another_logs_event_in_its_suffix() {
    let gov = gov(&[ALICE, BOB, CAROL]);
    let mut c = Checks::new("n4");
    let mut alice = Node::member(ALICE, &gov);
    alice.host_log(A, &f1(), true);
    alice.host_log(B, &f2(), true);
    let mut ledger_a = Vec::new();
    let mut ledger_b = Vec::new();
    let mut b = Vec::new();
    for k in 1..=5 {
        alice.must_write(A, 100 + k, &mut ledger_a);
        b.push(side::envelope(&alice.must_write(B, 150 + k, &mut ledger_b), &f2()));
    }
    // Nobody has acknowledged anything, so each log's suffix is its history.
    let genuine_b = response_line(&alice, B, CAROL);
    let genuine_a = response_line(&alice, A, CAROL);
    let a3 = suffix_entry_json(&genuine_a, 103);
    let b3 = suffix_entry_json(&genuine_b, 153);
    let same = ["idx", "seq", "lamport", "origin", "version", "gref"];
    if resolver_json(&genuine_a) != resolver_json(&genuine_b)
        || fields_json(&a3, &same) != fields_json(&b3, &same)
        || a3.get("signature") == b3.get("signature")
    {
        harness_error(
            "n4",
            "F1's suffix entry 3 must have F2's entry 3's identity, clock and cut in one resolver, and its own signature",
        );
    }
    for (name, line) in [("F1", &genuine_a), ("F2", &genuine_b)] {
        let snapshot = snapshot_of_line(line);
        if snapshot.outbox().len() != 5 {
            harness_error(
                "n4",
                format!("{name}'s suffix must hold all five operations"),
            );
        }
    }

    // N4: F2's transfer with F1's operation 3 in its suffix, in place of F2's.
    let forged_n4 = swap_suffix_entry(&genuine_b, 153, &a3);
    {
        let snapshot = snapshot_of_line(&forged_n4);
        let mut ops: Vec<i64> = snapshot.outbox().iter().map(|e| e.op().0).collect();
        ops.sort_unstable();
        let a3_event = snapshot.outbox().iter().find(|e| e.op().0 == 103);
        if ops != [103, 151, 152, 154, 155]
            || !a3_event.is_some_and(|e| v2_verifies(&f1(), e) && !v2_verifies(&f2(), e))
        {
            harness_error(
                "n4",
                format!("the forged suffix must carry dt-alice's valid F1 operation 3: {ops:?}"),
            );
        }
    }
    let mut joiner = fresh_joiner(&gov);
    let before = fingerprint(&joiner, B);
    let result = adopt_line(&mut joiner, &forged_n4);
    c.check(
        "N4-refused",
        result.is_err(),
        format!("adopt of F2's transfer carrying F1's operation 3: {result:?}"),
    );
    let after = fingerprint(&joiner, B);
    c.check(
        "N4-nothing",
        after == before,
        format!("dt-carol's F2 after the refusal: {after}; before: {before}"),
    );

    // N5 on the suffix: F2's own operation 3, its signature replaced by
    // dt-alice's signature over the v1 preimage.
    let v1 = envelope_json(&v1_envelope(ALICE, b[2].event()));
    let forged_n5 = set_suffix_signature(&genuine_b, 153, &v1);
    let mut joiner = fresh_joiner(&gov);
    let before = fingerprint(&joiner, B);
    let result = adopt_line(&mut joiner, &forged_n5);
    c.check(
        "N5-suffix-refused",
        result.is_err(),
        format!("adopt of F2's transfer with operation 3 signed under v1: {result:?}"),
    );
    let after = fingerprint(&joiner, B);
    c.check(
        "N5-suffix-nothing",
        after == before,
        format!("dt-carol's F2 after the refusal: {after}; before: {before}"),
    );

    // P1, transferred-suffix path: the genuine transfer is adopted, keeps
    // every signature, and a third replica catching up through the joiner
    // delivers each operation verified.
    let mut joiner = fresh_joiner(&gov);
    let result = adopt_line(&mut joiner, &genuine_b);
    c.check(
        "P1-suffix-adopted",
        result.is_ok() && value(&joiner, B) == value(&alice, B) && !value(&alice, B).is_empty(),
        format!(
            "adopt of the genuine transfer: {result:?}; F2 at dt-carol {:?}, at dt-alice {:?}",
            value(&joiner, B),
            value(&alice, B)
        ),
    );
    let retained: Vec<bool> = joiner
        .r(B)
        .tcsb()
        .outbox()
        .map(|e| v2_verifies(&f2(), e))
        .collect();
    c.check(
        "P1-suffix-retained",
        retained.len() == 5 && retained.iter().all(|v| *v),
        format!(
            "dt-carol's F2 outbox: {} operations, signatures over v2(F2): {retained:?}",
            retained.len()
        ),
    );
    let mut bob = Node::member(BOB, &gov);
    bob.host_log(B, &f2(), true);
    sync_lines(&mut joiner, &mut bob, B);
    let (ok, detail) = p1_holds(&bob, B, &b);
    c.check(
        "P1-suffix-onward",
        ok,
        format!("F2 at dt-bob through dt-carol: {detail}"),
    );
    c.finish();
}

/// AlwaysAdmit unchanged on the transfer path: an ungoverned joiner (no
/// plane, no key) adopts an ungoverned donor's transfer of unsigned
/// operations, as before.
#[test]
fn dt18_u_ungoverned_transfer_unchanged() {
    let mut c = Checks::new("u-transfer");
    let log = LogId::from_bytes_named([0xF3; 16], "f3");
    let mut donor = <Replica<Rec, Tcsb<Reg>> as Bootstrap>::bootstrap_with_log_id(
        "u-donor".to_owned(),
        &["u-donor", "u-joiner"],
        log.clone(),
    );
    for v in [501, 502, 503] {
        if donor.send(Reg(v)).is_err() {
            harness_error("u-transfer", "an ungoverned replica issues");
        }
    }
    if donor.snapshot().outbox().len() != 3
        || donor
            .snapshot()
            .outbox()
            .iter()
            .any(|e| e.signature().is_some())
    {
        harness_error(
            "u-transfer",
            "the donor's suffix must hold three unsigned operations",
        );
    }
    let value_json = serde_json::to_value(&donor.log().inner)
        .unwrap_or_else(|e| harness_error("u-transfer", format!("{e}")));
    let line = transfer_line(&donor.snapshot(), &value_json, &log);
    let (snapshot, payload, _) = read_transfer(&line);
    let inner = serde_json::from_value(payload)
        .unwrap_or_else(|e| harness_error("u-transfer", format!("the log imports: {e}")));
    let mut joiner = <Replica<Rec, Tcsb<Reg>> as Bootstrap>::bootstrap_with_log_id(
        "u-joiner".to_owned(),
        &["u-joiner", "u-donor"],
        log,
    );
    let result = joiner.try_adopt(snapshot, Rec::from_state(inner));
    let donor_value = donor.log().inner.eval(&Read::<Vec<i64>>::new());
    let joiner_value = joiner.log().inner.eval(&Read::<Vec<i64>>::new());
    c.check(
        "U-transfer",
        result.is_ok() && joiner_value == donor_value && joiner.tcsb().outbox_len() == 3,
        format!(
            "the ungoverned joiner's adopt: {result:?}; value {joiner_value:?} (donor {donor_value:?}); outbox {}",
            joiner.tcsb().outbox_len()
        ),
    );
    c.finish();
}

// -----------------------------------------------------------------------------
// N5 and N6 on the event and batch paths: the old domain and other domains
// -----------------------------------------------------------------------------

/// One refused frame at F1, checked under `id`: not delivered, refuted by the
/// receiver's verifier, no hold slot.
fn refused_at_a(c: &mut Checks, id: &str, w: &mut World, line: &str, op: i64) {
    let decoded = read_line(line);
    let message = message_in(&decoded, op);
    let before = delivered_values(&w.bob, A);
    let (_, _, dropped_before) = slots(&w.bob, A);
    dispatch(&mut w.bob, decoded);
    let at_a = authorship_as(&f1(), &side::opened(&message));
    let (ok_slot, detail_slot) = no_slot(&w.bob, A, dropped_before);
    c.check(
        id,
        !has_delivered(&w.bob, A, op) && delivered_values(&w.bob, A) == before && at_a == Authorship::Refuted && ok_slot,
        format!(
            "{op} at dt-bob's F1: delivered {} times; the receiver's verifier {at_a:?}; {detail_slot}",
            times_delivered(&w.bob, A, op)
        ),
    );
}

#[test]
fn dt18_n5_n6_old_and_foreign_domain_signatures() {
    let mut w = world("n5");
    let mut c = Checks::new("n5-n6");

    // N5, event path: dt-alice's F1 operation 6 signed under the v1 preimage.
    let a6 = w.write(A, 106);
    let v1 = v1_envelope(ALICE, a6.event());
    let line = set_event_signature(
        &line_of(&TransportMessage::Event { event: a6.clone() }),
        106,
        &envelope_json(&v1),
    );
    {
        let m = message_in(&read_line(&line), 106);
        let f = fields_of(m.event());
        let key = moirai_governance::PublicKey::from_bytes(v1.author(), "DT.18 oracle")
            .unwrap_or_else(|_| harness_error("n5", "dt-alice's key"));
        if !key.verify(
            &v1_preimage(&f),
            &moirai_governance::key::Signature::from_bytes(v1.bytes()),
        ) || v2_verifies(&f1(), m.event())
        {
            harness_error("n5", "the v1 copy must verify over v1 and not over v2(F1)");
        }
    }
    refused_at_a(&mut c, "N5-event", &mut w, &line, 106);
    event_line(&mut w.bob, &a6);
    let (ok, detail) = p1_holds(&w.bob, A, std::slice::from_ref(&a6));
    c.check("N5-event-genuine", ok, format!("F1 at dt-bob: {detail}"));

    // N5, batch path: dt-alice's answer [7, 8] with 7 signed under v1. Eight
    // waits for seven; the genuine seven then delivers both.
    let a7 = w.write(A, 107);
    let a8 = w.write(A, 108);
    let answer = answer_line(&mut w.alice, &w.bob, A);
    let mut ops = ops_in(&read_line(&answer));
    ops.sort_unstable();
    if ops != [107, 108] {
        harness_error(
            "n5",
            format!("dt-alice's answer must carry 7 and 8: {ops:?}"),
        );
    }
    let v1_7 = envelope_json(&v1_envelope(ALICE, a7.event()));
    let forged = set_event_signature(&answer, 107, &v1_7);
    let before = delivered_values(&w.bob, A);
    let (_, _, dropped_before) = slots(&w.bob, A);
    let decoded = read_line(&forged);
    let m7 = message_in(&decoded, 107);
    dispatch(&mut w.bob, decoded);
    let at_a = authorship_as(&f1(), &side::opened(&m7));
    c.check(
        "N5-batch",
        delivered_values(&w.bob, A) == before && at_a == Authorship::Refuted && w.bob.r(A).tcsb().held_len() == 0,
        format!(
            "F1 at dt-bob after [7 under v1, 8]: delivered {}; the receiver's verifier on 7 {at_a:?}; held {}",
            values(&delivered_values(&w.bob, A)),
            w.bob.r(A).tcsb().held_len()
        ),
    );
    event_line(&mut w.bob, &a7);
    let (ok_p1, detail) = p1_holds(&w.bob, A, &[a7, a8]);
    c.check(
        "N5-batch-then",
        delivered_in_order(&w.bob, A, &before, &[107, 108]) && ok_p1,
        format!(
            "F1 at dt-bob after the genuine 7: delivered {}; {detail}",
            values(&delivered_values(&w.bob, A))
        ),
    );
    let (ok, detail) = no_slot(&w.bob, A, dropped_before);
    c.check("N5-no-slot", ok, format!("F1 at dt-bob: {detail}"));

    // N6: a governance operation's signature, by dt-alice's key, in an
    // event's signature field.
    let a9 = w.write(A, 109);
    let gov_op = SignedGovOp::sign(
        GovOp::Revoke {
            principal: principal(XAVIER),
        },
        w.gov.roster_heads.clone(),
        &key(ALICE),
    );
    let gov_json = serde_json::to_value(&gov_op)
        .unwrap_or_else(|e| harness_error("n6", format!("a governance operation encodes: {e}")));
    let gov_sig: [u8; 64] = {
        use base64::Engine as _;
        let text = gov_json
            .get("signature")
            .and_then(Value::as_str)
            .unwrap_or_else(|| harness_error("n6", "the governance operation's signature field"));
        base64::engine::general_purpose::STANDARD
            .decode(text)
            .ok()
            .and_then(|b| b.try_into().ok())
            .unwrap_or_else(|| harness_error("n6", "sixty-four signature bytes"))
    };
    let gov_envelope = EventSignature::from_parts(*principal(ALICE).as_bytes(), gov_sig);
    let line = set_event_signature(
        &line_of(&TransportMessage::Event { event: a9.clone() }),
        109,
        &envelope_json(&gov_envelope),
    );
    refused_at_a(&mut c, "N6-governance", &mut w, &line, 109);
    event_line(&mut w.bob, &a9);

    // N6: a signature in DT.20's statement domain (a stand-in, DT.20 is not
    // built): dt-alice's key over the statement domain followed by this
    // operation's own v2 fields.
    let a10 = w.write(A, 110);
    let v2 = v2_preimage(f1().as_str(), &fields_of(a10.event()));
    let mut statement = TRANSFER_DOMAIN.to_vec();
    statement.extend_from_slice(&v2[MODEL_V2_DOMAIN.len()..]);
    let line = set_event_signature(
        &line_of(&TransportMessage::Event { event: a10.clone() }),
        110,
        &envelope_json(&envelope(ALICE, &statement)),
    );
    refused_at_a(&mut c, "N6-statement", &mut w, &line, 110);
    event_line(&mut w.bob, &a10);
    let a11 = w.write(A, 111);
    event_line(&mut w.bob, &a11);
    let (ok, detail) = p1_holds(&w.bob, A, &[a9, a10, a11]);
    c.check("N6-genuine", ok, format!("F1 at dt-bob: {detail}"));
    c.finish();
}

// -----------------------------------------------------------------------------
// N7b and N7c
// -----------------------------------------------------------------------------

/// dt-alice's sixth F1 operation as an F2 event line (the relay's edit).
fn readdressed_line(a6: &EventMessage<Reg>) -> String {
    retarget(
        &line_of(&TransportMessage::Event { event: a6.clone() }),
        &f1(),
        &f2(),
    )
}

#[test]
fn dt18_n7b_inverse_arrival_order() {
    let mut w = world("n7b");
    let mut c = Checks::new("n7b");
    let a6 = w.write(A, 106);
    let b6 = w.write(B, 156);
    let b7 = w.write(B, 157);
    let before = delivered_values(&w.bob, B);
    let (_, _, dropped_before) = slots(&w.bob, B);
    event_line(&mut w.bob, &b6);
    dispatch(&mut w.bob, read_line(&readdressed_line(&a6)));
    event_line(&mut w.bob, &b7);
    let (ok_p1, detail) = p1_holds(&w.bob, B, &[b6, b7]);
    c.check(
        "N7b",
        delivered_in_order(&w.bob, B, &before, &[156, 157]) && !has_delivered(&w.bob, B, 106) && ok_p1,
        format!(
            "F2 at dt-bob after genuine 6, the refuted copy of 6, genuine 7: delivered {}; {detail}",
            values(&delivered_values(&w.bob, B))
        ),
    );
    let (ok, detail) = no_slot(&w.bob, B, dropped_before);
    c.check("N7b-no-slot", ok, format!("F2 at dt-bob: {detail}"));
    c.finish();
}

#[test]
fn dt18_n7c_batch_variant() {
    let mut cases = Vec::new();
    for forged_first in [true, false] {
        let name = if forged_first { "n7c" } else { "n7c-reverse" };
        let mut w = world(name);
        let mut c = Checks::new(name);
        let _a6 = w.write(A, 106);
        let b6 = w.write(B, 156);
        let b7 = w.write(B, 157);
        // dt-alice's genuine answers: F2 [6, 7] and F1 [6].
        let b_line = answer_line(&mut w.alice, &w.bob, B);
        let a_line = answer_line(&mut w.alice, &w.bob, A);
        let a6_json = event_json(&a_line, 106);
        let b6_json = event_json(&b_line, 156);
        let keys = ["id", "lamport", "version", "gref"];
        if resolver_json(&a_line) != resolver_json(&b_line)
            || fields_json(&a6_json, &keys) != fields_json(&b6_json, &keys)
        {
            harness_error(
                name,
                "F1's 6 must have F2's 6's identity, clock and cut in one resolver",
            );
        }
        // One frame: the refuted copy of 6 (F1's 6 in F2's frame) and genuine
        // 7; the other: genuine 6 alone.
        let mixed = swap_event(&b_line, 156, &a6_json);
        let alone = drop_event(&b_line, 157);
        let mut mixed_ops = ops_in(&read_line(&mixed));
        mixed_ops.sort_unstable();
        if mixed_ops != [106, 157] || ops_in(&read_line(&alone)) != [156] {
            harness_error(name, "the two frames must carry [106, 157] and [156]");
        }
        let before = delivered_values(&w.bob, B);
        let (_, _, dropped_before) = slots(&w.bob, B);
        let order = if forged_first {
            [&mixed, &alone]
        } else {
            [&alone, &mixed]
        };
        for line in order {
            dispatch(&mut w.bob, read_line(line));
        }
        let (ok_p1, detail) = p1_holds(&w.bob, B, &[b6, b7]);
        c.check(
            &format!("{}", name.to_uppercase()),
            delivered_in_order(&w.bob, B, &before, &[156, 157])
                && !has_delivered(&w.bob, B, 106)
                && ok_p1,
            format!(
                "F2 at dt-bob after {}: delivered {}; {detail}",
                if forged_first {
                    "[refuted 6, 7] then [6]"
                } else {
                    "[6] then [refuted 6, 7]"
                },
                values(&delivered_values(&w.bob, B))
            ),
        );
        let (ok, detail) = no_slot(&w.bob, B, dropped_before);
        c.check(
            &format!("{}-no-slot", name.to_uppercase()),
            ok,
            format!("F2 at dt-bob: {detail}"),
        );
        cases.push(c);
    }
    let failed: Vec<bool> = cases.iter().map(|c| !c.verdict()).collect();
    if failed.iter().any(|f| *f) {
        panic!("DT.18 n7c cases failed");
    }
}
