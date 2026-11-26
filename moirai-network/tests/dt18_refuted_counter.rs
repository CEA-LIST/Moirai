//! DT.18 oracle, N1's "a `refuted` counter for B grows" (vault
//! `spec/items/DT.18.md`; note 28 section 2.5), on the event, sync-pull and
//! batch paths and for the old and foreign domains. In process (L2), crypto
//! build, every frame a transport line (`dt18_lines`).
//!
//! The counter is the registered seam `Replica::refuted_refusals() -> u64`:
//! how many operations a log refused because their model signature is
//! refuted under its own log id. It is read here and nowhere else, so that
//! `dt18_destination.rs` compiles before the seam exists. Every refused
//! operation below is new at the receiver (no copy of its origin and
//! sequence was delivered there), so its count does not depend on the order
//! in which a receiver checks duplicates and signatures.
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-network --test dt18_refuted_counter -- --test-threads=1 --show-output
//! ```

mod dt18_lines;
// DT.164a5b: the port design's shim (section 2.4), S8; `dt18_lines` reads it as `super::side`.
#[path = "dt164/side.rs"]
mod side;

use dt18_lines::*;
use moirai_governance::{GovOp, SignedGovOp};
use moirai_network::transport::TransportMessage;
use moirai_network::message::EventMessage;
use moirai_protocol::{governance::signature::EventSignature, replica::IsReplica};
use serde_json::Value;

/// dt-bob's refuted refusals in F1 and in F2.
fn counts(w: &World) -> (u64, u64) {
    (w.bob.r(A).refuted_refusals(), w.bob.r(B).refuted_refusals())
}

fn step(c: &mut Checks, id: &str, w: &World, before: (u64, u64), want: (u64, u64), what: &str) {
    let after = counts(w);
    let grew = (after.0.checked_sub(before.0), after.1.checked_sub(before.1));
    c.check(
        id,
        grew == (Some(want.0), Some(want.1)),
        format!(
            "{what}: dt-bob's refuted refusals F1 {} -> {}, F2 {} -> {} (expected +{}, +{})",
            before.0, after.0, before.1, after.1, want.0, want.1
        ),
    );
}

/// `message`'s event line with its signature field replaced.
fn resigned(message: &EventMessage<Reg>, signature: &EventSignature) -> String {
    set_event_signature(
        &line_of(&TransportMessage::Event {
            event: message.clone(),
        }),
        message.event().op().0,
        &envelope_json(signature),
    )
}

#[test]
fn dt18_refuted_counter_by_path() {
    let mut w = world("counter");
    let mut c = Checks::new("counter");
    c.check(
        "RC-0-genuine",
        counts(&w) == (0, 0),
        format!("after ten genuine deliveries: {:?}", counts(&w)),
    );

    // Event path (N1): dt-alice's F1 operation 6 re-addressed to F2, which
    // holds her 1 to 5 there.
    let a6 = w.write(A, 106);
    let before = counts(&w);
    let line = retarget(
        &line_of(&TransportMessage::Event { event: a6.clone() }),
        &f1(),
        &f2(),
    );
    dispatch(&mut w.bob, read_line(&line));
    step(
        &mut c,
        "RC-1-event",
        &w,
        before,
        (0, 1),
        "F1's 6 re-addressed to F2",
    );

    // Genuine traffic is never counted: F2's 6 and 7, F1's 6.
    let b6 = w.write(B, 156);
    let b7 = w.write(B, 157);
    let before = counts(&w);
    event_line(&mut w.bob, &b6);
    event_line(&mut w.bob, &b7);
    event_line(&mut w.bob, &a6);
    step(
        &mut c,
        "RC-2-genuine",
        &w,
        before,
        (0, 0),
        "F2's 6 and 7, F1's 6, genuine",
    );

    // Sync-pull path (N3): dt-bob's F2 request (naming dt-alice's 7) read as
    // an F1 request, answered from F1 with her 8 and 9, stamped F2.
    let a7 = w.write(A, 107);
    let a8 = w.write(A, 108);
    let a9 = w.write(A, 109);
    let request = line_of(&TransportMessage::SyncRequest {
        since: side::since_envelope(&w.bob.r(B).since(), w.bob.log_id(B)),
    });
    let TransportMessage::SyncRequest { since } = read_line(&retarget(&request, &f2(), &f1()))
    else {
        harness_error(
            "counter",
            "the retargeted request decodes as a sync request",
        );
    };
    let answer = line_of(&TransportMessage::Batch {
        batch: side::batch_envelope(&w.alice.r_mut(A).pull(side::opened_since(&since)), w.alice.log_id(A)),
    });
    let decoded = read_line(&retarget(&answer, &f1(), &f2()));
    let mut ops = ops_in(&decoded);
    ops.sort_unstable();
    if ops != [108, 109] {
        harness_error(
            "counter",
            format!("the answer must carry F1's 8 and 9: {ops:?}"),
        );
    }
    let before = counts(&w);
    dispatch(&mut w.bob, decoded);
    step(
        &mut c,
        "RC-3-sync-pull",
        &w,
        before,
        (0, 2),
        "F1's 8 and 9 stamped F2",
    );

    // Batch path (N2): dt-alice's genuine F2 answer [8, 9, 10] with F1's 10 in
    // place of F2's.
    let _b: Vec<EventMessage<Reg>> = (158..=160).map(|v| w.write(B, v)).collect();
    let a10 = w.write(A, 110);
    for m in [&a7, &a8, &a9] {
        event_line(&mut w.bob, m);
    }
    let b_line = answer_line(&mut w.alice, &w.bob, B);
    let a_line = answer_line(&mut w.alice, &w.bob, A);
    if ops_in(&read_line(&a_line)) != [110] {
        harness_error("counter", "dt-alice's F1 answer must carry her 10 alone");
    }
    let forged = swap_event(&b_line, 160, &event_json(&a_line, 110));
    let before = counts(&w);
    dispatch(&mut w.bob, read_line(&forged));
    step(
        &mut c,
        "RC-4-batch",
        &w,
        before,
        (0, 1),
        "F2's frame [8, 9, F1's 10]",
    );
    c.report(
        "RC-4-genuine",
        format!(
            "F2's genuine 8 and 9 beside the refused member: delivered {} and {} times",
            times_delivered(&w.bob, B, 158),
            times_delivered(&w.bob, B, 159)
        ),
    );

    // N5 and N6 at F1, each on dt-alice's new operation 11.
    event_line(&mut w.bob, &a10);
    let a11 = w.write(A, 111);
    let before = counts(&w);
    dispatch(
        &mut w.bob,
        read_line(&resigned(&a11, &v1_envelope(ALICE, a11.event()))),
    );
    step(&mut c, "RC-5-v1", &w, before, (1, 0), "F1's 11 under v1");

    let v2 = v2_preimage(f1().as_str(), &fields_of(a11.event()));
    let mut statement = TRANSFER_DOMAIN.to_vec();
    statement.extend_from_slice(&v2[MODEL_V2_DOMAIN.len()..]);
    let before = counts(&w);
    dispatch(
        &mut w.bob,
        read_line(&resigned(&a11, &envelope(ALICE, &statement))),
    );
    step(
        &mut c,
        "RC-6-statement",
        &w,
        before,
        (1, 0),
        "F1's 11 under the statement domain",
    );

    let gov_op = SignedGovOp::sign(
        GovOp::Revoke {
            principal: principal(XAVIER),
        },
        w.gov.roster_heads.clone(),
        &key(ALICE),
    );
    let gov_sig: [u8; 64] = {
        use base64::Engine as _;
        let json = serde_json::to_value(&gov_op).unwrap_or_else(|e| {
            harness_error("counter", format!("a governance operation encodes: {e}"))
        });
        let text = json
            .get("signature")
            .and_then(Value::as_str)
            .unwrap_or_else(|| {
                harness_error("counter", "the governance operation's signature field")
            })
            .to_owned();
        base64::engine::general_purpose::STANDARD
            .decode(text)
            .ok()
            .and_then(|b| b.try_into().ok())
            .unwrap_or_else(|| harness_error("counter", "sixty-four signature bytes"))
    };
    let before = counts(&w);
    dispatch(
        &mut w.bob,
        read_line(&resigned(
            &a11,
            &EventSignature::from_parts(*principal(ALICE).as_bytes(), gov_sig),
        )),
    );
    step(
        &mut c,
        "RC-6-governance",
        &w,
        before,
        (1, 0),
        "F1's 11 under a governance signature",
    );

    let before = counts(&w);
    event_line(&mut w.bob, &a11);
    step(
        &mut c,
        "RC-7-genuine-after",
        &w,
        before,
        (0, 0),
        "F1's genuine 11",
    );
    c.check(
        "RC-7-delivered",
        times_delivered(&w.bob, A, 111) == 1,
        format!(
            "F1's 11 at dt-bob: delivered {} times",
            times_delivered(&w.bob, A, 111)
        ),
    );
    c.finish();
}
