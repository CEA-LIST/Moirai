//! DT.13 oracle, clauses 1 to 4 and the DT.18 hand-over: one plane per node
//! gates every hosted log, governance frames through `absorb_governance` and
//! `serve_governance` ported from `eab1c73`, batches issued under the plane's
//! gref, one revocation fencing two hosted models, and DT.18's event and
//! transfer paths through the node's own handler (vault
//! `spec/items/DT.13.md`). In process (L2), crypto build: every node is a
//! `GenericNode`, every frame a line handed to `handle_transport_message`.
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-network --test dt13_node -- --test-threads=1 --show-output
//! ```
//!
//! Amended by DT.20 (vault `spec/items/DT.20.md`, section 5, P-DT20), in the
//! DT.18 hand-over only: dt-carol asks for F2 through her own node and adopts
//! only the answer to that request (note 28 section 3.3); dt-alice opens F1
//! and F2 with their install operations before the scenario; and the check
//! H4-fallback ("exactly one SyncRequest to dt-alice" after the refused
//! transfer) is replaced by H4-waits ("no frame but a governance fetch
//! written"), because note 28
//! section 3.6, accepted by Cam (O6), has a refused transfer wait for the
//! retry timer instead of falling back. H4-genuine is now dt-carol's own
//! adoption of the genuine answer after the refusal, which also shows that the
//! refusal left her request outstanding. Clauses 1 to 4 do not change.

mod dt20_common;

use dt20_common::*;
use moirai_network::message::EventMessage;
use moirai_protocol::governance::hash::Hash;

/// The bound `absorb_governance` puts on one governance frame
/// (`MAX_GOVERNANCE_BATCH`, `transport.rs:53@eab1c73`).
const MAX_GOVERNANCE_BATCH: usize = 256;

fn heads_of(event: &EventMessage<Reg>) -> Vec<Hash> {
    sorted_heads(event.event().gref().heads())
}

// -----------------------------------------------------------------------------
// Clause 1: one plane per node gates every hosted log; one governance frame
// moves every hosted log's gate with one apply
// -----------------------------------------------------------------------------

#[test]
fn dt13_c1_one_frame_moves_every_hosted_log() {
    let gov = roster(&[ALICE, BOB]);
    let logs = [f1(), f2(), f3()];
    let mut c = Checks::new("c1");

    let mut alice = Peer::governed(ALICE, &gov, &f1(), &[]);
    alice.host(&f2());
    alice.host(&f3());
    let mut jo = Peer::governed(JO, &gov, &f1(), &[]);
    jo.host(&f2());
    jo.host(&f3());
    alice.apply(&[&gov.invite_jo]);
    jo.apply(&[&gov.invite_jo]);

    // dt-alice's markers, written after her invitation apply, reach dt-jo:
    // his readiness witness in each log (DT.40).
    for (i, log) in logs.iter().enumerate() {
        let result = alice.write(log, &[101 + i as i64]);
        if !applied(&result) {
            harness_error(
                "c1",
                format!("dt-alice's marker on {}: {}", lname(log), describe(&result)),
            );
        }
    }
    let markers = alice.take();
    jo.hand(&alice.id, &markers);
    for (i, log) in logs.iter().enumerate() {
        c.check(
            &format!("C1-0-marker-{}", lname(log)),
            jo.once_proven(log, 101 + i as i64, ALICE),
            format!(
                "dt-jo delivers dt-alice's marker on {}, signed: {:?}",
                lname(log),
                jo.delivery(log, 101 + i as i64).map(|d| d.authorship)
            ),
        );
    }

    // JO-EARLY in each log, before Approve(jo): held at dt-alice.
    for (i, log) in logs.iter().enumerate() {
        let result = jo.write(log, &[901 + i as i64]);
        c.check(
            &format!("C1-0-issued-{}", lname(log)),
            applied(&result),
            format!(
                "dt-jo issues JO-EARLY on {}: {}",
                lname(log),
                describe(&result)
            ),
        );
    }
    let early = jo.take();
    alice.hand(&jo.id, &early);
    for (i, log) in logs.iter().enumerate() {
        let v = 901 + i as i64;
        c.check(
            &format!("C1-1-held-{}", lname(log)),
            alice.times(log, v) == 0 && alice.held(log) == 1,
            format!(
                "{}: JO-EARLY delivered {} times, held {}",
                lname(log),
                alice.times(log, v),
                alice.held(log)
            ),
        );
    }

    // One governance frame, from dt-bob's peer id, carrying Approve(jo).
    let plane = alice.plane().clone();
    let applied_before = plane.applied();
    c.check(
        "C1-2-not-yet",
        plane.read().get(gov.approve_jo.hash()).is_none(),
        "dt-alice's plane does not hold Approve(jo) before the frame",
    );
    let offered = alice.offer(&pid(BOB), &gov_line(&gov.approve_jo));
    c.check(
        "C1-3-frame-decodes",
        offered.is_ok(),
        format!("the Governance line is a frame of this wire: {offered:?}"),
    );
    c.check(
        "C1-4-one-apply",
        plane.applied() == applied_before + 1 && plane.read().get(gov.approve_jo.hash()).is_some(),
        format!(
            "the plane handed to dt-alice's node applied {} operation(s) for one frame and holds Approve(jo): {}",
            plane.applied() - applied_before,
            plane.read().get(gov.approve_jo.hash()).is_some()
        ),
    );
    for (i, log) in logs.iter().enumerate() {
        let v = 901 + i as i64;
        c.check(
            &format!("C1-5-released-{}", lname(log)),
            alice.once_proven(log, v, JO) && alice.held(log) == 0,
            format!(
                "{} in the same handler call: JO-EARLY delivered {} times ({:?}), held {}",
                lname(log),
                alice.times(log, v),
                alice.delivery(log, v).map(|d| d.authorship),
                alice.held(log)
            ),
        );
    }

    // A log hosted after the frame reads the same plane: dt-jo's write there
    // is delivered at once.
    alice.host(&f4());
    jo.host(&f4());
    jo.apply(&[&gov.approve_jo]);
    let result = alice.write(&f4(), &[104]);
    if !applied(&result) {
        harness_error(
            "c1",
            format!("dt-alice's marker on F4: {}", describe(&result)),
        );
    }
    let marker = alice.take();
    jo.hand(&alice.id, &marker);
    let result = jo.write(&f4(), &[904]);
    c.check(
        "C1-6-later-issued",
        applied(&result),
        format!("dt-jo issues on F4: {}", describe(&result)),
    );
    let late = jo.take();
    alice.hand(&jo.id, &late);
    c.check(
        "C1-7-later-log",
        alice.once_proven(&f4(), 904, JO) && alice.held(&f4()) == 0,
        format!(
            "F4, hosted after the frame: dt-jo's write delivered {} times, held {}",
            alice.times(&f4(), 904),
            alice.held(&f4())
        ),
    );
    c.finish();
}

// -----------------------------------------------------------------------------
// Clause 2: an unknown cut asks the sender once; delivery on the response;
// absorb_governance and serve_governance as at eab1c73
// -----------------------------------------------------------------------------

#[test]
fn dt13_c2_unknown_cut_asks_the_sender_and_delivers_on_the_response() {
    let gov = roster(&[ALICE, BOB]);
    let mut c = Checks::new("c2");
    let mut alice = Peer::governed(ALICE, &gov, &f1(), &[]);
    alice.host(&f2());
    let mut bob = Peer::governed(BOB, &gov, &f1(), &[]);
    bob.host(&f2());

    // dt-bob applies Invite(carol), which dt-alice lacks, and writes on F2.
    bob.apply(&[&gov.invite_carol]);
    let result = bob.write(&f2(), &[201]);
    if !applied(&result) {
        harness_error("c2", format!("dt-bob's write: {}", describe(&result)));
    }
    let frame = bob.take();
    let events = events_in(&frame);
    c.check(
        "C2-0-declares",
        events.len() == 1 && events[0].event().gref().contains(gov.invite_carol.hash()),
        format!(
            "dt-bob's frame declares a cut naming Invite(carol): {:?}",
            events
                .iter()
                .map(|e| short_heads(e.event().gref().heads()))
                .collect::<Vec<_>>()
        ),
    );
    alice.take();
    alice.hand(&bob.id, &frame);
    c.check(
        "C2-1-held",
        alice.times(&f2(), 201) == 0 && alice.held(&f2()) == 1,
        format!(
            "dt-alice: 201 delivered {} times, held {}",
            alice.times(&f2(), 201),
            alice.held(&f2())
        ),
    );
    let asked = alice.take();
    let requests = frames_of(&asked, "GovernanceRequest");
    let want = hashes_json(&[*gov.invite_carol.hash()]);
    c.check(
        "C2-2-one-request",
        requests.len() == 1
            && requests[0].to.as_deref() == Some(bob.id.as_str())
            && requests[0].json().get("missing") == Some(&want),
        format!(
            "dt-alice wrote {} GovernanceRequest frame(s): {:?}",
            requests.len(),
            requests
                .iter()
                .map(|r| (r.to.as_deref().map(short), r.json().get("missing").cloned()))
                .collect::<Vec<_>>()
        ),
    );

    // dt-bob serves the request out of his plane.
    bob.take();
    bob.hand(&alice.id, &asked);
    let served = bob.take();
    let responses = frames_of(&served, "GovernanceResponse");
    let want_ops = ops_json(std::slice::from_ref(&gov.invite_carol));
    c.check(
        "C2-3-served",
        responses.len() == 1
            && responses[0].to.as_deref() == Some(alice.id.as_str())
            && responses[0].json().get("ops") == Some(&want_ops),
        format!(
            "dt-bob wrote {} GovernanceResponse frame(s), addressed {:?}, carrying the operation asked for: {}",
            responses.len(),
            responses.iter().map(|r| r.to.as_deref().map(short)).collect::<Vec<_>>(),
            responses.first().is_some_and(|r| r.json().get("ops") == Some(&want_ops))
        ),
    );
    alice.hand(&bob.id, &served);
    c.check(
        "C2-4-delivered",
        alice.once_proven(&f2(), 201, BOB)
            && alice.held(&f2()) == 0
            && alice.plane().read().get(gov.invite_carol.hash()).is_some(),
        format!(
            "on the response: 201 delivered {} times, held {}, plane holds Invite(carol): {}",
            alice.times(&f2(), 201),
            alice.held(&f2()),
            alice.plane().read().get(gov.invite_carol.hash()).is_some()
        ),
    );
    let after = alice.take();
    c.check(
        "C2-5-nothing-more",
        frames_of(&after, "GovernanceRequest").is_empty(),
        format!("dt-alice asked for nothing more: {} frame(s)", after.len()),
    );

    // A cut dt-alice holds costs no round trip.
    let result = bob.write(&f2(), &[202]);
    if !applied(&result) {
        harness_error(
            "c2",
            format!("dt-bob's second write: {}", describe(&result)),
        );
    }
    let frame = bob.take();
    alice.hand(&bob.id, &frame);
    let after = alice.take();
    c.check(
        "C2-6-resolvable",
        alice.once_proven(&f2(), 202, BOB) && frames_of(&after, "GovernanceRequest").is_empty(),
        format!(
            "202 under a held cut: delivered {} times, {} request(s)",
            alice.times(&f2(), 202),
            frames_of(&after, "GovernanceRequest").len()
        ),
    );

    // A batch frame under another unknown cut: one request, the hash once.
    bob.apply(&[&gov.invite_jo]);
    let result = bob.write(&f1(), &[203, 204]);
    if !applied(&result) {
        harness_error("c2", format!("dt-bob's batch: {}", describe(&result)));
    }
    let frame = bob.take();
    if frames_of(&frame, "Batch").len() != 1 {
        harness_error("c2", "a two-operation batch goes out as one Batch frame");
    }
    alice.hand(&bob.id, &frame);
    let asked = alice.take();
    let requests = frames_of(&asked, "GovernanceRequest");
    let want = hashes_json(&[*gov.invite_jo.hash()]);
    c.check(
        "C2-7-batch-one-request",
        requests.len() == 1
            && requests[0].to.as_deref() == Some(bob.id.as_str())
            && requests[0].json().get("missing") == Some(&want),
        format!(
            "for one batch frame: {} request(s), naming {:?}",
            requests.len(),
            requests
                .iter()
                .map(|r| r.json().get("missing").cloned())
                .collect::<Vec<_>>()
        ),
    );
    bob.hand(&alice.id, &asked);
    let served = bob.take();
    alice.hand(&bob.id, &served);
    c.check(
        "C2-8-batch-delivered",
        alice.delivered_values(&f1()) == vec![203, 204]
            && alice.once_proven(&f1(), 203, BOB)
            && alice.once_proven(&f1(), 204, BOB),
        format!("F1 at dt-alice: {:?}", alice.delivered_values(&f1())),
    );
    c.finish();
}

/// `eab1c73`'s three other observable rules of the two paths: a holder answers
/// with what it holds and is silent about the rest; a response whose
/// predecessors are missing is parked and the rest is asked of its sender; a
/// frame above the bound is refused before anything is verified.
#[test]
fn dt13_c2_serve_park_and_bound_as_at_eab1c73() {
    let gov = roster(&[ALICE, BOB]);
    let mut c = Checks::new("c2-ported");

    // serve_governance: what is held, and silence for what is not.
    let mut bob = Peer::governed(BOB, &gov, &f1(), &[]);
    bob.apply(&[&gov.invite_carol]);
    let unknown = *gov.approve_jo.hash();
    bob.take();
    let offered = bob.offer(
        &pid(ALICE),
        &gov_request_line(&[*gov.invite_carol.hash(), unknown]),
    );
    let served = bob.take();
    let responses = frames_of(&served, "GovernanceResponse");
    c.check(
        "C2P-1-held-only",
        offered.is_ok()
            && responses.len() == 1
            && responses[0].to.as_deref() == Some(pid(ALICE).as_str())
            && responses[0].json().get("ops")
                == Some(&ops_json(std::slice::from_ref(&gov.invite_carol))),
        format!(
            "a request for one held and one unknown hash ({offered:?}): {} response(s), {:?}",
            responses.len(),
            responses
                .iter()
                .map(|r| r
                    .json()
                    .get("ops")
                    .map(|o| o.as_array().map_or(0, Vec::len)))
                .collect::<Vec<_>>()
        ),
    );
    let offered = bob.offer(&pid(ALICE), &gov_request_line(&[unknown]));
    let served = bob.take();
    c.check(
        "C2P-2-silence",
        offered.is_ok() && served.is_empty(),
        format!(
            "a request for an unknown hash alone ({offered:?}): {} frame(s)",
            served.len()
        ),
    );

    // absorb_governance: an operation whose predecessor is missing is parked,
    // and the predecessor is asked of the frame's sender.
    let mut alice = Peer::governed(ALICE, &gov, &f1(), &[]);
    let plane = alice.plane().clone();
    let applied_before = plane.applied();
    alice.take();
    let offered = alice.offer(
        &pid(BOB),
        &gov_response_line(std::slice::from_ref(&gov.approve_jo)),
    );
    let asked = alice.take();
    let requests = frames_of(&asked, "GovernanceRequest");
    c.check(
        "C2P-3-parked",
        offered.is_ok() && plane.pending() == 1 && plane.applied() == applied_before,
        format!(
            "Approve(jo) without Invite(jo) ({offered:?}): {} parked, {} applied",
            plane.pending(),
            plane.applied() - applied_before
        ),
    );
    c.check(
        "C2P-4-asks-the-rest",
        requests.len() == 1
            && requests[0].to.as_deref() == Some(pid(BOB).as_str())
            && requests[0].json().get("missing") == Some(&hashes_json(&[*gov.invite_jo.hash()])),
        format!(
            "{} request(s) for the missing predecessor: {:?}",
            requests.len(),
            requests
                .iter()
                .map(|r| (r.to.as_deref().map(short), r.json().get("missing").cloned()))
                .collect::<Vec<_>>()
        ),
    );
    let offered = alice.offer(
        &pid(BOB),
        &gov_response_line(std::slice::from_ref(&gov.invite_jo)),
    );
    c.check(
        "C2P-5-healed",
        offered.is_ok()
            && plane.pending() == 0
            && plane.read().get(gov.approve_jo.hash()).is_some()
            && plane.read().get(gov.invite_jo.hash()).is_some(),
        format!(
            "the predecessor arrives ({offered:?}): {} parked, both applied: {}",
            plane.pending(),
            plane.read().get(gov.approve_jo.hash()).is_some()
        ),
    );

    // The bound: MAX_GOVERNANCE_BATCH + 1 operations in one frame.
    let mut carol = Peer::governed(CAROL, &gov, &f1(), &[]);
    let plane = carol.plane().clone();
    let applied_before = plane.applied();
    let oversized = vec![gov.invite_carol.clone(); MAX_GOVERNANCE_BATCH + 1];
    let offered = carol.offer(&pid(BOB), &gov_response_line(&oversized));
    c.check(
        "C2P-6-bound",
        offered.is_ok()
            && plane.applied() == applied_before
            && plane.pending() == 0
            && plane.read().get(gov.invite_carol.hash()).is_none(),
        format!(
            "{} operations in one frame ({offered:?}): applied {}, parked {}",
            MAX_GOVERNANCE_BATCH + 1,
            plane.applied() - applied_before,
            plane.pending()
        ),
    );
    let at_bound = vec![gov.invite_carol.clone(); MAX_GOVERNANCE_BATCH];
    let offered = carol.offer(&pid(BOB), &gov_response_line(&at_bound));
    c.check(
        "C2P-7-at-bound",
        offered.is_ok() && plane.read().get(gov.invite_carol.hash()).is_some(),
        format!(
            "{} operations in one frame ({offered:?}): applied: {}",
            MAX_GOVERNANCE_BATCH,
            plane.read().get(gov.invite_carol.hash()).is_some()
        ),
    );
    c.finish();
}

// -----------------------------------------------------------------------------
// Clause 3: a batch issued for a governed log carries the plane's gref
// -----------------------------------------------------------------------------

#[test]
fn dt13_c3_batches_are_issued_under_the_planes_gref() {
    let gov = roster(&[ALICE, BOB]);
    let mut c = Checks::new("c3");
    let mut alice = Peer::governed(ALICE, &gov, &f1(), &[]);
    alice.host(&f2());
    let mut bob = Peer::governed(BOB, &gov, &f1(), &[]);
    bob.host(&f2());
    for peer in [&mut alice, &mut bob] {
        peer.apply(&[&gov.invite_carol]);
    }
    let heads = sorted_heads(alice.plane().gref().heads());
    if heads.is_empty() || heads == sorted_heads(&gov.roster_heads) {
        harness_error("c3", "the plane's heads must have moved past the roster");
    }

    let result = alice.write(&f2(), &[301, 302, 303]);
    c.check("C3-0-applied", applied(&result), describe(&result));
    let frame = alice.take();
    let events = events_in(&frame);
    c.check(
        "C3-1-one-batch-frame",
        frames_of(&frame, "Batch").len() == 1 && events.len() == 3,
        format!("{} frame(s), {} event(s)", frame.len(), events.len()),
    );
    c.check(
        "C3-2-gref",
        events.len() == 3 && events.iter().all(|e| heads_of(e) == heads),
        format!(
            "plane heads {}; declared {:?}",
            short_heads(&heads),
            events
                .iter()
                .map(|e| short_heads(e.event().gref().heads()))
                .collect::<Vec<_>>()
        ),
    );
    c.check(
        "C3-3-signed",
        events.iter().all(|e| e.event().signature().is_some()),
        "every event of the batch carries a signature",
    );
    c.report(
        "C3-predecessors",
        format!(
            "{:?}",
            events
                .iter()
                .map(|e| e.event().predecessors().len())
                .collect::<Vec<_>>()
        ),
    );
    bob.hand(&alice.id, &frame);

    // One operation: an event frame, same cut.
    let result = alice.write(&f1(), &[304]);
    c.check("C3-4-single-applied", applied(&result), describe(&result));
    let frame = alice.take();
    let single = events_in(&frame);
    c.check(
        "C3-5-single-gref",
        frames_of(&frame, "Event").len() == 1 && single.len() == 1 && heads_of(&single[0]) == heads,
        format!(
            "{} frame(s); declared {:?}",
            frame.len(),
            single
                .iter()
                .map(|e| short_heads(e.event().gref().heads()))
                .collect::<Vec<_>>()
        ),
    );
    bob.hand(&alice.id, &frame);

    // The cut moves with the plane.
    for peer in [&mut alice, &mut bob] {
        peer.apply(&[&gov.invite_jo]);
    }
    let moved = sorted_heads(alice.plane().gref().heads());
    let result = alice.write(&f2(), &[305, 306]);
    c.check("C3-6-later-applied", applied(&result), describe(&result));
    let frame = alice.take();
    let later = events_in(&frame);
    c.check(
        "C3-7-moves",
        moved != heads && later.len() == 2 && later.iter().all(|e| heads_of(e) == moved),
        format!(
            "plane heads now {}; declared {:?}",
            short_heads(&moved),
            later
                .iter()
                .map(|e| short_heads(e.event().gref().heads()))
                .collect::<Vec<_>>()
        ),
    );
    bob.hand(&alice.id, &frame);
    c.check(
        "C3-8-received",
        bob.delivered_values(&f2()) == vec![301, 302, 303, 305, 306]
            && bob.delivered_values(&f1()) == vec![304]
            && [301, 302, 303, 305, 306]
                .iter()
                .all(|v| bob.once_proven(&f2(), *v, ALICE))
            && bob.once_proven(&f1(), 304, ALICE),
        format!(
            "dt-bob delivered F2 {:?}, F1 {:?}",
            bob.delivered_values(&f2()),
            bob.delivered_values(&f1())
        ),
    );

    // Reported, not judged: the single-operation route (`apply_op_to`).
    let r = alice.node.apply_op_to(&f1().net(), Reg(307));
    let frame = alice.take();
    let route = events_in(&frame);
    c.report(
        "C3-apply-op-to",
        format!(
            "success {}; declared {:?}; plane heads {}",
            r.success,
            route
                .iter()
                .map(|e| short_heads(e.event().gref().heads()))
                .collect::<Vec<_>>(),
            short_heads(&moved)
        ),
    );
    c.finish();
}

// -----------------------------------------------------------------------------
// Clause 4: one revocation fences two hosted models
// -----------------------------------------------------------------------------

#[test]
fn dt13_c4_one_revocation_fences_two_models() {
    let gov = roster(&[ALICE, BOB]);
    let mut c = Checks::new("c4");
    let mut alice = Peer::governed(ALICE, &gov, &f1(), &[]);
    alice.host(&f2());
    let mut bob = Peer::governed(BOB, &gov, &f1(), &[]);
    bob.host(&f2());

    // Before the revocation dt-bob's writes are delivered in both models.
    for (log, v) in [(f1(), 401), (f2(), 451)] {
        let result = bob.write(&log, &[v]);
        if !applied(&result) {
            harness_error(
                "c4",
                format!("dt-bob's write on {}: {}", lname(&log), describe(&result)),
            );
        }
    }
    let before = bob.take();
    alice.hand(&bob.id, &before);
    c.check(
        "C4-0-before",
        alice.once_proven(&f1(), 401, BOB) && alice.once_proven(&f2(), 451, BOB),
        format!(
            "before: F1 {:?}, F2 {:?}",
            alice.delivered_values(&f1()),
            alice.delivered_values(&f2())
        ),
    );

    // One frame carrying Revoke(bob), signed by the operator.
    let revoke = revoke_op(BOB, &gov.roster_heads);
    let plane = alice.plane().clone();
    let applied_before = plane.applied();
    let fences_before = plane.fence_log().len();
    let offered = alice.offer(&pid(CAROL), &gov_line(&revoke));
    c.check(
        "C4-1-one-apply",
        offered.is_ok() && plane.applied() == applied_before + 1,
        format!(
            "one Revoke(bob) frame ({offered:?}): {} apply",
            plane.applied() - applied_before
        ),
    );

    // dt-bob, who has not applied it, writes on both models: concurrent with
    // the revocation.
    for (log, v) in [(f1(), 402), (f2(), 452)] {
        let result = bob.write(&log, &[v]);
        if !applied(&result) {
            harness_error(
                "c4",
                format!(
                    "dt-bob's concurrent write on {}: {}",
                    lname(&log),
                    describe(&result)
                ),
            );
        }
    }
    let concurrent = bob.take();
    let events = events_in(&concurrent);
    if events.len() != 2 {
        harness_error("c4", "two concurrent writes, two events");
    }
    alice.hand(&bob.id, &concurrent);
    for (log, v) in [(f1(), 402), (f2(), 452)] {
        c.check(
            &format!("C4-2-fenced-{}", lname(&log)),
            alice.times(&log, v) == 0 && alice.held(&log) == 1,
            format!(
                "{}: {v} delivered {} times, held {}",
                lname(&log),
                alice.times(&log, v),
                alice.held(&log)
            ),
        );
    }
    let entries = plane.fence_log();
    let new: Vec<_> = entries[fences_before.min(entries.len())..].to_vec();
    let names: Vec<Hash> = events
        .iter()
        .map(|e| {
            let log = LogId::parse(e.log_id().as_str()).unwrap_or_else(|w| harness_error("c4", w));
            v2_name(&log, e.event())
        })
        .collect();
    let recorded = |name: &Hash| {
        new.iter().any(|entry| {
            matches!(entry, moirai_governance::FenceEntry::Fenced { subject, principal, revocation, .. }
                if subject == name && *principal == pid(BOB) && revocation == revoke.hash())
        })
    };
    c.check(
        "C4-3-one-ledger",
        new.len() == 2 && names.iter().all(recorded),
        format!(
            "the node's one plane recorded {} fence(s): {:?}",
            new.len(),
            new.iter()
                .map(|e| short_hash(e.subject()))
                .collect::<Vec<_>>()
        ),
    );
    c.finish();
}

// -----------------------------------------------------------------------------
// DT.18's hand-over: the event and transfer paths through the node's handler
// -----------------------------------------------------------------------------

#[test]
fn dt13_h_dt18_paths_through_the_node() {
    let gov = roster(&[ALICE, BOB, CAROL]);
    let mut c = Checks::new("h");
    let mut alice = hooked(Peer::governed(ALICE, &gov, &f1(), &[]));
    alice.host(&f2());
    let mut bob = Peer::governed(BOB, &gov, &f1(), &[]);
    bob.host(&f2());
    open_document(&mut alice, &f1());
    open_document(&mut alice, &f2());
    let opening = alice.take();
    bob.hand(&alice.id, &opening);

    // N1 through the node: an F1 event line re-addressed to F2.
    let result = alice.write(&f1(), &[801]);
    if !applied(&result) {
        harness_error("h", describe(&result));
    }
    let genuine = alice.take();
    let line = &frames_of(&genuine, "Event")
        .first()
        .unwrap_or_else(|| harness_error("h", "an event line"))
        .line
        .clone();
    let forged = retarget(line, &f1(), &f2());
    let refuted_before = bob.log(&f2()).refuted_refusals();
    let offered = bob.offer(&alice.id, &forged);
    if offered.is_err() {
        harness_error("h", "a re-addressed event line decodes");
    }
    c.check(
        "H1-refused",
        bob.times(&f2(), 801) == 0
            && bob.held(&f2()) == 0
            && bob.log(&f2()).tcsb().inbox_len() == 0
            && bob.log(&f2()).refuted_refusals() == refuted_before + 1,
        format!(
            "F2 at dt-bob: delivered {}, held {}, inbox {}, refuted +{}",
            bob.times(&f2(), 801),
            bob.held(&f2()),
            bob.log(&f2()).tcsb().inbox_len(),
            bob.log(&f2()).refuted_refusals() - refuted_before
        ),
    );
    bob.hand(&alice.id, &genuine);
    c.check(
        "H1-genuine",
        bob.once_proven(&f1(), 801, ALICE),
        format!("F1 at dt-bob: {:?}", bob.delivered_values(&f1())),
    );

    // N4 through the node: a transfer whose suffix carries another log's
    // event is not adopted, and the joiner falls back to a delta sync.
    for (log, vs) in [(f2(), [821, 822, 823]), (f1(), [831, 832, 833])] {
        for v in vs {
            let result = alice.write(&log, &[v]);
            if !applied(&result) {
                harness_error("h", describe(&result));
            }
        }
    }
    alice.take();
    let mut carol = hooked(Peer::governed(CAROL, &gov, &f2(), &[]));
    carol.connect(&[ALICE]);
    let r2 = join_line(&mut carol, &mut alice, &f2())
        .unwrap_or_else(|| harness_error("h", "dt-alice serves F2 to dt-carol"));
    let offered = alice.offer(&carol.id, &state_request_line(&carol.id, &f1()));
    if offered.is_err() {
        harness_error("h", "a state request line decodes");
    }
    let answer_f1 = alice.take();
    let r1 = frames_of(&answer_f1, "StateResponse")
        .first()
        .map(|s| s.line.clone())
        .unwrap_or_else(|| harness_error("h", "dt-alice serves F1 to dt-carol"));
    // dt-alice's F1 holds its opening, 801, 831, 832, 833 and her F2 its
    // opening, 821, 822, 823: F1's 831 has F2's 822's sequence and version.
    let foreign = suffix_entry_json(&r1, 831);
    let mine = suffix_entry_json(&r2, 822);
    let same = ["idx", "seq", "origin", "version"];
    if fields_json(&foreign, &same) != fields_json(&mine, &same) {
        harness_error(
            "h",
            "the transplanted suffix entry has the identity and clock of the one it replaces",
        );
    }
    let forged = swap_suffix_entry(&r2, 822, &foreign);
    carol.take();
    let offered = carol.offer(&alice.id, &forged);
    if offered.is_err() {
        harness_error("h", "a forged state response decodes");
    }
    let fallback = carol.take();
    c.check(
        "H4-refused",
        carol.value(&f2()).is_empty() && carol.log(&f2()).stability().delivered == 0,
        format!(
            "F2 at dt-carol after the forged transfer: value {:?}, delivered {}",
            carol.value(&f2()),
            carol.log(&f2()).stability().delivered
        ),
    );
    c.check(
        "H4-waits",
        fallback.iter().all(|s| s.kind() == "GovernanceRequest"),
        format!(
            "frames dt-carol wrote on the refusal: {:?}",
            fallback.iter().map(Sent::kind).collect::<Vec<_>>()
        ),
    );
    let offered = carol.offer(&alice.id, &r2);
    if offered.is_err() {
        harness_error("h", "the genuine state response decodes");
    }
    c.check(
        "H4-genuine",
        carol.value(&f2()) == alice.value(&f2()) && !carol.value(&f2()).is_empty(),
        format!(
            "dt-carol then adopts the genuine transfer: {:?} against dt-alice's {:?}",
            carol.value(&f2()),
            alice.value(&f2())
        ),
    );
    c.finish();
}
