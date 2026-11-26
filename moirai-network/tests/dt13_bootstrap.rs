//! DT.13 oracle, clause 7: the governed bootstrap rule on every hosted log of
//! a `GenericNode` (note 28 section 4.1, revision 3, decided by Cam on
//! 2026-10-10 and approved by note 33): every remote writer signs; the
//! unsigned exemption covers only the node's own id, for every hosted log
//! whenever it was created (the default log at start with a static member
//! list, a log hosted after traffic, after a transfer request, after a
//! refused batch, a log joined by id); an identity learned through the shared
//! member table is never a bootstrap member; inherited rows take their
//! denominator from the plane; ungoverned nodes are unchanged. BS1 to BS5 as
//! note 28 tabulates them, at the node (vault `spec/items/DT.13.md`). In
//! process (L2), crypto build.
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-network --test dt13_bootstrap -- --test-threads=1 --show-output
//! ```

mod dt13_common;

use dt13_common::*;
use moirai_network::transport::TransportMessage;
use moirai_protocol::replica::IsReplica;

/// dt-alice's answer to dt-bob's sync request for `log`, as a line.
fn served_line(alice: &mut Peer, bob: &Peer, log: &LogId) -> String {
    let request = line_of(&TransportMessage::SyncRequest {
        since: bob.log(log).since(),
    });
    alice.take();
    if alice.offer(&bob.id, &request).is_err() {
        harness_error("served", "a sync request line decodes");
    }
    let answer = alice.take();
    let batches = frames_of(&answer, "Batch");
    if batches.len() != 1 {
        harness_error("served", format!("one Batch answer, got {}", batches.len()));
    }
    batches[0].line.clone()
}

fn served_ops(line: &str) -> Vec<i64> {
    ops_in(&read_line(line))
}

/// The common checks: the unsigned operation is never delivered on `log` and
/// never served; dt-bob's signed operation is delivered once, in the receive
/// that carried it.
#[allow(clippy::too_many_arguments)]
fn judge_unsigned_then_genuine(
    c: &mut Checks,
    tag: &str,
    gov: &Gov,
    alice: &mut Peer,
    bob: &mut Peer,
    log: &LogId,
    unsigned_line: &str,
    unsigned_value: i64,
    genuine_value: i64,
) {
    let served_before = served_ops(&served_line(alice, bob, log));
    if alice.offer(&pid(CAROL), unsigned_line).is_err() {
        harness_error(tag, "the unsigned event line decodes");
    }
    c.check(
        &format!("{tag}-unsigned"),
        alice.times(log, unsigned_value) == 0 && !alice.value(log).contains(&unsigned_value),
        format!(
            "{} at dt-alice after the unsigned operation: delivered {:?}, value {:?}",
            lname(log),
            alice.delivered_values(log),
            alice.value(log)
        ),
    );
    let served_after = served_ops(&served_line(alice, bob, log));
    c.check(
        &format!("{tag}-served"),
        served_after == served_before && !served_after.contains(&unsigned_value),
        format!("served before {served_before:?}, after {served_after:?}"),
    );
    let result = bob.write(log, &[genuine_value]);
    if !applied(&result) {
        harness_error(tag, format!("dt-bob's signed write: {}", describe(&result)));
    }
    let frames = bob.take();
    alice.hand(&bob.id, &frames);
    c.check(
        &format!("{tag}-genuine"),
        alice.once_proven(log, genuine_value, BOB),
        format!(
            "dt-bob's signed {genuine_value} at dt-alice: delivered {} times",
            alice.times(log, genuine_value)
        ),
    );
    // A governance apply drains every log: still not delivered. Invite(carol)
    // concerns no principal the case observes.
    alice.apply(&[&gov.invite_carol]);
    c.check(
        &format!("{tag}-after-drain"),
        alice.times(log, unsigned_value) == 0,
        format!(
            "after a governance apply, the unsigned operation delivered {} times",
            alice.times(log, unsigned_value)
        ),
    );
}

/// dt-xavier's signed write reaches dt-alice's F1 (held there), so his
/// identity is in her node's member table; dt-bob's node hosts F1 and F2.
fn bs1_world(c: &mut Checks) -> (Gov, Peer, Peer) {
    let gov = roster(&[ALICE, BOB]);
    let mut alice = Peer::governed(ALICE, &gov, &f1(), &[]);
    let mut bob = Peer::governed(BOB, &gov, &f1(), &[]);
    bob.host(&f2());
    let mut xavier = signing_stranger(XAVIER, &gov, &f1());
    let (line, _) = adversary_line(&mut xavier, 7001);
    if alice.offer(&xavier_id(), &line).is_err() {
        harness_error("bs1", "dt-xavier's event line decodes");
    }
    c.report(
        "BS1-xavier-on-F1",
        format!(
            "dt-xavier's signed write at dt-alice's F1: delivered {}, held {}",
            alice.times(&f1(), 7001),
            alice.held(&f1())
        ),
    );
    if !alice.knows(&f1(), XAVIER) {
        harness_error("bs1", "dt-alice's member table must hold dt-xavier");
    }
    (gov, alice, bob)
}

fn xavier_id() -> String {
    pid(XAVIER)
}

/// An unsigned operation claiming `phrase`, sequence 1, on `log`, as a line.
fn unsigned_claiming(phrase: &'static str, gov: &Gov, log: &LogId, value: i64) -> String {
    let mut forger = impostor(phrase, gov, log);
    let (line, message) = adversary_line(&mut forger, value);
    let event = message.event();
    if event.signature().is_some()
        || event.id().origin_id().to_string() != pid(phrase)
        || event.id().seq() != 1
        || by_ids(event.version()) != std::collections::BTreeMap::from([(pid(phrase), 1usize)])
    {
        harness_error(
            "forge",
            "the forgery must be unsigned, claim its principal, sequence 1, with no other dependency",
        );
    }
    line
}

// -----------------------------------------------------------------------------
// BS1: a log hosted after traffic taught the table dt-xavier
// -----------------------------------------------------------------------------

#[test]
fn dt13_bs1_a_log_hosted_after_traffic() {
    let mut c = Checks::new("bs1");
    let (gov, mut alice, mut bob) = bs1_world(&mut c);
    alice.host(&f2());
    let line = unsigned_claiming(XAVIER, &gov, &f2(), 7002);
    judge_unsigned_then_genuine(
        &mut c,
        "BS1",
        &gov,
        &mut alice,
        &mut bob,
        &f2(),
        &line,
        7002,
        7003,
    );
    c.finish();
}

// -----------------------------------------------------------------------------
// BS1 at the default log: a static startup member list naming others
// -----------------------------------------------------------------------------

#[test]
fn dt13_bs1d_the_default_log_with_a_startup_member_list() {
    let mut c = Checks::new("bs1d");
    let gov = roster(&[ALICE, BOB]);
    // dt-alice starts with dt-bob and dt-xavier in her static member list, as
    // `model_node` passes `PEERS`.
    let mut alice = Peer::governed(ALICE, &gov, &f1(), &[BOB, XAVIER]);
    let mut bob = Peer::governed(BOB, &gov, &f1(), &[]);
    if !(alice.knows(&f1(), BOB) && alice.knows(&f1(), XAVIER)) {
        harness_error("bs1d", "dt-alice's member table must hold the startup list");
    }
    let line = unsigned_claiming(XAVIER, &gov, &f1(), 7102);
    judge_unsigned_then_genuine(
        &mut c,
        "BS1D-xavier",
        &gov,
        &mut alice,
        &mut bob,
        &f1(),
        &line,
        7102,
        7103,
    );
    // dt-bob's identity, also on the startup list, claimed unsigned, on a
    // fresh pair of nodes (his sequence 1 above is 7103).
    let mut alice2 = Peer::governed(ALICE, &gov, &f1(), &[BOB, XAVIER]);
    let mut bob2 = Peer::governed(BOB, &gov, &f1(), &[]);
    let line = unsigned_claiming(BOB, &gov, &f1(), 7104);
    judge_unsigned_then_genuine(
        &mut c,
        "BS1D-bob",
        &gov,
        &mut alice2,
        &mut bob2,
        &f1(),
        &line,
        7104,
        7105,
    );
    c.finish();
}

// -----------------------------------------------------------------------------
// BS1 at a log joined by its id after traffic
// -----------------------------------------------------------------------------

#[test]
fn dt13_bs1j_a_log_joined_by_id_after_traffic() {
    let mut c = Checks::new("bs1j");
    let (gov, mut alice, mut bob) = bs1_world(&mut c);
    bob.host(&f3());
    alice.node.enable_registration(no_key, no_header);
    let joined = alice.node.register(Some(f3().net()), serde_json::Value::Null);
    if joined.is_err() {
        harness_error("bs1j", format!("dt-alice joins F3 by its id: {joined:?}"));
    }
    let line = unsigned_claiming(XAVIER, &gov, &f3(), 7202);
    judge_unsigned_then_genuine(
        &mut c,
        "BS1J",
        &gov,
        &mut alice,
        &mut bob,
        &f3(),
        &line,
        7202,
        7203,
    );
    c.finish();
}

// -----------------------------------------------------------------------------
// BS1 after a refused batch: dt-xavier learned only from a frame whose one
// member is refuted (the batch path interns before it refuses, DT.18 review)
// -----------------------------------------------------------------------------

#[test]
fn dt13_bs1r_a_log_hosted_after_a_refused_batch() {
    let mut c = Checks::new("bs1r");
    let gov = roster(&[ALICE, BOB]);
    let mut alice = Peer::governed(ALICE, &gov, &f1(), &[]);
    let mut bob = Peer::governed(BOB, &gov, &f1(), &[]);
    bob.host(&f2());
    // dt-xavier's signed batch for F4, its envelope re-addressed to F1.
    let mut xavier = signing_stranger(XAVIER, &gov, &f4());
    let m1 = xavier
        .write("X", 7301)
        .unwrap_or_else(|e| harness_error("bs1r", format!("dt-xavier issues: {e}")));
    let m2 = xavier
        .write("X", 7302)
        .unwrap_or_else(|e| harness_error("bs1r", format!("dt-xavier issues: {e}")));
    let carol = Peer::ungoverned(CAROL, &f4(), &[]);
    let since = wire(&opened_since(&carol.log(&f4()).since()));
    let pulled = xavier.r_mut("X").pull(since);
    let batch = line_of(&TransportMessage::Batch {
        batch: batch_envelope(&pulled, &f4()),
    });
    let ops = served_ops(&batch);
    if ops != vec![m1.event().op().0, m2.event().op().0] {
        harness_error(
            "bs1r",
            format!("dt-xavier's batch carries his two writes: {ops:?}"),
        );
    }
    let forged = retarget(&batch, &f4(), &f1());
    let refuted_before = alice.log(&f1()).refuted_refusals();
    if alice.offer(&xavier_id(), &forged).is_err() {
        harness_error("bs1r", "the re-addressed batch decodes");
    }
    c.check(
        "BS1R-0-refused",
        alice.delivered_values(&f1()).is_empty()
            && alice.held(&f1()) == 0
            && alice.log(&f1()).refuted_refusals() == refuted_before + 2,
        format!(
            "F1 at dt-alice: delivered {:?}, held {}, refuted +{}",
            alice.delivered_values(&f1()),
            alice.held(&f1()),
            alice.log(&f1()).refuted_refusals() - refuted_before
        ),
    );
    c.report(
        "BS1R-interned",
        format!(
            "dt-alice's table holds dt-xavier after the refused batch: {}",
            alice.knows(&f1(), XAVIER)
        ),
    );
    alice.host(&f2());
    let line = unsigned_claiming(XAVIER, &gov, &f2(), 7303);
    judge_unsigned_then_genuine(
        &mut c,
        "BS1R",
        &gov,
        &mut alice,
        &mut bob,
        &f2(),
        &line,
        7303,
        7304,
    );
    let r = alice.row(&f2(), XAVIER);
    c.check(
        "BS1R-row",
        r != Row::Counted,
        format!("dt-xavier's row in F2: {r:?}"),
    );
    c.finish();
}

// -----------------------------------------------------------------------------
// BS2: an approved identity, learned from its signed write
// -----------------------------------------------------------------------------

#[test]
fn dt13_bs2_an_approved_identity_claimed_unsigned() {
    let mut c = Checks::new("bs2");
    let gov = roster(&[ALICE, BOB]);
    let mut alice = Peer::governed(ALICE, &gov, &f1(), &[]);
    let mut bob = Peer::governed(BOB, &gov, &f1(), &[]);
    bob.host(&f2());
    let result = bob.write(&f1(), &[7401]);
    if !applied(&result) {
        harness_error("bs2", describe(&result));
    }
    let frames = bob.take();
    alice.hand(&bob.id, &frames);
    if !alice.once_proven(&f1(), 7401, BOB) {
        harness_error("bs2", "dt-alice learns dt-bob from his signed F1 write");
    }
    alice.host(&f2());
    // The unsigned F2 operation claims dt-bob's sequence 1; then his genuine
    // signed sequence 1 arrives.
    let line = unsigned_claiming(BOB, &gov, &f2(), 7402);
    judge_unsigned_then_genuine(
        &mut c,
        "BS2",
        &gov,
        &mut alice,
        &mut bob,
        &f2(),
        &line,
        7402,
        7403,
    );
    let genuine_seq = alice.delivery(&f2(), 7403).map(|d| d.seq);
    c.check(
        "BS2-same-sequence",
        genuine_seq == Some(1),
        format!("dt-bob's genuine F2 operation has sequence {genuine_seq:?}"),
    );
    c.finish();
}

// -----------------------------------------------------------------------------
// BS3: dt-xavier learned from a state-transfer request
// -----------------------------------------------------------------------------

#[test]
fn dt13_bs3_a_log_hosted_after_a_transfer_request() {
    let mut c = Checks::new("bs3");
    let gov = roster(&[ALICE, BOB]);
    let mut alice = Peer::governed(ALICE, &gov, &f1(), &[]);
    let mut bob = Peer::governed(BOB, &gov, &f1(), &[]);
    bob.host(&f2());
    // F1 holds history, so a state request is served (and its requester
    // interned, `generic.rs:1973@425602e`).
    let result = alice.write(&f1(), &[7500]);
    if !applied(&result) {
        harness_error("bs3", describe(&result));
    }
    alice.take();
    if alice
        .offer(&xavier_id(), &state_request_line(&xavier_id(), &f1()))
        .is_err()
    {
        harness_error("bs3", "a state request line decodes");
    }
    let answer = alice.take();
    c.report(
        "BS3-answer",
        format!(
            "dt-alice answered dt-xavier with {:?}; her table holds him: {}",
            answer.iter().map(Sent::kind).collect::<Vec<_>>(),
            alice.knows(&f1(), XAVIER)
        ),
    );
    alice.host(&f2());
    let line = unsigned_claiming(XAVIER, &gov, &f2(), 7502);
    judge_unsigned_then_genuine(
        &mut c,
        "BS3",
        &gov,
        &mut alice,
        &mut bob,
        &f2(),
        &line,
        7502,
        7503,
    );
    c.finish();
}

// -----------------------------------------------------------------------------
// BS4: the same on an ungoverned node: delivered, as today
// -----------------------------------------------------------------------------

#[test]
fn dt13_bs4_an_ungoverned_node_is_unchanged() {
    let mut c = Checks::new("bs4");
    let gov = roster(&[ALICE, BOB]);
    let mut alice = Peer::ungoverned(ALICE, &f1(), &[]);
    let mut xavier = signing_stranger(XAVIER, &gov, &f1());
    let (line, _) = adversary_line(&mut xavier, 7601);
    if alice.offer(&xavier_id(), &line).is_err() {
        harness_error("bs4", "dt-xavier's event line decodes");
    }
    c.check(
        "BS4-0-signed",
        alice.times(&f1(), 7601) == 1,
        format!(
            "an ungoverned node delivers dt-xavier's write: {:?}",
            alice.delivered_values(&f1())
        ),
    );
    alice.host(&f2());
    let line = unsigned_claiming(XAVIER, &gov, &f2(), 7602);
    if alice.offer(&xavier_id(), &line).is_err() {
        harness_error("bs4", "the unsigned event line decodes");
    }
    c.check(
        "BS4-1-unsigned-delivered",
        alice.times(&f2(), 7602) == 1 && alice.value(&f2()) == vec![7602],
        format!(
            "an ungoverned node delivers the unsigned operation: {:?}",
            alice.delivered_values(&f2())
        ),
    );
    let applied = alice.node.apply_governance(gov.invite_carol.clone());
    c.check(
        "BS4-2-no-plane",
        matches!(applied, Ok(false)),
        format!("apply_governance on an ungoverned node: {applied:?}"),
    );
    let offered = alice.offer(&pid(BOB), &gov_line(&gov.invite_carol));
    c.check(
        "BS4-3-frame-ignored",
        offered.is_ok() && alice.value(&f2()) == vec![7602] && alice.take().is_empty(),
        format!("a governance frame at an ungoverned node: {offered:?}, nothing written back, nothing changed"),
    );
    let result = alice.write(&f2(), &[7603]);
    let frames = alice.take();
    let events = events_in(&frames);
    c.check(
        "BS4-4-empty-cut",
        applied_ok(&result)
            && events.len() == 1
            && events[0].event().gref().is_empty()
            && events[0].event().signature().is_none(),
        format!(
            "an ungoverned node's batch: {}; declares an empty cut and no signature: {:?}",
            describe(&result),
            events
                .iter()
                .map(|e| (e.event().gref().is_empty(), e.event().signature().is_none()))
                .collect::<Vec<_>>()
        ),
    );
    c.finish();
}

fn applied_ok(result: &moirai_network::generic::BatchResult) -> bool {
    applied(result)
}

// -----------------------------------------------------------------------------
// BS5: after BS1, the members' writes on F2 advance its stable version, and
// dt-xavier's inherited row is masked
// -----------------------------------------------------------------------------

#[test]
fn dt13_bs5_inherited_rows_take_their_denominator_from_the_plane() {
    let mut c = Checks::new("bs5");
    let (gov, mut alice, mut bob) = bs1_world(&mut c);
    alice.host(&f2());
    let r = alice.row(&f2(), XAVIER);
    c.check(
        "BS5-0-row-at-hosting",
        r == Row::Masked || r == Row::NoRow,
        format!("dt-xavier's row in F2 as hosted, before any frame: {r:?}"),
    );
    let line = unsigned_claiming(XAVIER, &gov, &f2(), 7702);
    if alice.offer(&xavier_id(), &line).is_err() {
        harness_error("bs5", "the unsigned event line decodes");
    }
    for k in 0..2 {
        let result = alice.write(&f2(), &[7710 + 2 * k]);
        if !applied(&result) {
            harness_error("bs5", describe(&result));
        }
        let frames = alice.take();
        bob.hand(&alice.id, &frames);
        let result = bob.write(&f2(), &[7711 + 2 * k]);
        if !applied(&result) {
            harness_error("bs5", describe(&result));
        }
        let frames = bob.take();
        alice.hand(&bob.id, &frames);
    }
    let (sa, sb) = (alice.stable_seq(&f2(), ALICE), alice.stable_seq(&f2(), BOB));
    c.check(
        "BS5-1-stable-advances",
        sa >= 2 && sb >= 2,
        format!("F2's stable version at dt-alice: alice {sa}, bob {sb}"),
    );
    let r = alice.row(&f2(), XAVIER);
    c.check(
        "BS5-2-masked",
        r == Row::Masked || r == Row::NoRow,
        format!("dt-xavier's row in F2 after the members' writes: {r:?}"),
    );
    c.check(
        "BS5-3-unsigned-never",
        alice.times(&f2(), 7702) == 0,
        format!(
            "the unsigned operation delivered {} times",
            alice.times(&f2(), 7702)
        ),
    );
    c.finish();
}
