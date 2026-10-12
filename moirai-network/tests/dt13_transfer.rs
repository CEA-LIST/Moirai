//! DT.13 oracle, clauses 5 and 6: a state request puts a never-invited
//! principal into no denominator, at the donor, at its peer and at a joiner;
//! adoption beside a sibling log proceeds when member orders agree and falls
//! back to a delta sync when they disagree, also when the sibling holds only
//! held work (vault `spec/items/DT.13.md`; note 24 finding 2's correction of
//! R4, `moirai-network/src/generic.rs:2014-2031@425602e`). In process (L2),
//! crypto build, every node a `GenericNode`, every frame a line.
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-network --test dt13_transfer -- --test-threads=1 --show-output
//! ```
//!
//! Amended by DT.20 (vault `spec/items/DT.20.md`, section 5, P-DT20). A
//! governed joiner adopts only an answer to a request its own node issued,
//! signed by an admitted donor and checked against the document's header
//! (note 28 section 3, accepted by Cam, O6). So every joiner here asks
//! through its own node (`join_line`, which hands the joiner's request line
//! to the donor and returns the donor's answer), every node carries the header
//! hook (`hooked`), and every document a joiner adopts is opened by its
//! writer's install operation first. The snapshot is read from the frame's
//! `snapshot_bytes` (`snapshot_of_line`). dt-xavier's request in clause 5 is
//! still a line the harness writes. No check of this file changes.

mod dt20_common;

use dt20_common::*;
use moirai_protocol::broadcast::internalizer::lock_interner;
use moirai_protocol::broadcast::tcsb::IsTcsbTest;
use moirai_protocol::log_id::LogId;

fn not_counted(r: Row) -> bool {
    r != Row::Counted
}

/// Exchange writes between two governed nodes on `logs`, in rounds, each
/// round's frames handed over in full.
fn exchange(a: &mut Peer, b: &mut Peer, logs: &[LogId], base: i64, rounds: usize) {
    for k in 0..rounds {
        for (i, log) in logs.iter().enumerate() {
            let v = base + (k * 10 + i) as i64 * 2;
            let result = a.write(log, &[v]);
            if !applied(&result) {
                harness_error(
                    "exchange",
                    format!("{} on {}: {}", a.phrase, lname(log), describe(&result)),
                );
            }
        }
        let frames = a.take();
        b.hand(&a.id, &frames);
        for (i, log) in logs.iter().enumerate() {
            let v = base + (k * 10 + i) as i64 * 2 + 1;
            let result = b.write(log, &[v]);
            if !applied(&result) {
                harness_error(
                    "exchange",
                    format!("{} on {}: {}", b.phrase, lname(log), describe(&result)),
                );
            }
        }
        let frames = b.take();
        a.hand(&b.id, &frames);
    }
}

/// The state response a donor writes for `requester`'s request for `log`.
fn serve(donor: &mut Peer, requester: &str, log: &LogId) -> Option<String> {
    donor.take();
    if donor
        .offer(requester, &state_request_line(requester, log))
        .is_err()
    {
        harness_error("transfer", "a state request line decodes");
    }
    let answer = donor.take();
    frames_of(&answer, "StateResponse")
        .first()
        .map(|s| s.line.clone())
}

/// Whether `joiner`'s member table agrees with the resolver a state response
/// line carries, on every index both know.
fn agrees(joiner: &Peer, log: &LogId, line: &str) -> bool {
    let snapshot = snapshot_of_line(line);
    let tcsb = joiner.log(log).tcsb();
    let ours = lock_interner(tcsb.interner()).resolver().clone();
    ours.agrees_with(snapshot.resolver())
}

/// The sync requests `sent` addresses to `to` for `log`.
fn syncs_for(sent: &[Sent], to: &str, log: &LogId) -> usize {
    frames_of(sent, "SyncRequest")
        .into_iter()
        .filter(|s| {
            s.to.as_deref() == Some(to)
                && s.json()
                    .pointer("/since/log_id")
                    .and_then(serde_json::Value::as_str)
                    == Some(log.as_str())
        })
        .count()
}

// -----------------------------------------------------------------------------
// Clause 5: a state request puts dt-xavier into no denominator
// -----------------------------------------------------------------------------

#[test]
fn dt13_c5_a_state_request_puts_a_stranger_into_no_denominator() {
    let gov = roster(&[ALICE, BOB]);
    let mut c = Checks::new("c5");
    let mut alice = hooked(Peer::governed(ALICE, &gov, &f1(), &[]));
    alice.host(&f2());
    let mut bob = hooked(Peer::governed(BOB, &gov, &f1(), &[]));
    bob.host(&f2());
    open_document(&mut alice, &f1());
    exchange(&mut alice, &mut bob, &[f1(), f2()], 500, 1);

    // dt-xavier, never invited, asks dt-alice for F1.
    let answer = serve(&mut alice, &pid(XAVIER), &f1());
    c.report(
        "C5-answer",
        format!(
            "dt-alice answered dt-xavier's request with a state response: {}; her table now holds him: {}",
            answer.is_some(),
            alice.knows(&f1(), XAVIER)
        ),
    );
    c.report(
        "C5-rows-at-request",
        format!(
            "dt-xavier's rows at dt-alice right after the request, before either log is touched again: F1 {:?}, F2 {:?}",
            alice.row(&f1(), XAVIER),
            alice.row(&f2(), XAVIER)
        ),
    );
    alice.host(&f3());
    let r = alice.row(&f3(), XAVIER);
    c.check(
        "C5-2-donor-later-log",
        not_counted(r),
        format!("dt-xavier's row in F3, hosted after the request, before any frame: {r:?}"),
    );

    // The members go on writing: both stable versions advance.
    let before = (alice.stable_seq(&f1(), BOB), alice.stable_seq(&f2(), BOB));
    exchange(&mut alice, &mut bob, &[f1(), f2()], 520, 2);
    for log in [f1(), f2()] {
        for (who, peer) in [("alice", &alice), ("bob", &bob)] {
            let (sa, sb) = (peer.stable_seq(&log, ALICE), peer.stable_seq(&log, BOB));
            c.check(
                &format!("C5-3-stable-{who}-{}", lname(&log)),
                sa >= 2 && sb >= 2,
                format!(
                    "dt-{who}'s {} stable version: alice {sa}, bob {sb} (dt-alice's bob column before the rounds: {before:?})",
                    lname(&log)
                ),
            );
        }
        let r = alice.row(&log, XAVIER);
        c.check(
            &format!("C5-1-donor-{}", lname(&log)),
            not_counted(r),
            format!(
                "dt-xavier's row in dt-alice's {} after the members' rounds: {r:?}",
                lname(&log)
            ),
        );
        let r = bob.row(&log, XAVIER);
        c.check(
            &format!("C5-4-peer-{}", lname(&log)),
            not_counted(r),
            format!("dt-xavier's row in dt-bob's {}: {r:?}", lname(&log)),
        );
    }

    // dt-jo, invited and approved, joins F1 by a transfer from dt-alice.
    for peer in [&mut alice, &mut bob] {
        peer.apply(&[&gov.invite_jo, &gov.approve_jo]);
    }
    let mut jo = hooked(Peer::governed(JO, &gov, &f1(), &[]));
    jo.connect(&[ALICE]);
    jo.apply(&[&gov.invite_jo, &gov.approve_jo]);
    let line = join_line(&mut jo, &mut alice, &f1())
        .unwrap_or_else(|| harness_error("c5", "dt-alice serves F1 to dt-jo"));
    if jo.offer(&alice.id, &line).is_err() {
        harness_error("c5", "the state response decodes");
    }
    c.check(
        "C5-5-joiner-adopted",
        jo.value(&f1()) == alice.value(&f1()) && !jo.value(&f1()).is_empty(),
        format!(
            "dt-jo's F1 {:?} against dt-alice's {:?}",
            jo.value(&f1()),
            alice.value(&f1())
        ),
    );
    let r = jo.row(&f1(), XAVIER);
    c.check(
        "C5-6-joiner-xavier",
        not_counted(r),
        format!(
            "dt-xavier's row in dt-jo's adopted F1: {r:?} (the snapshot names him: {})",
            jo.knows(&f1(), XAVIER)
        ),
    );
    let rows = [ALICE, BOB, JO].map(|p| jo.row(&f1(), p));
    c.check(
        "C5-7-joiner-members",
        rows.iter().all(|r| *r == Row::Counted),
        format!("dt-jo's F1 counts alice, bob, jo: {rows:?}"),
    );
    c.finish();
}

// -----------------------------------------------------------------------------
// Clause 6: adoption beside a sibling log
// -----------------------------------------------------------------------------

#[test]
fn dt13_c6a_orders_agree_adoption_proceeds() {
    let gov = roster(&[ALICE, BOB, CAROL]);
    let mut c = Checks::new("c6a");
    let mut alice = hooked(Peer::governed(ALICE, &gov, &f1(), &[]));
    alice.host(&f2());
    open_document(&mut alice, &f1());
    open_document(&mut alice, &f2());
    for (log, v) in [(f1(), 601), (f2(), 651), (f2(), 652)] {
        let result = alice.write(&log, &[v]);
        if !applied(&result) {
            harness_error("c6a", describe(&result));
        }
    }
    alice.take();
    let mut carol = hooked(Peer::governed(CAROL, &gov, &f1(), &[]));
    carol.host(&f2());
    carol.connect(&[ALICE]);

    // dt-carol adopts F1 first, with no sibling holding anything.
    let line = join_line(&mut carol, &mut alice, &f1())
        .unwrap_or_else(|| harness_error("c6a", "dt-alice serves F1"));
    if carol.offer(&alice.id, &line).is_err() {
        harness_error("c6a", "the F1 response decodes");
    }
    c.check(
        "C6A-0-first-adopted",
        carol.value(&f1()) == vec![601],
        format!(
            "dt-carol's F1 after the first transfer: {:?}",
            carol.value(&f1())
        ),
    );
    // F1 now holds history: dt-alice's 602, delivered by its event line.
    let result = alice.write(&f1(), &[602]);
    if !applied(&result) {
        harness_error("c6a", describe(&result));
    }
    let frames = alice.take();
    carol.hand(&alice.id, &frames);
    c.check(
        "C6A-1-sibling-history",
        carol.once_proven(&f1(), 602, ALICE) && carol.log(&f1()).stability().delivered >= 1,
        format!(
            "dt-carol's F1 delivered 602 {} times; delivered {}",
            carol.times(&f1(), 602),
            carol.log(&f1()).stability().delivered
        ),
    );
    let f1_before = (carol.delivered_values(&f1()), carol.value(&f1()));

    let line = join_line(&mut carol, &mut alice, &f2())
        .unwrap_or_else(|| harness_error("c6a", "dt-alice serves F2"));
    if !agrees(&carol, &f1(), &line) {
        harness_error(
            "c6a",
            "the premise: dt-carol's table agrees with the F2 snapshot's order",
        );
    }
    carol.take();
    if carol.offer(&alice.id, &line).is_err() {
        harness_error("c6a", "the F2 response decodes");
    }
    c.check(
        "C6A-2-adopted",
        carol.value(&f2()) == alice.value(&f2()) && carol.value(&f2()) == vec![652],
        format!(
            "orders agree, F1 holds history: dt-carol's F2 {:?} against dt-alice's {:?}",
            carol.value(&f2()),
            alice.value(&f2())
        ),
    );
    c.check(
        "C6A-3-sibling-intact",
        (carol.delivered_values(&f1()), carol.value(&f1())) == f1_before,
        format!(
            "dt-carol's F1: {:?} / {:?} before, {:?} / {:?} after",
            f1_before.0,
            f1_before.1,
            carol.delivered_values(&f1()),
            carol.value(&f1())
        ),
    );
    c.finish();
}

#[test]
fn dt13_c6b_orders_disagree_delta_sync() {
    let gov = roster(&[ALICE, BOB, CAROL]);
    let mut c = Checks::new("c6b");
    let mut alice = hooked(Peer::governed(ALICE, &gov, &f1(), &[]));
    alice.host(&f2());
    let mut carol = hooked(Peer::governed(CAROL, &gov, &f1(), &[]));
    carol.host(&f2());
    carol.connect(&[ALICE]);
    open_document(&mut alice, &f2());
    for (log, v) in [(f1(), 601), (f2(), 651)] {
        let result = alice.write(&log, &[v]);
        if !applied(&result) {
            harness_error("c6b", describe(&result));
        }
    }
    // F1 at dt-carol holds history by delta, in her own order.
    let frames = alice.take();
    let f1_frames: Vec<Sent> = frames
        .into_iter()
        .filter(|s| {
            s.json()
                .pointer("/event/log_id")
                .and_then(serde_json::Value::as_str)
                == Some(f1().as_str())
        })
        .collect();
    carol.hand(&alice.id, &f1_frames);
    if !carol.once_proven(&f1(), 601, ALICE) {
        harness_error("c6b", "dt-carol's F1 delivers 601");
    }
    let f1_before = (
        carol.delivered_values(&f1()),
        carol.value(&f1()),
        carol.table(&f1()),
    );

    let line = join_line(&mut carol, &mut alice, &f2())
        .unwrap_or_else(|| harness_error("c6b", "dt-alice serves F2"));
    if agrees(&carol, &f1(), &line) {
        harness_error(
            "c6b",
            "the premise: dt-carol's table disagrees with the F2 snapshot's order",
        );
    }
    carol.take();
    if carol.offer(&alice.id, &line).is_err() {
        harness_error("c6b", "the F2 response decodes");
    }
    let sent = carol.take();
    c.check(
        "C6B-1-not-adopted",
        carol.value(&f2()).is_empty() && carol.log(&f2()).stability().delivered == 0,
        format!(
            "orders disagree, F1 holds history: dt-carol's F2 {:?}, delivered {}",
            carol.value(&f2()),
            carol.log(&f2()).stability().delivered
        ),
    );
    c.check(
        "C6B-2-delta-asked",
        syncs_for(&sent, &alice.id, &f2()) == 1,
        format!(
            "{} SyncRequest frame(s) for F2 to dt-alice",
            syncs_for(&sent, &alice.id, &f2())
        ),
    );
    c.check(
        "C6B-3-sibling-intact",
        (
            carol.delivered_values(&f1()),
            carol.value(&f1()),
            carol.table(&f1()),
        ) == f1_before,
        "dt-carol's F1 and member table are as before the response",
    );
    alice.hand(&carol.id, &sent);
    let answer = alice.take();
    carol.hand(&alice.id, &answer);
    c.check(
        "C6B-4-delta-delivers",
        carol.once_proven(&f2(), 651, ALICE) && carol.value(&f2()) == vec![651],
        format!(
            "dt-carol's F2 after the delta sync: {:?}",
            carol.value(&f2())
        ),
    );
    c.finish();
}

#[test]
fn dt13_c6c_a_sibling_holding_only_held_work_counts() {
    let gov = roster(&[ALICE, BOB, CAROL]);
    let mut c = Checks::new("c6c");
    let mut alice = hooked(Peer::governed(ALICE, &gov, &f1(), &[]));
    alice.host(&f2());
    let mut bob = Peer::governed(BOB, &gov, &f1(), &[]);
    let mut carol = hooked(Peer::governed(CAROL, &gov, &f1(), &[]));
    carol.host(&f2());
    carol.connect(&[ALICE]);

    // dt-bob writes on F1 under a cut dt-carol lacks: held there, and asked of
    // dt-bob.
    bob.apply(&[&gov.invite_jo]);
    let result = bob.write(&f1(), &[611]);
    if !applied(&result) {
        harness_error("c6c", describe(&result));
    }
    let frames = bob.take();
    carol.hand(&bob.id, &frames);
    let request = carol.take();
    let s = carol.log(&f1()).stability();
    c.check(
        "C6C-0-held-only",
        s.delivered == 0 && s.pending == 0 && s.retained == 0 && s.held == 1,
        format!(
            "dt-carol's F1: delivered {}, pending {}, retained {}, held {}",
            s.delivered, s.pending, s.retained, s.held
        ),
    );

    open_document(&mut alice, &f2());
    let result = alice.write(&f2(), &[651]);
    if !applied(&result) {
        harness_error("c6c", describe(&result));
    }
    alice.take();
    let line = join_line(&mut carol, &mut alice, &f2())
        .unwrap_or_else(|| harness_error("c6c", "dt-alice serves F2"));
    if agrees(&carol, &f1(), &line) {
        harness_error(
            "c6c",
            "the premise: dt-carol's table disagrees with the F2 snapshot's order",
        );
    }
    if carol.offer(&alice.id, &line).is_err() {
        harness_error("c6c", "the F2 response decodes");
    }
    let sent = carol.take();
    c.check(
        "C6C-1-not-adopted",
        carol.value(&f2()).is_empty() && carol.log(&f2()).stability().delivered == 0,
        format!(
            "the sibling holds only held work: dt-carol's F2 {:?}, delivered {}",
            carol.value(&f2()),
            carol.log(&f2()).stability().delivered
        ),
    );
    c.check(
        "C6C-2-delta-asked",
        syncs_for(&sent, &alice.id, &f2()) == 1,
        format!(
            "{} SyncRequest frame(s) for F2 to dt-alice",
            syncs_for(&sent, &alice.id, &f2())
        ),
    );
    c.check(
        "C6C-3-held-kept",
        carol.held(&f1()) == 1 && carol.times(&f1(), 611) == 0,
        format!(
            "dt-carol's F1 held {}, 611 delivered {}",
            carol.held(&f1()),
            carol.times(&f1(), 611)
        ),
    );
    bob.hand(&carol.id, &request);
    let served = bob.take();
    carol.hand(&bob.id, &served);
    c.check(
        "C6C-4-released",
        carol.once_proven(&f1(), 611, BOB)
            && carol.held(&f1()) == 0
            && carol.value(&f1()) == vec![611],
        format!(
            "on dt-bob's governance response: 611 delivered {} times ({:?}), held {}, value {:?}",
            carol.times(&f1(), 611),
            carol
                .delivery(&f1(), 611)
                .map(|d| (short(&d.origin), d.authorship)),
            carol.held(&f1()),
            carol.value(&f1())
        ),
    );
    c.finish();
}
