//! DT.20 oracle, the request and its lifecycle (vault `spec/items/DT.20.md`,
//! clauses 2 and 3; note 28 sections 3.3 and 3.6 steps 1 and 2): one active
//! request per log, retired only by its retry timer, consumed only by
//! adoption, untouched by every refusal; the nonce's precedence (S1, S7, S8r,
//! S18 and the never-issued nonce T1f); the asked donor, the requester and the
//! log (S2, T2, S3); the compression boundary (S8 Plain and Deflate, S8p the
//! exact bytes); forged first, genuine second (S17). In process (L2), crypto
//! build, every node a `GenericNode`, every frame a line.
//!
//! Three tests wait out the retry timer once each (2.15 s).
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-network --test dt20_nonce -- --test-threads=1 --show-output
//! ```

mod dt20_common;

use std::thread;

use dt20_common::*;

/// The roster dt-alice, dt-bob; both host F1, opened by dt-alice, with two
/// rounds of writes.
fn world() -> (Gov, Donors) {
    let gov = roster(&[ALICE, BOB]);
    let donors = donors(&gov, &[f1()], 2);
    (gov, donors)
}

// -----------------------------------------------------------------------------
// The lifecycle: one request, rotation over admitted donors, retirement
// -----------------------------------------------------------------------------

#[test]
fn dt20_l_one_request_rotated_over_admitted_donors_retired_by_its_timer() {
    let (gov, Donors { alice, bob }) = world();
    let mut c = Case::new("l");
    // dt-xavier is linked first: rotation must pass over him.
    let mut jo = node(JO, &gov, &[f1()], &[XAVIER, ALICE, BOB]);

    let asks = poll(&mut jo);
    let first = asks.first().cloned();
    c.check(
        "L1-one",
        asks.len() == 1 && first.as_ref().is_some_and(|a| a.log == f1()),
        format!("one poll wrote {} request(s)", asks.len()),
    );
    let first = first.unwrap_or_else(|| stop("l", "a first request"));
    c.check(
        "L1-skips-unadmitted",
        first.to.as_deref() != Some(xavier_id().as_str()),
        format!(
            "the first request went to {:?}",
            first.to.as_deref().map(short)
        ),
    );
    c.check(
        "L1-first-admitted",
        first.to.as_deref() == Some(alice.id.as_str()) && first.requester == jo.id,
        format!(
            "to {:?}, from {}",
            first.to.as_deref().map(short),
            short(&first.requester)
        ),
    );
    let o = outstanding(&jo, &f1());
    c.check(
        "L1-outstanding",
        o == Some((alice.id.clone(), first.nonce)),
        format!("outstanding: {}", show_outstanding(&o)),
    );

    let again = poll(&mut jo);
    c.check(
        "L2-one-active",
        again.is_empty() && outstanding(&jo, &f1()) == o,
        format!(
            "a second poll inside the timer wrote {} request(s); outstanding {}",
            again.len(),
            show_outstanding(&outstanding(&jo, &f1()))
        ),
    );

    thread::sleep(RETRY_WAIT);
    let later = poll(&mut jo);
    let second = later.first().cloned();
    c.check(
        "L3-retired",
        later.len() == 1
            && second
                .as_ref()
                .is_some_and(|a| outstanding(&jo, &f1()) == Some((bob.id.clone(), a.nonce))),
        format!(
            "after the timer one poll wrote {} request(s); outstanding {}",
            later.len(),
            show_outstanding(&outstanding(&jo, &f1()))
        ),
    );
    c.check(
        "L3-rotates",
        second.as_ref().and_then(|a| a.to.as_deref()) == Some(bob.id.as_str()),
        format!(
            "the second request went to {:?}",
            second.as_ref().and_then(|a| a.to.as_deref()).map(short)
        ),
    );
    c.check(
        "L3-fresh",
        second.as_ref().is_some_and(|a| a.nonce != first.nonce),
        "the second request's nonce differs from the first's",
    );
    c.finish();
}

fn xavier_id() -> String {
    pid(XAVIER)
}

// -----------------------------------------------------------------------------
// Step 1: the nonce
// -----------------------------------------------------------------------------

/// S1: a well-formed, validly signed response with no request outstanding.
#[test]
fn dt20_s1_no_request_outstanding_is_unsolicited() {
    let (gov, Donors { mut alice, .. }) = world();
    let mut c = Case::new("s1");
    let mut jo = node(JO, &gov, &[f1()], &[ALICE]);
    let a = answer(&mut alice, &jo.id, &f1(), &[0x51; 32]);
    signed_by(&a, ALICE, "s1");
    expect_refusal(
        &mut c,
        "S1",
        &mut jo,
        &f1(),
        &alice.id,
        &a.line(),
        Some("unsolicited"),
    );
    c.finish();
}

/// T1f: a request is outstanding, and dt-alice's genuine answer names a nonce
/// dt-jo never issued (step 1 (f)).
#[test]
fn dt20_t1f_a_nonce_never_issued_is_unsolicited() {
    let (gov, Donors { mut alice, .. }) = world();
    let mut c = Case::new("t1f");
    let mut jo = node(JO, &gov, &[f1()], &[ALICE]);
    let ask = poll_one(&mut jo, &f1());
    let x = answer(&mut alice, &jo.id, &f1(), &[0x77; 32]);
    signed_by(&x, ALICE, "t1f");
    expect_refusal(
        &mut c,
        "T1f",
        &mut jo,
        &f1(),
        &alice.id,
        &x.line(),
        Some("unsolicited"),
    );
    let a = answer_ask(&mut alice, &ask);
    expect_adoption(
        &mut c,
        "T1f-then",
        &mut jo,
        &f1(),
        &alice.id,
        &a.line(),
        &alice,
    );
    c.finish();
}

/// S7: the answer to dt-jo's first request, arriving after the retry timer
/// retired it and sent a second to the same donor, is `stale_nonce`; the
/// second's answer is adopted; and once it is, the first answer is
/// `unsolicited`, because retired nonces are dropped at adoption.
#[test]
fn dt20_s7_an_answer_to_a_retired_request_is_stale() {
    let (gov, Donors { mut alice, .. }) = world();
    let mut c = Case::new("s7");
    let mut jo = node(JO, &gov, &[f1()], &[ALICE]);
    let first = poll_one(&mut jo, &f1());
    let a1 = answer_ask(&mut alice, &first);
    signed_by(&a1, ALICE, "s7");
    thread::sleep(RETRY_WAIT);
    let second = poll_one(&mut jo, &f1());
    if second.nonce == first.nonce || second.to.as_deref() != Some(alice.id.as_str()) {
        stop(
            "s7",
            "the timer retired the first request and asked dt-alice again with a new nonce",
        );
    }
    expect_refusal(
        &mut c,
        "S7",
        &mut jo,
        &f1(),
        &alice.id,
        &a1.line(),
        Some("stale_nonce"),
    );
    let a2 = answer_ask(&mut alice, &second);
    expect_adoption(
        &mut c,
        "S7-then",
        &mut jo,
        &f1(),
        &alice.id,
        &a2.line(),
        &alice,
    );
    expect_refusal(
        &mut c,
        "S7-after",
        &mut jo,
        &f1(),
        &alice.id,
        &a1.line(),
        Some("unsolicited"),
    );
    c.finish();
}

/// S18: while dt-jo's second request (to dt-bob) is outstanding, dt-alice's
/// genuine answer to the first, retired, arrives.
#[test]
fn dt20_s18_the_first_answer_after_rotation_is_stale() {
    let (gov, Donors { mut alice, mut bob }) = world();
    let mut c = Case::new("s18");
    let mut jo = node(JO, &gov, &[f1()], &[ALICE, BOB]);
    let first = poll_one(&mut jo, &f1());
    let a1 = answer_ask(&mut alice, &first);
    signed_by(&a1, ALICE, "s18");
    thread::sleep(RETRY_WAIT);
    let second = poll_one(&mut jo, &f1());
    if second.to.as_deref() != Some(bob.id.as_str()) {
        stop("s18", "the second request goes to dt-bob");
    }
    expect_refusal(
        &mut c,
        "S18",
        &mut jo,
        &f1(),
        &alice.id,
        &a1.line(),
        Some("stale_nonce"),
    );
    let b2 = answer_ask(&mut bob, &second);
    expect_adoption(
        &mut c,
        "S18-then",
        &mut jo,
        &f1(),
        &bob.id,
        &b2.line(),
        &bob,
    );
    c.finish();
}

// -----------------------------------------------------------------------------
// Step 2: the asked donor, the requester, the log
// -----------------------------------------------------------------------------

/// S2: dt-jo asked dt-alice; dt-bob answers with his own valid signature.
#[test]
fn dt20_s2_an_answer_from_another_donor_is_wrong_donor() {
    let (gov, Donors { mut alice, mut bob }) = world();
    let mut c = Case::new("s2");
    let mut jo = node(JO, &gov, &[f1()], &[ALICE]);
    let ask = poll_one(&mut jo, &f1());
    let b = answer(&mut bob, &jo.id, &f1(), &ask.nonce);
    signed_by(&b, BOB, "s2");
    expect_refusal(
        &mut c,
        "S2",
        &mut jo,
        &f1(),
        &bob.id,
        &b.line(),
        Some("wrong_donor"),
    );
    let a = answer_ask(&mut alice, &ask);
    expect_adoption(
        &mut c,
        "S2-then",
        &mut jo,
        &f1(),
        &alice.id,
        &a.line(),
        &alice,
    );
    c.finish();
}

/// T2: dt-alice's genuine answer, with dt-jo's nonce, to a request made in
/// dt-carol's name: its statement names dt-carol as requester.
#[test]
fn dt20_t2_an_answer_for_another_requester_is_wrong_requester() {
    let (gov, Donors { mut alice, .. }) = world();
    let mut c = Case::new("t2");
    let mut jo = node(JO, &gov, &[f1()], &[ALICE]);
    let ask = poll_one(&mut jo, &f1());
    let a = answer(&mut alice, &pid(CAROL), &f1(), &ask.nonce);
    let st = signed_by(&a, ALICE, "t2");
    if st.requester != key_bytes(CAROL) {
        stop("t2", "the statement names dt-carol as requester");
    }
    expect_refusal(
        &mut c,
        "T2",
        &mut jo,
        &f1(),
        &alice.id,
        &a.line(),
        Some("wrong_requester"),
    );
    c.finish();
}

/// S3: dt-jo asked for F1; dt-alice's validly signed response arrives with the
/// active request's nonce and an F1 envelope, but its statement names F2.
#[test]
fn dt20_s3_a_statement_for_another_log_is_wrong_log() {
    let gov = roster(&[ALICE, BOB]);
    let Donors { mut alice, .. } = donors(&gov, &[f1(), f2()], 2);
    let mut c = Case::new("s3");
    let mut jo = node(JO, &gov, &[f1()], &[ALICE]);
    let ask = poll_one(&mut jo, &f1());
    let b = answer(&mut alice, &jo.id, &f2(), &ask.nonce);
    let st = signed_by(&b, ALICE, "s3");
    if st.log_id != f2().as_str() || b.log_id() != f2().as_str() {
        stop("s3", "dt-alice's answer for F2 names F2");
    }
    let forged = b.with_log_id(&f1());
    expect_refusal(
        &mut c,
        "S3",
        &mut jo,
        &f1(),
        &alice.id,
        &forged.line(),
        Some("wrong_log"),
    );
    c.finish();
}

// -----------------------------------------------------------------------------
// The compression boundary, the exact bytes, and a replay after adoption
// -----------------------------------------------------------------------------

/// S8: two fresh joins, one adopting dt-alice's answer as `Plain`, the other
/// the same kind of answer as `Deflate` (the statement covers the uncompressed
/// bytes, so the encoding is outside it). S8r: a second copy of the adopted
/// `Plain` answer is `stale_nonce`. S8p: dt-alice validly signs a log carried
/// as `Plain` text that is not `serde_json`'s own rendering of it; the joiner
/// hashes the exact bytes and adopts.
#[test]
fn dt20_s8_plain_and_deflate_each_adopt_and_a_replay_is_stale() {
    let (gov, Donors { mut alice, .. }) = world();
    let mut c = Case::new("s8");

    let mut jo1 = node(JO, &gov, &[f1()], &[ALICE]);
    let ask1 = poll_one(&mut jo1, &f1());
    let a1 = answer_ask(&mut alice, &ask1);
    signed_by(&a1, ALICE, "s8");
    c.report(
        "S8-native",
        format!("dt-alice's answer travels as {}", a1.encoding()),
    );
    let plain = a1.clone().with_log_bytes(&a1.log_bytes(), "Plain");
    expect_adoption(
        &mut c,
        "S8-plain",
        &mut jo1,
        &f1(),
        &alice.id,
        &plain.line(),
        &alice,
    );
    expect_refusal(
        &mut c,
        "S8r",
        &mut jo1,
        &f1(),
        &alice.id,
        &plain.line(),
        Some("stale_nonce"),
    );

    let mut jo2 = node(JO, &gov, &[f1()], &[ALICE]);
    let ask2 = poll_one(&mut jo2, &f1());
    c.check(
        "S8-distinct",
        ask2.nonce != ask1.nonce,
        "two fresh joiners' first nonces differ",
    );
    let a2 = answer_ask(&mut alice, &ask2);
    signed_by(&a2, ALICE, "s8");
    let deflate = a2.clone().with_log_bytes(&a2.log_bytes(), "Deflate");
    expect_adoption(
        &mut c,
        "S8-deflate",
        &mut jo2,
        &f1(),
        &alice.id,
        &deflate.line(),
        &alice,
    );

    let mut jo3 = node(JO, &gov, &[f1()], &[ALICE]);
    let ask3 = poll_one(&mut jo3, &f1());
    let a3 = answer_ask(&mut alice, &ask3);
    signed_by(&a3, ALICE, "s8");
    let pretty = serde_json::to_string_pretty(&a3.log_json()).unwrap_or_else(|e| stop("s8p", e));
    if pretty.as_bytes() == a3.log_bytes().as_slice() {
        stop("s8p", "the pretty rendering differs from the donor's bytes");
    }
    let exact = a3
        .clone()
        .with_log_bytes(pretty.as_bytes(), "Plain")
        .resigned(ALICE, |_| {});
    expect_adoption(
        &mut c,
        "S8p",
        &mut jo3,
        &f1(),
        &alice.id,
        &exact.line(),
        &alice,
    );
    c.finish();
}

/// S17 (with S5's frame): a relay sends a frame whose `log` alone is changed,
/// then forwards dt-alice's genuine answer with the same nonce.
#[test]
fn dt20_s17_forged_first_genuine_second() {
    let (gov, Donors { mut alice, .. }) = world();
    let mut c = Case::new("s17");
    let mut jo = node(JO, &gov, &[f1()], &[ALICE]);
    let ask = poll_one(&mut jo, &f1());
    let a = answer_ask(&mut alice, &ask);
    signed_by(&a, ALICE, "s17");
    let forged = a.clone().with_log_bytes(&changed_log(&a), &a.encoding());
    expect_refusal(
        &mut c,
        "S17",
        &mut jo,
        &f1(),
        &alice.id,
        &forged.line(),
        Some("log_mismatch"),
    );
    expect_adoption(
        &mut c,
        "S17-then",
        &mut jo,
        &f1(),
        &alice.id,
        &a.line(),
        &alice,
    );
    c.finish();
}
