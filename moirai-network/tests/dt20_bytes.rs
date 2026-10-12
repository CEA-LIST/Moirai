//! DT.20 oracle, the statement and the bytes beside it (vault
//! `spec/items/DT.20.md`, clauses 3 and 4; note 28 section 3.6 steps 3 to 8
//! and 10): the session (S12), the donor admitted at the joiner's heads (S6),
//! the signature (S10), the snapshot's and the log's hashes (S4, S5), bytes
//! that do not parse (T8), the frontier (T10); and a governed joiner refuses
//! an unsigned answer (DG) and refuses rather than skips the header check
//! when it has no hook (NH). In process (L2), crypto build, every node a
//! `GenericNode`, every frame a line.
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-network --test dt20_bytes -- --test-threads=1 --show-output
//! ```

mod dt20_common;

use dt20_common::*;

fn world() -> (Gov, Donors) {
    let gov = roster(&[ALICE, BOB]);
    let donors = donors(&gov, &[f1()], 2);
    (gov, donors)
}

/// S4: one byte of `snapshot_bytes` changed (the first digit of the text,
/// to the next digit), statement, signature and log untouched.
#[test]
fn dt20_s4_a_changed_snapshot_byte_is_snapshot_mismatch() {
    let (gov, Donors { mut alice, .. }) = world();
    let mut c = Case::new("s4");
    let mut jo = node(JO, &gov, &[f1()], &[ALICE]);
    let ask = poll_one(&mut jo, &f1());
    let a = answer_ask(&mut alice, &ask);
    signed_by(&a, ALICE, "s4");
    let text = a.snapshot_text();
    let i = text
        .find(|ch: char| ch.is_ascii_digit())
        .unwrap_or_else(|| stop("s4", "the snapshot text holds a digit"));
    let mut bytes = text.into_bytes();
    bytes[i] = b'0' + (bytes[i] - b'0' + 1) % 10;
    let forged = a
        .clone()
        .with_snapshot_text(&utf8(&bytes, "the edited snapshot"));
    expect_refusal(
        &mut c,
        "S4",
        &mut jo,
        &f1(),
        &alice.id,
        &forged.line(),
        Some("snapshot_mismatch"),
    );
    c.finish();
}

/// S5: only `log` changed (dt-alice's newest value in the exported log), in
/// the same encoding, with `snapshot_bytes`, the nonce and dt-alice's
/// signature preserved. The request stays outstanding (`S5-outstanding`).
#[test]
fn dt20_s5_a_changed_log_is_log_mismatch() {
    let (gov, Donors { mut alice, .. }) = world();
    let mut c = Case::new("s5");
    let mut jo = node(JO, &gov, &[f1()], &[ALICE]);
    let ask = poll_one(&mut jo, &f1());
    let a = answer_ask(&mut alice, &ask);
    signed_by(&a, ALICE, "s5");
    let forged = a.clone().with_log_bytes(&changed_log(&a), &a.encoding());
    if forged.snapshot_text() != a.snapshot_text()
        || forged.statement_bytes() != a.statement_bytes()
    {
        stop("s5", "only the log changes");
    }
    expect_refusal(
        &mut c,
        "S5",
        &mut jo,
        &f1(),
        &alice.id,
        &forged.line(),
        Some("log_mismatch"),
    );
    c.finish();
}

/// S10: the statement's bytes as dt-alice wrote them, the signature replaced by
/// dt-alice's signature over the same field bytes under the v2 model domain.
#[test]
fn dt20_s10_a_signature_under_another_domain_is_bad_signature() {
    let (gov, Donors { mut alice, .. }) = world();
    let mut c = Case::new("s10");
    let mut jo = node(JO, &gov, &[f1()], &[ALICE]);
    let ask = poll_one(&mut jo, &f1());
    let a = answer_ask(&mut alice, &ask);
    signed_by(&a, ALICE, "s10");
    let statement = a
        .statement_bytes()
        .unwrap_or_else(|| stop("s10", "a statement"));
    let mut cross = MODEL_V2_DOMAIN.to_vec();
    cross.extend_from_slice(&statement[TRANSFER_DOMAIN.len()..]);
    let signature = sign_bytes(ALICE, &cross);
    if verifies(ALICE, &statement, &signature) {
        stop(
            "s10",
            "the model-domain signature does not verify over the statement",
        );
    }
    let forged = a.clone().with_statement(&statement, &signature);
    expect_refusal(
        &mut c,
        "S10",
        &mut jo,
        &f1(),
        &alice.id,
        &forged.line(),
        Some("bad_signature"),
    );
    c.finish();
}

/// T8: dt-alice validly signs a response whose snapshot bytes do not parse
/// as a snapshot (their hash and length match the statement).
#[test]
fn dt20_t8_bytes_that_do_not_parse_are_unreadable() {
    let (gov, Donors { mut alice, .. }) = world();
    let mut c = Case::new("t8");
    let mut jo = node(JO, &gov, &[f1()], &[ALICE]);
    let ask = poll_one(&mut jo, &f1());
    let a = answer_ask(&mut alice, &ask);
    signed_by(&a, ALICE, "t8");
    let forged = a
        .clone()
        .with_snapshot_text(r#"{"dt20":"not a snapshot"}"#)
        .resigned(ALICE, |_| {});
    signed_by(&forged, ALICE, "t8");
    expect_refusal(
        &mut c,
        "T8",
        &mut jo,
        &f1(),
        &alice.id,
        &forged.line(),
        Some("unreadable"),
    );
    c.finish();
}

/// T10: dt-alice validly signs a statement whose frontier counts one more of
/// her own operations than her snapshot's donor row.
#[test]
fn dt20_t10_a_frontier_the_snapshot_does_not_have_is_frontier_mismatch() {
    let (gov, Donors { mut alice, .. }) = world();
    let mut c = Case::new("t10");
    let mut jo = node(JO, &gov, &[f1()], &[ALICE]);
    let ask = poll_one(&mut jo, &f1());
    let a = answer_ask(&mut alice, &ask);
    let st = signed_by(&a, ALICE, "t10");
    let mine = key_bytes(ALICE);
    if !st.frontier.iter().any(|(k, n)| *k == mine && *n > 0) {
        stop("t10", "dt-alice's statement counts her own operations");
    }
    let forged = a.clone().resigned(ALICE, |st| {
        for entry in st.frontier.iter_mut() {
            if entry.0 == mine {
                entry.1 += 1;
            }
        }
    });
    expect_refusal(
        &mut c,
        "T10",
        &mut jo,
        &f1(),
        &alice.id,
        &forged.line(),
        Some("frontier_mismatch"),
    );
    c.finish();
}

/// S12: dt-alice's key reused in a second session; her node there validly
/// signs an answer to dt-jo's request naming that session. Then her answer
/// in this session is adopted.
#[test]
fn dt20_s12_a_statement_for_another_session_is_wrong_session() {
    let (gov, Donors { mut alice, .. }) = world();
    let mut c = Case::new("s12");
    let other = second_session(&[ALICE, BOB]);
    let mut alice2 = node(ALICE, &other, &[f1()], &[]);
    open_document(&mut alice2, &f1());
    write_all(&mut alice2, &f1(), &[171, 172]);
    let mut jo = node(JO, &gov, &[f1()], &[ALICE]);
    let ask = poll_one(&mut jo, &f1());
    let x = answer(&mut alice2, &jo.id, &f1(), &ask.nonce);
    let st = signed_by(&x, ALICE, "s12");
    if st.session == session_bytes(jo.plane()) || st.session != session_bytes(alice2.plane()) {
        stop(
            "s12",
            "the second node's statement names its own session, not dt-jo's",
        );
    }
    expect_refusal(
        &mut c,
        "S12",
        &mut jo,
        &f1(),
        &alice.id,
        &x.line(),
        Some("wrong_session"),
    );
    let a = answer_ask(&mut alice, &ask);
    expect_adoption(
        &mut c,
        "S12-then",
        &mut jo,
        &f1(),
        &alice.id,
        &a.line(),
        &alice,
    );
    c.finish();
}

/// S6: dt-xavier, never approved, holds F1 (dt-alice's writes reached him) and
/// answers, with his own valid signature, a request the harness made dt-jo
/// send him.
#[test]
fn dt20_s6_an_unadmitted_donor_is_donor_not_admitted() {
    let gov = roster(&[ALICE, BOB]);
    let mut c = Case::new("s6");
    let mut alice = node(ALICE, &gov, &[f1()], &[]);
    let mut xavier = node(XAVIER, &gov, &[f1()], &[]);
    open_document(&mut alice, &f1());
    write_all(&mut alice, &f1(), &[101, 102]);
    flood(&mut alice, &mut [&mut xavier]);
    if xavier.value(&f1()) != alice.value(&f1()) {
        stop("s6", "dt-xavier holds F1 as dt-alice wrote it");
    }
    let mut jo = node(JO, &gov, &[f1()], &[]);
    let ask = ask_from(&mut jo, &f1(), &xavier.id);
    if ask.to.as_deref() != Some(xavier.id.as_str()) {
        stop("s6", "the harness's request goes to dt-xavier");
    }
    let x = answer_ask(&mut xavier, &ask);
    signed_by(&x, XAVIER, "s6");
    expect_refusal(
        &mut c,
        "S6",
        &mut jo,
        &f1(),
        &xavier.id,
        &x.line(),
        Some("donor_not_admitted"),
    );
    c.finish();
}

/// DG: dt-alice's answer to the active request with its statement and
/// signature removed. Refused (the reason is reported), and the request it did
/// not consume is then answered and adopted.
#[test]
fn dt20_dg_a_governed_joiner_refuses_an_unsigned_answer() {
    let (gov, Donors { mut alice, .. }) = world();
    let mut c = Case::new("dg");
    let mut jo = node(JO, &gov, &[f1()], &[ALICE]);
    let ask = poll_one(&mut jo, &f1());
    let a = answer_ask(&mut alice, &ask);
    signed_by(&a, ALICE, "dg");
    let unsigned = a.clone().unsigned();
    let before = refusals(&jo, &f1());
    expect_refusal(
        &mut c,
        "DG",
        &mut jo,
        &f1(),
        &alice.id,
        &unsigned.line(),
        None,
    );
    c.report(
        "DG-reason",
        format!("{:?} before, {:?} after", before, refusals(&jo, &f1())),
    );
    expect_adoption(
        &mut c,
        "DG-then",
        &mut jo,
        &f1(),
        &alice.id,
        &a.line(),
        &alice,
    );
    c.finish();
}

/// NH: a governed joiner with no header hook refuses dt-alice's genuine answer
/// rather than skipping step 9 (note 28 section 3.6, the interpreter hook).
#[test]
fn dt20_nh_a_governed_joiner_without_the_hook_refuses() {
    let (gov, Donors { mut alice, .. }) = world();
    let mut c = Case::new("nh");
    let mut jo = bare_node(JO, &gov, &[f1()], &[ALICE]);
    let ask = poll_one(&mut jo, &f1());
    let a = answer_ask(&mut alice, &ask);
    signed_by(&a, ALICE, "nh");
    let before = refusals(&jo, &f1());
    expect_refusal(&mut c, "NH", &mut jo, &f1(), &alice.id, &a.line(), None);
    c.report(
        "NH-reason",
        format!("{:?} before, {:?} after", before, refusals(&jo, &f1())),
    );
    c.finish();
}
