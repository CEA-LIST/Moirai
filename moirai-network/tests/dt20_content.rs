//! DT.20 oracle, what the transfer carries (vault `spec/items/DT.20.md`,
//! clauses 1, 5 and 6; note 28 section 3.6 steps 9, 11, 12 and 14, section
//! 3.7): the valid join (V), the header, rules and table against the request
//! (S13, S14), the effective mask (S11, S16, and a donor whose table holds a
//! stranger), the suffix under DT.18's v2 domain (S9), a positive join after
//! compaction (S15), the joiner ahead (S19) and a pending invitee under
//! R1m-f-p (S20; note 30 section 7). In process (L2), crypto build, every node
//! a `GenericNode`, every frame a line.
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-network --test dt20_content -- --test-threads=1 --show-output
//! ```

mod dt20_common;

use dt20_common::*;
use serde_json::Value;

// -----------------------------------------------------------------------------
// V: the valid join
// -----------------------------------------------------------------------------

/// dt-jo asks dt-alice for F1 and adopts her answer. The statement she signs is
/// the one note 28 section 3.4 lays out, field by field, against the oracle's
/// own writer; the joiner then serves what dt-alice and dt-bob serve, and asks
/// dt-alice for a delta.
#[test]
fn dt20_v_the_valid_join() {
    let gov = roster(&[ALICE, BOB]);
    let Donors { mut alice, mut bob } = donors(&gov, &[f1()], 2);
    let mut c = Case::new("v");
    let mut jo = node(JO, &gov, &[f1()], &[ALICE]);
    let ask = poll_one(&mut jo, &f1());
    let a = answer_ask(&mut alice, &ask);
    c.report(
        "V-frame",
        format!(
            "the response line is {} bytes ({})",
            a.line().len(),
            a.encoding()
        ),
    );

    // The statement, against what the oracle knows independently.
    let (bytes, signature) = (
        a.statement_bytes().unwrap_or_default(),
        a.signature().unwrap_or([0; 64]),
    );
    c.check(
        "V-signature",
        verifies(ALICE, &bytes, &signature),
        "dt-alice's signature verifies over the statement bytes",
    );
    let expected = Statement {
        requester: key_bytes(JO),
        donor: key_bytes(ALICE),
        nonce: ask.nonce,
        log_id: f1().as_str().to_owned(),
        rules: fixture_rules(),
        session: session_bytes(jo.plane()),
        heads: heads_bytes(alice.plane()),
        frontier: delivered_frontier(&alice, &f1()),
        snapshot_sha: sha256(a.snapshot_text().as_bytes()),
        snapshot_len: a.snapshot_text().len() as u64,
        log_sha: sha256(&a.log_bytes()),
        log_len: a.log_bytes().len() as u64,
    };
    let read = Statement::decode(&bytes);
    c.check(
        "V-statement",
        bytes == expected.encode(),
        format!(
            "the statement is the oracle's encoding of the expected fields: {}; read back: {read:?}",
            bytes == expected.encode()
        ),
    );
    c.check(
        "V-log",
        a.log_json()
            == serde_json::from_str::<Value>(&export_text(&alice, &f1())).unwrap_or_default(),
        "the uncompressed log bytes are dt-alice's exported F1",
    );
    let mask = a.effective_mask();
    let counts = |who: &str| mask.iter().any(|(id, counted)| id == who && *counted);
    c.check(
        "V-mask",
        a.carries_mask()
            && counts(&alice.id)
            && counts(&bob.id)
            && mask
                .iter()
                .all(|(id, counted)| !counted || *id == alice.id || *id == bob.id || *id == jo.id),
        format!(
            "the snapshot carries a mask that counts dt-alice and dt-bob and no one else but dt-jo: {:?}",
            mask.iter().map(|(id, m)| (short(id), *m)).collect::<Vec<_>>()
        ),
    );

    let sent = expect_adoption(&mut c, "V", &mut jo, &f1(), &alice.id, &a.line(), &alice);
    c.check(
        "V-sync",
        syncs_to(&sent, &alice.id, &f1()) == 1,
        format!(
            "{} SyncRequest frame(s) for F1 to dt-alice; frames written: {:?}",
            syncs_to(&sent, &alice.id, &f1()),
            sent.iter().map(Sent::kind).collect::<Vec<_>>()
        ),
    );
    alice.hand(&jo.id, &sent);
    let delta = alice.take();
    jo.hand(&alice.id, &delta);
    let (j, al, b) = (jo.value(&f1()), alice.value(&f1()), bob.value(&f1()));
    c.check(
        "V-served",
        j == al && al == b && !j.is_empty(),
        format!("served F1: dt-jo {j:?}, dt-alice {al:?}, dt-bob {b:?}"),
    );
    c.check(
        "V-refused-zero",
        refusals(&jo, &f1()).values().sum::<u64>() == 0,
        format!("dt-jo's refusals for F1: {:?}", refusals(&jo, &f1())),
    );
    c.report(
        "V-witness",
        format!(
            "dt-jo's readiness witness: {:?}",
            jo.log(&f1()).issue_witness()
        ),
    );
    // bob is read above; keep him alive to the end.
    let _ = &mut bob;
    c.finish();
}

// -----------------------------------------------------------------------------
// Step 9: header, rules and table
// -----------------------------------------------------------------------------

/// The exported log with its header edited by `edit`.
fn with_header(a: &Response, edit: impl FnOnce(&mut Value)) -> Vec<u8> {
    let mut log = a.log_json();
    if !log["header"].is_object() {
        stop("forge", "the exported log carries a header");
    }
    edit(&mut log["header"]);
    serde_json::to_vec(&log).unwrap_or_else(|e| stop("forge", e))
}

/// S13: dt-alice validly signs a response whose log's header names F2. S14:
/// one whose retained descriptor hashes to another rules digest than the
/// header's and the statement's (`rules_mismatch`), and one whose table is not
/// the table rebuilt from the descriptor (`table_mismatch`). One request, three
/// refusals, then the genuine answer is adopted.
#[test]
fn dt20_s13_s14_header_rules_and_table() {
    let gov = roster(&[ALICE, BOB]);
    let Donors { mut alice, .. } = donors(&gov, &[f1()], 2);
    let mut c = Case::new("s13-s14");
    let mut jo = node(JO, &gov, &[f1()], &[ALICE]);
    let ask = poll_one(&mut jo, &f1());
    let a = answer_ask(&mut alice, &ask);
    signed_by(&a, ALICE, "s13");
    let enc = a.encoding();

    let s13 = a
        .clone()
        .with_log_bytes(
            &with_header(&a, |h| h["document_id"] = Value::from(f2().as_str())),
            &enc,
        )
        .resigned(ALICE, |_| {});
    expect_refusal(
        &mut c,
        "S13",
        &mut jo,
        &f1(),
        &alice.id,
        &s13.line(),
        Some("wrong_header_id"),
    );

    let other_rules = DESCRIPTOR.replace(r#""answer":"String""#, r#""answer":"Integer""#);
    if other_rules == DESCRIPTOR {
        stop("s14", "the descriptor edit changes the descriptor");
    }
    let s14a = a
        .clone()
        .with_log_bytes(
            &with_header(&a, |h| h["descriptor"] = Value::from(other_rules.as_str())),
            &enc,
        )
        .resigned(ALICE, |_| {});
    expect_refusal(
        &mut c,
        "S14a",
        &mut jo,
        &f1(),
        &alice.id,
        &s14a.line(),
        Some("rules_mismatch"),
    );

    let s14b = a
        .clone()
        .with_log_bytes(
            &with_header(&a, |h| {
                if let Some(table) = h["table"].as_array_mut() {
                    table.pop();
                }
            }),
            &enc,
        )
        .resigned(ALICE, |_| {});
    expect_refusal(
        &mut c,
        "S14b",
        &mut jo,
        &f1(),
        &alice.id,
        &s14b.line(),
        Some("table_mismatch"),
    );

    expect_adoption(
        &mut c,
        "S14-then",
        &mut jo,
        &f1(),
        &alice.id,
        &a.line(),
        &alice,
    );
    c.finish();
}

// -----------------------------------------------------------------------------
// Step 11: the effective mask
// -----------------------------------------------------------------------------

/// dt-alice's table holds dt-xavier (his state request interned him, and a
/// later round grew her F1's rows), whom her plane masks. S11: dt-alice validly
/// signs a snapshot whose mask counts him. S16: one whose mask simply omits his
/// entry, which adoption would read as counted. Both `mask_disagrees`. Then
/// her genuine answer, which masks him, is adopted, and he is not counted at
/// dt-jo (V-stranger).
#[test]
fn dt20_s11_s16_masks_and_a_donor_whose_table_holds_a_stranger() {
    let gov = roster(&[ALICE, BOB]);
    let Donors { mut alice, mut bob } = donors(&gov, &[f1()], 1);
    let mut c = Case::new("s11-s16");
    answer(&mut alice, &pid(XAVIER), &f1(), &[0x58; 32]);
    write_all(&mut alice, &f1(), &[181]);
    flood(&mut alice, &mut [&mut bob]);
    let mut jo = node(JO, &gov, &[f1()], &[ALICE]);
    let ask = poll_one(&mut jo, &f1());
    let a = answer_ask(&mut alice, &ask);
    signed_by(&a, ALICE, "s11");
    let mask = a.effective_mask();
    let x = pid(XAVIER);
    let xi = mask
        .iter()
        .position(|(id, _)| *id == x)
        .unwrap_or_else(|| stop("s11", "dt-alice's snapshot names dt-xavier"));
    c.check(
        "V-stranger-mask",
        a.carries_mask() && !mask[xi].1,
        format!("dt-alice's snapshot mask: {mask:?}"),
    );

    let mut counted: Vec<bool> = mask.iter().map(|(_, m)| *m).collect();
    counted[xi] = true;
    let s11 = a
        .clone()
        .with_snapshot_text(&with_mask(&a.snapshot_text(), &counted))
        .resigned(ALICE, |_| {});
    expect_refusal(
        &mut c,
        "S11",
        &mut jo,
        &f1(),
        &alice.id,
        &s11.line(),
        Some("mask_disagrees"),
    );

    let allowed_after = mask[xi + 1..]
        .iter()
        .all(|(id, _)| *id == jo.id || *id == alice.id || *id == bob.id);
    if !allowed_after {
        stop(
            "s16",
            "every entry after dt-xavier's is dt-jo's or a writer's",
        );
    }
    let truncated: Vec<bool> = mask[..xi].iter().map(|(_, m)| *m).collect();
    let s16 = a
        .clone()
        .with_snapshot_text(&with_mask(&a.snapshot_text(), &truncated))
        .resigned(ALICE, |_| {});
    expect_refusal(
        &mut c,
        "S16",
        &mut jo,
        &f1(),
        &alice.id,
        &s16.line(),
        Some("mask_disagrees"),
    );

    expect_adoption(
        &mut c,
        "V-stranger",
        &mut jo,
        &f1(),
        &alice.id,
        &a.line(),
        &alice,
    );
    let r = jo.row(&f1(), XAVIER);
    c.check(
        "V-stranger-row",
        r != Row::Counted,
        format!("dt-xavier's row in dt-jo's adopted F1: {r:?}"),
    );
    c.finish();
}

/// S19, the joiner ahead: dt-jo's plane holds `Approve(carol)`, dt-alice's
/// does not, and dt-alice's snapshot masks dt-carol's row. Adopted, and
/// dt-carol's row is counted at dt-jo right after install, before any later
/// governance apply.
#[test]
fn dt20_s19_the_joiner_ahead_counts_the_row_the_donor_masked() {
    let gov = roster(&[ALICE, BOB]);
    let Donors { mut alice, mut bob } = donors(&gov, &[f1()], 1);
    let mut c = Case::new("s19");
    answer(&mut alice, &pid(CAROL), &f1(), &[0x43; 32]);
    write_all(&mut alice, &f1(), &[191]);
    flood(&mut alice, &mut [&mut bob]);
    let approve_carol = approve_after_roster(&gov, CAROL);
    let mut jo = node(JO, &gov, &[f1()], &[ALICE]);
    jo.apply(&[&approve_carol]);
    let ask = poll_one(&mut jo, &f1());
    let a = answer_ask(&mut alice, &ask);
    signed_by(&a, ALICE, "s19");
    let carol_masked = a
        .effective_mask()
        .iter()
        .any(|(id, counted)| *id == pid(CAROL) && !counted);
    if !carol_masked {
        stop(
            "s19",
            format!(
                "dt-alice's snapshot masks dt-carol: {:?}",
                a.effective_mask()
            ),
        );
    }
    let applied_before = jo.plane().applied();
    expect_adoption(&mut c, "S19", &mut jo, &f1(), &alice.id, &a.line(), &alice);
    let r = jo.row(&f1(), CAROL);
    c.check(
        "S19-row",
        r == Row::Counted && jo.plane().applied() == applied_before,
        format!(
            "dt-carol's row at dt-jo right after install: {r:?}; governance applies since: {}",
            jo.plane().applied() - applied_before
        ),
    );
    c.finish();
}

/// S20, a pending invitee under R1m-f-p (note 30 section 7): dt-carol holds a
/// standing invitation, not approved, at dt-jo's heads and at dt-alice's, and
/// dt-alice's snapshot counts her row. Adopted, with dt-carol counted at dt-jo
/// after install.
#[test]
fn dt20_s20_a_pending_invitees_row_is_adopted_and_counted() {
    let gov = roster(&[ALICE, BOB]);
    let Donors { mut alice, mut bob } = donors(&gov, &[f1()], 1);
    let mut c = Case::new("s20");
    alice.apply(&[&gov.invite_carol]);
    bob.apply(&[&gov.invite_carol]);
    write_all(&mut alice, &f1(), &[201]);
    flood(&mut alice, &mut [&mut bob]);
    let mut jo = node(JO, &gov, &[f1()], &[ALICE]);
    jo.apply(&[&gov.invite_carol]);
    let ask = poll_one(&mut jo, &f1());
    let a = answer_ask(&mut alice, &ask);
    signed_by(&a, ALICE, "s20");
    let carol_counted = a
        .effective_mask()
        .iter()
        .any(|(id, counted)| *id == pid(CAROL) && *counted);
    if !carol_counted {
        stop(
            "s20",
            format!(
                "dt-alice's snapshot counts dt-carol: {:?}",
                a.effective_mask()
            ),
        );
    }
    expect_adoption(&mut c, "S20", &mut jo, &f1(), &alice.id, &a.line(), &alice);
    let r = jo.row(&f1(), CAROL);
    c.check(
        "S20-row",
        r == Row::Counted,
        format!("dt-carol's row at dt-jo after install: {r:?}"),
    );
    c.finish();
}

// -----------------------------------------------------------------------------
// Step 12: the suffix under DT.18's v2 domain
// -----------------------------------------------------------------------------

/// S9: dt-alice alone writes F1 and F2 (dt-bob, counted, acknowledges nothing,
/// so each suffix is the whole history). Her answer to dt-jo's F1 request
/// carries, in place of F1's entry for 102, F2's entry for 152 (same writer,
/// sequence, Lamport stamp, version and cut), and she validly signs the
/// edited snapshot, so steps 1 to 11 pass: `suffix_signature`.
#[test]
fn dt20_s9_a_readdressed_suffix_event_is_suffix_signature() {
    let gov = roster(&[ALICE, BOB]);
    let mut c = Case::new("s9");
    let mut alice = node(ALICE, &gov, &[f1(), f2()], &[]);
    open_document(&mut alice, &f1());
    open_document(&mut alice, &f2());
    write_all(&mut alice, &f1(), &[101, 102, 103]);
    write_all(&mut alice, &f2(), &[151, 152, 153]);
    alice.take();
    let mut jo = node(JO, &gov, &[f1()], &[ALICE]);
    let ask = poll_one(&mut jo, &f1());
    let a = answer_ask(&mut alice, &ask);
    signed_by(&a, ALICE, "s9");
    let b = answer(&mut alice, &pid(CAROL), &f2(), &[0x39; 32]);
    let foreign = suffix_entry_json(&b.line(), 152);
    let mine = suffix_entry_json(&a.line(), 102);
    let same = ["idx", "seq", "lamport", "origin", "version", "gref"];
    if fields_json(&foreign, &same) != fields_json(&mine, &same)
        || foreign.get("signature") == mine.get("signature")
    {
        stop(
            "s9",
            "F2's entry for 152 has the identity, clock and cut of F1's for 102, and its own signature",
        );
    }
    let swapped = Response::parse(&swap_suffix_entry(&a.line(), 102, &foreign));
    let forged = swapped.resigned(ALICE, |_| {});
    expect_refusal(
        &mut c,
        "S9",
        &mut jo,
        &f1(),
        &alice.id,
        &forged.line(),
        Some("suffix_signature"),
    );
    expect_adoption(
        &mut c,
        "S9-then",
        &mut jo,
        &f1(),
        &alice.id,
        &a.line(),
        &alice,
    );
    c.finish();
}

// -----------------------------------------------------------------------------
// S15: a positive join after compaction
// -----------------------------------------------------------------------------

/// dt-alice and dt-bob write enough rounds that F1's opening operation is
/// stable and gone from dt-alice's suffix; dt-jo joins; dt-jo, dt-alice and
/// dt-bob then serve the same F1.
#[test]
fn dt20_s15_a_join_after_compaction() {
    let gov = roster(&[ALICE, BOB]);
    let Donors { mut alice, mut bob } = donors(&gov, &[f1()], 4);
    let mut c = Case::new("s15");
    let mut jo = node(JO, &gov, &[f1()], &[ALICE]);
    let ask = poll_one(&mut jo, &f1());
    let a = answer_ask(&mut alice, &ask);
    signed_by(&a, ALICE, "s15");
    let install = install_value(&f1());
    let suffix_ops: Vec<i64> = snapshot_of_line(&a.line())
        .outbox()
        .iter()
        .map(|e| e.op().0)
        .collect();
    if suffix_ops.contains(&install) || !a.log_json()["header"].is_object() {
        stop(
            "s15",
            format!(
                "the opening operation is compacted away and the header is in the log: suffix {suffix_ops:?}"
            ),
        );
    }
    c.report("S15-suffix", format!("dt-alice's suffix: {suffix_ops:?}"));
    let sent = expect_adoption(&mut c, "S15", &mut jo, &f1(), &alice.id, &a.line(), &alice);
    alice.hand(&jo.id, &sent);
    let delta = alice.take();
    jo.hand(&alice.id, &delta);
    let (j, al, b) = (jo.value(&f1()), alice.value(&f1()), bob.value(&f1()));
    c.check(
        "S15-served",
        j == al && al == b && !j.is_empty(),
        format!("served F1: dt-jo {j:?}, dt-alice {al:?}, dt-bob {b:?}"),
    );
    let _ = &mut bob;
    c.finish();
}
