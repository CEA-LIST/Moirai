//! GV.11 L2 checks (vault spec/items/GV.11.md): a governed joiner adopts a transferred state of
//! model log M only from a donor that is a member of its fold, in signed mode only under the donor's
//! signed statement over the exact snapshot and log, for this requester, log and session, and only
//! when no carried cut is one its fold refutes (nor, signed, an event the snapshot carries lacks its
//! writer's proven signature). A refused transfer changes nothing in M, is named and counted on G's
//! read-out, and the same joiner then adopts an honest member's transfer. The Detune line's dt20
//! cases (S3 to S6, S10, S12, S17, T2, T10, DG, V) under plain names, without its nonce ones. The
//! rules digest has its own file, gv11_rules.rs. Shared world and contract: tests/gv11/world.rs.
#![cfg(feature = "network")]

#[path = "../../adapters/interp/tests/nw31p/common.rs"]
mod common;
#[path = "gv11/world.rs"]
mod world;

use common::{LOG as M, OTHER, json, open_op};
use moirai_governance::policy::Role;
use moirai_interp::testing::{JSON_DESCRIPTOR, class_slot, feature_slot};
use moirai_interp::{InstanceOp, LeafOp, ModelOp, Scalar};
use moirai_netstack::{LogPayload, Opaque, ReplicaFactory, ReplicaPort};
use moirai_semantics::{from_descriptor, metamodel_digest};
use serde_json::Value;
use world::*;

/// The snapshot keys a governed donor carried at d0114ba.
const BASE_KEYS: [&str; 5] = ["delivered", "rows", "stable", "outbox", "cuts"];

/// DT.20's S6: a donor the joiner's fold never admitted serves its genuine state of M (the same
/// ops a member holds); j refuses it, then adopts member b's.
#[test]
fn gv11_lite_a_non_member_donor_is_refused_then_a_member_is_adopted() {
    let mut w = world(Mode::Lite);
    let (j, x) = (&mut w.j, &mut w.x);
    let parts = served(x, &j.id.clone());
    let from = x.id.clone();
    assert_refused(
        j,
        &from,
        parts,
        "donor_not_admitted",
        1,
        "lite, x never admitted",
    );
    assert_adopted(&mut w.j, &mut w.b, "lite, member b after x");
}

/// S6 under signed: x, never admitted, signs its genuine state of M; j refuses it, then adopts b's.
#[test]
fn gv11_signed_a_non_member_donor_is_refused_then_a_member_is_adopted() {
    let mut w = world(Mode::Signed);
    let jid = w.j.id.clone();
    let parts = served(&mut w.x, &jid);
    let from = w.x.id.clone();
    assert_refused(
        &mut w.j,
        &from,
        parts,
        "donor_not_admitted",
        1,
        "signed, x never admitted",
    );
    assert_adopted(&mut w.j, &mut w.b, "signed, member b after x");
}

/// S6, a donor admitted and then revoked in j's fold, which has not heard its revoke: c signs its
/// genuine state; j refuses it, then adopts b's.
#[test]
fn gv11_signed_a_revoked_donor_is_refused_then_a_member_is_adopted() {
    let mut w = world(Mode::Signed);
    let revocation = revoke(&mut w.a, "c");
    g_take(&mut w.j, "a", &revocation);
    let jid = w.j.id.clone();
    let parts = served(&mut w.c, &jid);
    let from = w.c.id.clone();
    assert_refused(
        &mut w.j,
        &from,
        parts,
        "donor_not_admitted",
        1,
        "signed, c revoked",
    );
    assert_adopted(&mut w.j, &mut w.b, "signed, member b after c");
}

/// DT.20's S5: member b's transfer with its log altered (key a2 renamed zz, the rest of the log
/// and the snapshot untouched). j refuses it, then adopts b's unaltered transfer.
#[test]
fn gv11_signed_an_altered_log_from_a_member_is_refused() {
    let mut w = world(Mode::Signed);
    let (jid, b) = (w.j.id.clone(), w.b.id.clone());
    let (snapshot, log) = served(&mut w.b, &jid);
    let log = renamed(&log);
    assert_refused(
        &mut w.j,
        &b,
        (snapshot, log),
        "log_mismatch",
        1,
        "b's log, a2 renamed zz",
    );
    assert_adopted(
        &mut w.j,
        &mut w.b,
        "signed, b's unaltered transfer after the altered log",
    );
}

/// DT.20's S4: member b's transfer with one carried cut dropped from its snapshot. j refuses it,
/// then adopts b's unaltered transfer.
#[test]
fn gv11_signed_an_altered_snapshot_from_a_member_is_refused() {
    let mut w = world(Mode::Signed);
    let (jid, b) = (w.j.id.clone(), w.b.id.clone());
    let (mut snapshot, log) = served(&mut w.b, &jid);
    let cuts = snapshot["cuts"]
        .as_array_mut()
        .expect("set-up: b's snapshot carries its cuts");
    assert!(
        cuts.len() > 1,
        "set-up: b's snapshot carries {} cuts",
        cuts.len()
    );
    cuts.pop();
    assert_refused(
        &mut w.j,
        &b,
        (snapshot, log),
        "snapshot_mismatch",
        1,
        "b's snapshot less one cut",
    );
    assert_adopted(
        &mut w.j,
        &mut w.b,
        "signed, b's unaltered transfer after the altered snapshot",
    );
}

/// DT.20's DG: member b's transfer with every snapshot key d0114ba did not carry removed, so it
/// holds no statement. j refuses it, then adopts b's unaltered transfer.
#[test]
fn gv11_signed_a_transfer_without_a_statement_is_refused() {
    let mut w = world(Mode::Signed);
    let (jid, b) = (w.j.id.clone(), w.b.id.clone());
    let (mut snapshot, log) = served(&mut w.b, &jid);
    let fields = snapshot
        .as_object_mut()
        .expect("set-up: a snapshot is an object");
    fields.retain(|key, _| BASE_KEYS.contains(&key.as_str()));
    assert_eq!(
        fields.len(),
        BASE_KEYS.len(),
        "set-up: b's snapshot lacks a key d0114ba carried"
    );
    assert_refused(
        &mut w.j,
        &b,
        (snapshot, log),
        "bad_signature",
        1,
        "b's transfer, no statement",
    );
    assert_adopted(
        &mut w.j,
        &mut w.b,
        "signed, b's unaltered transfer after the unsigned one",
    );
}

/// `log` with key a2 renamed zz.
fn renamed(log: &LogPayload) -> LogPayload {
    let text = log_text(log);
    assert!(
        text.contains("\"a2\""),
        "set-up: the log does not name key a2"
    );
    with_log_text(log, &text.replace("\"a2\"", "\"zz\""))
}

/// A statement that is not the sender's: b's unaltered transfer arrives as from a, an admitted
/// member that did not sign it. j refuses it, then adopts b's as from b.
#[test]
fn gv11_signed_a_statement_by_another_member_is_refused() {
    let mut w = world(Mode::Signed);
    let (jid, a) = (w.j.id.clone(), w.a.id.clone());
    let parts = served(&mut w.b, &jid);
    assert_refused(
        &mut w.j,
        &a,
        parts,
        "wrong_donor",
        1,
        "b's transfer sent as from a",
    );
    assert_adopted(
        &mut w.j,
        &mut w.b,
        "signed, b's transfer as from b after the one as from a",
    );
}

/// DT.20's T2: b's genuine transfer to k, replayed to j.
#[test]
fn gv11_signed_a_statement_for_another_requester_is_refused() {
    let mut w = world(Mode::Signed);
    let (kid, b) = (w.k.id.clone(), w.b.id.clone());
    let parts = served(&mut w.b, &kid);
    assert_refused(
        &mut w.j,
        &b,
        parts,
        "wrong_requester",
        1,
        "b's transfer to k, replayed to j",
    );
    assert_adopted(
        &mut w.j,
        &mut w.b,
        "signed, b's transfer to j after the one to k",
    );
}

/// DT.20's S3: b's genuine transfer of another log, replayed on M.
#[test]
fn gv11_signed_a_statement_for_another_log_is_refused() {
    let mut w = world(Mode::Signed);
    let (jid, b) = (w.j.id.clone(), w.b.id.clone());
    let mut other = w.b.factory.open(OTHER, &b, &[b.clone()]);
    other
        .submit(json(&open_op()))
        .unwrap_or_else(|e| panic!("set-up: b refused the Install of {OTHER}: {e}"));
    let parts = other
        .state_transfer(&jid)
        .expect("set-up: b offers a transfer of the other log")
        .unwrap_or_else(|e| panic!("set-up: b refused a transfer of the other log: {e}"));
    assert_refused(
        &mut w.j,
        &b,
        parts,
        "wrong_log",
        1,
        "b's transfer of another log, on M",
    );
    assert_adopted(
        &mut w.j,
        &mut w.b,
        "signed, b's transfer of M after the other log's",
    );
}

/// DT.20's S12: the same keys in a second session; b's genuine transfer of its M there, replayed.
#[test]
fn gv11_signed_a_statement_of_another_session_is_refused() {
    let mut w = world(Mode::Signed);
    let mut second = world_in(Mode::Signed, "gv11-second");
    let (jid, b) = (w.j.id.clone(), w.b.id.clone());
    let parts = served(&mut second.b, &jid);
    assert_refused(
        &mut w.j,
        &b,
        parts,
        "wrong_session",
        1,
        "b's transfer in another session",
    );
    assert_adopted(
        &mut w.j,
        &mut w.b,
        "signed, b's transfer in this session after the other's",
    );
}

/// DT.20's S10: b's statement under b's signature over the same fields in the model domain; then
/// an altered log with b's statement fitted to it, signed by x, whose key is not the donor's.
#[test]
fn gv11_signed_a_signature_of_another_domain_or_key_is_refused() {
    let mut w = world(Mode::Signed);
    let (jid, b) = (w.j.id.clone(), w.b.id.clone());
    let (genuine, log) = served(&mut w.b, &jid);
    let mut cross = MODEL_V2_DOMAIN.to_vec();
    cross.extend_from_slice(&statement(&genuine)[TRANSFER_DOMAIN.len()..]);
    let mut other_domain = genuine.clone();
    other_domain["transfer"]["signature"] = Value::from(hex(&key("b").sign(&cross).to_bytes()));
    assert_refused(
        &mut w.j,
        &b,
        (other_domain, log.clone()),
        "bad_signature",
        1,
        "b's signature under the model domain",
    );
    let altered = renamed(&log);
    let other_key = resigned(genuine, &altered, "x", |_| {});
    assert_refused(
        &mut w.j,
        &b,
        (other_key, altered),
        "bad_signature",
        2,
        "b's statement signed by x",
    );
    assert_adopted(
        &mut w.j,
        &mut w.b,
        "signed, b's unaltered transfer after the two",
    );
}

/// DT.20's T10: b validly signs a frontier that counts one op more than its snapshot.
#[test]
fn gv11_signed_a_frontier_the_snapshot_does_not_have_is_refused() {
    let mut w = world(Mode::Signed);
    let (jid, b) = (w.j.id.clone(), w.b.id.clone());
    let (snapshot, log) = served(&mut w.b, &jid);
    let snapshot = resigned(snapshot, &log, "b", |bytes| {
        // The last frontier entry's count ends where the last 80 bytes (hashes and lengths) start.
        let at = bytes.len() - 81;
        bytes[at] += 1;
    });
    assert_refused(
        &mut w.j,
        &b,
        (snapshot, log),
        "frontier_mismatch",
        1,
        "a frontier of one op more",
    );
    assert_adopted(
        &mut w.j,
        &mut w.b,
        "signed, b's unaltered transfer after the frontier",
    );
}

/// Carried cuts the joiner's fold refutes, which lite lets a donor make up: a copy of a cut of a's
/// under the origin x, never admitted; then one under the origin c, revoked, at a governance cut
/// that holds its revoke.
#[test]
fn gv11_lite_a_carried_cut_the_fold_refutes_is_refused() {
    let mut w = world(Mode::Lite);
    let (jid, b) = (w.j.id.clone(), w.b.id.clone());
    let added = |snapshot: &mut Opaque, seq: u64, origin: &str| {
        let mut cut = cut_of(snapshot, "a", seq).clone();
        cut[0] = Value::from(origin);
        snapshot["cuts"].as_array_mut().expect("cuts").push(cut);
    };
    let (mut snapshot, log) = served(&mut w.b, &jid);
    added(&mut snapshot, 3, "x");
    assert_refused(
        &mut w.j,
        &b,
        (snapshot, log),
        "cut_not_attested",
        1,
        "a cut under x's name",
    );

    let revocation = revoke(&mut w.a, "c");
    g_take(&mut w.b, "a", &revocation);
    g_take(&mut w.j, "a", &revocation);
    write(&mut w.a, "a3");
    sync(&mut w.b, &mut w.a);
    let (mut snapshot, log) = served(&mut w.b, &jid);
    added(&mut snapshot, 4, "c");
    assert_refused(
        &mut w.j,
        &b,
        (snapshot, log),
        "cut_not_attested",
        2,
        "a cut under revoked c's name, after its revoke",
    );
    assert_adopted(
        &mut w.j,
        &mut w.b,
        "lite, b's unaltered transfer after the two",
    );
}

/// What member b makes up and signs for in its own name: a's a2 rewritten to zz in the snapshot's
/// event and the log (a's signature no longer verifies), a's signature dropped from the cut, the
/// cut of a2's event dropped whole, and a cut under x, never admitted.
#[test]
fn gv11_signed_a_forged_event_the_donor_signed_for_is_refused() {
    let mut w = world(Mode::Signed);
    let (jid, b, a, x) = (
        w.j.id.clone(),
        w.b.id.clone(),
        w.a.id.clone(),
        w.x.id.clone(),
    );
    let (genuine, log) = served(&mut w.b, &jid);
    assert!(
        genuine["outbox"].to_string().contains("\"a2\""),
        "set-up: b's snapshot does not carry a2's event"
    );

    let forged = renamed(&log);
    let text = genuine.to_string().replace("\"a2\"", "\"zz\"");
    let snapshot = serde_json::from_str(&text).expect("set-up: the forged snapshot parses");
    let snapshot = resigned(snapshot, &forged, "b", |_| {});
    assert_refused(
        &mut w.j,
        &b,
        (snapshot, forged),
        "cut_not_attested",
        1,
        "a2 rewritten to zz",
    );

    let mut snapshot = genuine.clone();
    let cut = cut_of(&mut snapshot, &a, 3)[2]
        .as_object_mut()
        .expect("a cut");
    cut.remove("signature")
        .expect("set-up: a2's cut is unsigned");
    let snapshot = resigned(snapshot, &log, "b", |_| {});
    assert_refused(
        &mut w.j,
        &b,
        (snapshot, log.clone()),
        "cut_not_attested",
        2,
        "a2 unsigned",
    );

    let mut snapshot = genuine.clone();
    let cuts = snapshot["cuts"].as_array_mut().expect("cuts");
    cuts.retain(|cut| cut[0] != a.as_str() || cut[1] != 3);
    let snapshot = resigned(snapshot, &log, "b", |_| {});
    assert_refused(
        &mut w.j,
        &b,
        (snapshot, log.clone()),
        "cut_not_attested",
        3,
        "a2 without its cut",
    );

    let mut snapshot = genuine;
    let mut cut = cut_of(&mut snapshot, &a, 3).clone();
    cut[0] = Value::from(x);
    snapshot["cuts"].as_array_mut().expect("cuts").push(cut);
    let snapshot = resigned(snapshot, &log, "b", |_| {});
    assert_refused(
        &mut w.j,
        &b,
        (snapshot, log),
        "cut_not_attested",
        4,
        "a cut under x's name",
    );
    assert_adopted(
        &mut w.j,
        &mut w.b,
        "signed, b's unaltered transfer after the four",
    );
}

/// A transfer that does not read is refused, named and counted like the others.
#[test]
fn gv11_lite_a_transfer_without_cuts_is_refused_and_counted() {
    let mut w = world(Mode::Lite);
    let (jid, b) = (w.j.id.clone(), w.b.id.clone());
    let (mut snapshot, log) = served(&mut w.b, &jid);
    snapshot.as_object_mut().expect("an object").remove("cuts");
    assert_refused(
        &mut w.j,
        &b,
        (snapshot, log),
        "unreadable",
        1,
        "b's snapshot without cuts",
    );
    assert_adopted(
        &mut w.j,
        &mut w.b,
        "lite, b's unaltered transfer after the refusal",
    );
}

fn assert_none_refused(p: &Peer, case: &str) {
    let t = transfers(&p.gov);
    assert!(
        t.is_null() || t["refused"].as_u64() == Some(0),
        "{case}: an honest transfer counted as refused: {t}"
    );
}

/// DT.20's V: in both modes j adopts member b's transfer, nothing is counted as refused, and j's
/// own write after the join is admitted at b. An observer is a member of the fold: o's transfer is
/// adopted too.
#[test]
fn gv11_an_honest_member_transfer_is_adopted_in_both_modes() {
    for mode in [Mode::Lite, Mode::Signed] {
        let mut w = world(mode);
        assert_adopted(&mut w.j, &mut w.b, &format!("{mode:?}, member b"));
        assert_none_refused(&w.j, &format!("{mode:?}, member b"));
        let j1 = write(&mut w.j, "j1");
        w.b.model
            .apply_remote(&w.j.id, j1)
            .unwrap_or_else(|e| panic!("{mode:?}: b refused j's write after the join: {e}"));
        assert_eq!(
            keys(&w.b.model),
            ["a1", "a2", "j1"],
            "{mode:?}: b did not deliver j's write"
        );

        let mut o = peer(mode, "o", &w.genesis);
        let admission = admit_as(&mut w.a, "o", Role::Observer);
        for op in w.gov_ops.iter().chain([&admission]) {
            g_take(&mut o, "a", op);
        }
        g_take(&mut w.k, "a", &admission);
        sync(&mut o, &mut w.a);
        assert_adopted(&mut w.k, &mut o, &format!("{mode:?}, observer o"));
        assert_none_refused(&w.k, &format!("{mode:?}, observer o"));
    }
}

/// Honest transfers whose cuts the joiner's fold neither admits nor refutes today: e's, which names
/// governance the joiner lacks; and cuts of compacted events, which the snapshot carries no event
/// of, so signed there is nothing to verify them against. Both are adopted, as at d0114ba.
#[test]
fn gv11_an_honest_transfer_with_unresolved_or_compacted_cuts_is_adopted() {
    for mode in [Mode::Lite, Mode::Signed] {
        let mut w = world(mode);
        let mut e = peer(mode, "e", &w.genesis);
        let admission = admit(&mut w.a, "e");
        for op in w.gov_ops.iter().chain([&admission]) {
            g_take(&mut e, "a", op);
        }
        g_take(&mut w.b, "a", &admission);
        sync(&mut e, &mut w.a);
        write(&mut e, "e1");
        sync(&mut w.b, &mut e);
        assert_eq!(
            keys(&w.b.model),
            ["a1", "a2", "e1"],
            "set-up: b did not take e's e1"
        );
        assert_adopted(
            &mut w.j,
            &mut w.b,
            &format!("{mode:?}, a cut of e, unknown to j"),
        );
        assert_none_refused(&w.j, &format!("{mode:?}, a cut of e, unknown to j"));

        let g = genesis(mode, "gv11-two-writers");
        let [mut a, mut b, mut j] = ["a", "b", "j"].map(|who| peer(mode, who, &g));
        let admission = admit(&mut a, "b");
        for p in [&mut b, &mut j] {
            g_take(p, "a", &admission);
        }
        install(&mut a);
        for n in 0..3 {
            sync(&mut b, &mut a);
            write(&mut b, &format!("b{n}"));
            sync(&mut a, &mut b);
            write(&mut a, &format!("a{n}"));
        }
        sync(&mut b, &mut a);
        let admission = admit(&mut a, "j");
        for p in [&mut b, &mut j] {
            g_take(p, "a", &admission);
        }
        let (snapshot, _) = served(&mut b, &j.id.clone());
        let cuts = snapshot["cuts"].as_array().expect("cuts").len();
        let events = snapshot["outbox"].as_array().expect("outbox").len();
        assert!(
            events < cuts,
            "set-up: {mode:?}: every carried cut ({cuts}) has its event ({events})"
        );
        assert_adopted(&mut j, &mut b, &format!("{mode:?}, compacted"));
        assert_none_refused(&j, &format!("{mode:?}, compacted"));
    }
}

/// A float whose JSON text serde_json reads as another float: bytes hashed from a re-read value
/// are not the bytes sent.
fn lossy() -> f64 {
    let mut bits = 0x3ff0_0000_0000_0000u64;
    for _ in 0..100_000 {
        bits = 0x3ff0_0000_0000_0000
            | (bits.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1) >> 12);
        let x = f64::from_bits(bits) * 1e-9;
        let back: Value = serde_json::from_str(&Value::from(x).to_string()).expect("a number");
        if back.as_f64() != Some(x) {
            return x;
        }
    }
    panic!("set-up: serde_json reads every float tried exactly");
}

/// `{n: <x>}` on the root object: a float counter's step.
fn number(x: f64) -> ModelOp {
    let sem = from_descriptor(&serde_json::from_str(JSON_DESCRIPTOR).expect("JSON"))
        .expect("a descriptor");
    let on = |class: &str, feature: &str, inner| {
        let class = class_slot(&sem, class);
        InstanceOp::variant(
            class,
            InstanceOp::field(feature_slot(&sem, class, feature), inner),
        )
    };
    let step = on(
        "Number",
        "value",
        InstanceOp::Leaf(LeafOp::Inc(Scalar::float(x))),
    );
    on(
        "Object",
        "entry",
        InstanceOp::entry(Scalar::text("n"), step),
    )
    .into_model_op()
}

/// The statement b signs is the Detune line's layout over the fields the oracle knows, the nonce
/// zeros (this line's requests carry none), under b's key; and the transfer, its log holding a
/// float that does not survive a second reading, crosses the wire as text and is adopted.
#[test]
fn gv11_signed_the_statement_is_the_registered_bytes_and_crosses_the_wire() {
    let mut w = world(Mode::Signed);
    let (jid, b) = (w.j.id.clone(), w.b.id.clone());
    w.a.model
        .submit(json(&number(lossy())))
        .unwrap_or_else(|e| panic!("set-up: a refused its number: {e}"));
    sync(&mut w.b, &mut w.a);
    let (snapshot, log) = served(&mut w.b, &jid);

    let mut expected = TRANSFER_DOMAIN.to_vec();
    expected.push(1);
    expected.extend(unhex(&jid));
    expected.extend(unhex(&b));
    expected.extend([0; 32]);
    expected.extend((M.len() as u32).to_be_bytes());
    expected.extend(M.as_bytes());
    expected.extend(unhex(&metamodel_digest(
        &serde_json::from_str(JSON_DESCRIPTOR).expect("JSON"),
    )));
    expected.extend(w.genesis.session_id().as_hash().as_bytes());
    let plane = w.b.factory.plane().expect("governance is on");
    let mut heads: Vec<[u8; 32]> = plane
        .gref()
        .heads()
        .iter()
        .map(|head| *head.as_bytes())
        .collect();
    heads.sort_unstable();
    expected.extend((heads.len() as u32).to_be_bytes());
    expected.extend(heads.concat());
    expected.extend(1u32.to_be_bytes());
    expected.extend(unhex(&w.a.id));
    expected.extend(4u64.to_be_bytes());
    for text in [snapshot_text(&snapshot), log_text(&log)] {
        expected.extend(sha256(text.as_bytes()));
        expected.extend((text.len() as u64).to_be_bytes());
    }
    assert_eq!(
        hex(&statement(&snapshot)),
        hex(&expected),
        "b's statement is not the registered bytes"
    );
    assert!(
        verifies(&snapshot, "b"),
        "b's signature does not verify over its statement"
    );

    let wire = |v: Value| -> Value { serde_json::from_str(&v.to_string()).expect("set-up: JSON") };
    let payload = serde_json::to_value(&log).expect("set-up: a payload serializes");
    let log: LogPayload = serde_json::from_value(wire(payload)).expect("set-up: a payload reads");
    if let Err(e) = w.j.model.adopt_transfer(&b, wire(snapshot), log) {
        panic!("j refused b's honest transfer off the wire: {e}");
    }
    assert_eq!(
        keys(&w.j.model),
        ["a1", "a2", "n"],
        "j did not adopt b's state"
    );
    assert_none_refused(&w.j, "off the wire");
}
