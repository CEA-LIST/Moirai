//! GV.11 L2 checks of the rules digest (vault spec/items/GV.11.md): a log's rules digest is the digest
//! (metamodel_digest) of the descriptor it was opened with and retains (ModelLog::opened_descriptor,
//! what model_node's key names). A joiner told the digest it joins under, by
//! Governed::expect_rules_digest (what model_node's register calls with the join's key), refuses a
//! transfer whose log is under another (rules_mismatch), in lite and signed alike, and adopts one
//! under the same; never told, it compares nothing (a join by id alone). The digest is taken from
//! the descriptor, not read from the header that names it (DT.20's S14). Governance off is
//! unchanged. Shared world and contract: tests/gv11/world.rs.
#![cfg(feature = "network")]

#[path = "../../adapters/interp/tests/nw31p/common.rs"]
mod common;
#[path = "gv11/world.rs"]
mod world;

use common::LOG as M;
use moirai_interp::testing::{BT_DESCRIPTOR, JSON_DESCRIPTOR};
use moirai_netstack::{ReplicaFactory, ReplicaPort};
use moirai_netstack_governed::governed;
use moirai_netstack_interp::factory;
use moirai_semantics::metamodel_digest;
use world::*;

fn digest(descriptor: &str) -> String {
    metamodel_digest(&serde_json::from_str(descriptor).expect("the fixture is JSON"))
}

#[test]
fn gv11_a_log_under_other_rules_is_refused_in_both_modes_and_off_is_unchanged() {
    let (ours, other) = (digest(JSON_DESCRIPTOR), digest(BT_DESCRIPTOR));
    assert_ne!(ours, other, "set-up: the two fixtures share a digest");
    for mode in [Mode::Lite, Mode::Signed] {
        let mut w = world(mode);
        w.j.model.expect_rules_digest(&other);
        let jid = w.j.id.clone();
        let parts = served(&mut w.b, &jid);
        let b = w.b.id.clone();
        assert_refused(
            &mut w.j,
            &b,
            parts,
            "rules_mismatch",
            1,
            &format!("{mode:?}, j joins under bt"),
        );
        w.k.model.expect_rules_digest(&ours);
        assert_adopted(&mut w.k, &mut w.b, &format!("{mode:?}, k joins under json"));
    }

    // Off: no gate, no comparison.
    let mut a = governed(factory(), None).open(M, "oa", &["oa".to_string()]);
    let mut j = governed(factory(), None).open(M, "oj", &["oj".to_string()]);
    a.submit(common::json(&common::open_op()))
        .expect("set-up: off a opens M");
    a.submit(common::json(&common::put("a1", 'x')))
        .expect("set-up: off a writes a1");
    j.expect_rules_digest(&other);
    let (snapshot, log) = a
        .state_transfer("oj")
        .expect("set-up: off a offers a transfer")
        .expect("set-up: off a serves its transfer");
    j.adopt_transfer("oa", snapshot, log)
        .unwrap_or_else(|e| panic!("off: j refused a's transfer though governance is off: {e}"));
    assert_eq!(keys(&j), ["a1"], "off: j did not adopt a's state");
}
/// DT.20's S14: lite, b's log whose descriptor is bt's while its header still names json's digest,
/// which j joins under. j refuses it, then adopts b's unaltered transfer.
#[test]
fn gv11_lite_a_descriptor_the_header_does_not_name_is_refused() {
    let mut w = world(Mode::Lite);
    w.j.model.expect_rules_digest(&digest(JSON_DESCRIPTOR));
    let (jid, b) = (w.j.id.clone(), w.b.id.clone());
    let (snapshot, log) = served(&mut w.b, &jid);
    let mut value: serde_json::Value =
        serde_json::from_str(&log_text(&log)).expect("set-up: the log is JSON");
    assert!(
        value["descriptor"].is_string(),
        "set-up: the exported log has no descriptor text"
    );
    value["descriptor"] = BT_DESCRIPTOR.into();
    let log = with_log_text(&log, &value.to_string());
    assert_refused(
        &mut w.j,
        &b,
        (snapshot, log),
        "rules_mismatch",
        1,
        "bt's descriptor, json's header",
    );
    assert_adopted(&mut w.j, &mut w.b, "lite, b's unaltered transfer");
}
