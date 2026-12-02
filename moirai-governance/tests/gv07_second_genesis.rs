//! GV.07 (vault spec/items/GV.07.md), part (c): a second `Genesis` op merged into a live governance
//! log changes no role. The fold gives the root no vote (src/fold.rs, `GovOp::Genesis { .. } => {}`)
//! and the merge refuses every genesis but the root; this pins the outcome, whatever refuses it.
#![cfg(not(feature = "gov-crypto"))]

use moirai_governance::policy::{Credential, Policy, Role};
use moirai_governance::{GenesisCertificate, GovOp, Principal, SharedPlane, SignedGovOp};

fn p(id: &str) -> Principal {
    Principal::new(id).expect("a non-empty principal")
}

fn roles(plane: &SharedPlane) -> Vec<(String, Role)> {
    plane.read().view().members().iter().map(|(id, m)| (id.display_id(), m.role())).collect()
}

fn on_heads(plane: &SharedPlane, op: GovOp, author: &str) -> SignedGovOp {
    SignedGovOp::from_parts_unsigned(op, plane.gref().heads().to_vec(), p(author))
}

fn genesis_op(founder: &str, label: &str) -> GovOp {
    GovOp::Genesis { founder: p(founder), label: label.to_owned(), policy: Policy::default() }
}

/// a founds, admits b as member; the live G every case starts from.
fn live() -> SharedPlane {
    let plane = SharedPlane::from_genesis(GenesisCertificate::create_unsigned(p("a"), "gv07", Policy::default()));
    let admit = on_heads(&plane, GovOp::Approve { principal: p("b"), role: Role::Member, credential: Credential::Human }, "a");
    let _ = plane.merge([admit]);
    assert_eq!(roles(&plane), vec![("a".into(), Role::Admin), ("b".into(), Role::Member)], "premise");
    plane
}

/// `second` (and, after it, x's approval of y as admin naming it) merged, then applied, into a live
/// G: every role stays as it was, and neither x nor y becomes a member.
fn changes_no_role(second: impl Fn(&SharedPlane) -> SignedGovOp) {
    let plane = live();
    let before = roles(&plane);
    let g2 = second(&plane);
    let _ = plane.merge([g2.clone()]);
    let grant = SignedGovOp::from_parts_unsigned(
        GovOp::Approve { principal: p("y"), role: Role::Admin, credential: Credential::Human },
        vec![*g2.hash()],
        p("x"),
    );
    let _ = plane.merge([grant.clone()]);
    assert_eq!(roles(&plane), before, "merged: a second genesis changed a role");
    let _ = plane.apply(g2);
    let _ = plane.apply(grant);
    assert_eq!(roles(&plane), before, "applied: a second genesis changed a role");
}

#[test]
fn gv07_a_second_root_genesis_merged_into_a_live_g_changes_no_role() {
    changes_no_role(|_| GenesisCertificate::create_unsigned(p("x"), "gv07-other", Policy::default()).signed().clone());
}

#[test]
fn gv07_a_genesis_naming_the_live_heads_changes_no_role() {
    changes_no_role(|plane| on_heads(plane, genesis_op("x", "gv07-refound"), "x"));
}

#[test]
fn gv07_a_genesis_by_the_founder_on_the_live_heads_changes_no_role() {
    changes_no_role(|plane| on_heads(plane, genesis_op("x", "gv07-refound-by-a"), "a"));
}
