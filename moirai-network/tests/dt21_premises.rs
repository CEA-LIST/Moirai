//! DT.21 oracle, premises (L1, in process): the governance fold already on the
//! branch gives, for each fixture of the HTTP cases, the view those cases
//! expect as the effect. These checks are green at the oracle commit and must
//! stay green: they show that the expected effects come from the fold, not
//! from the door under test (vault `spec/items/DT.21.md`, section 3).
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-network --test dt21_premises -- --test-threads=1 --nocapture
//! ```

mod dt21_common;

use dt21_common::*;
use moirai_governance::{GenesisCertificate, GovPlane, Role, SignedGovOp};

fn plane_of(fixture: &Fixture) -> GovPlane {
    let genesis = GenesisCertificate::from_signed(fixture.genesis.clone())
        .unwrap_or_else(|e| harness_error("genesis", e));
    let mut plane = GovPlane::from_genesis(genesis);
    for op in &fixture.roster {
        plane
            .apply(op.clone())
            .unwrap_or_else(|e| harness_error("roster", e));
    }
    plane
}

fn apply(plane: &mut GovPlane, op: &SignedGovOp) {
    plane
        .apply(op.clone())
        .unwrap_or_else(|e| harness_error("apply", e));
}

fn role(plane: &GovPlane, phrase: &str) -> Option<Role> {
    plane.view().role_of(&key(phrase).public())
}

fn invited(plane: &GovPlane, phrase: &str) -> bool {
    plane
        .view()
        .invitations()
        .contains_key(&key(phrase).public())
}

fn withdrawn(plane: &GovPlane, phrase: &str) -> bool {
    plane.view().withdrawn().contains(&key(phrase).public())
}

/// P1 and P5 to P7: the Detune fixture, an over-authority approval, a
/// Member's invitation, and the admin's approval.
#[test]
fn dt21_premises_detune_fixture() {
    let mut c = Checks::new("PREMISE-DETUNE");
    let f = detune_fixture();
    let mut plane = plane_of(&f);
    c.check(
        "P1-roles",
        role(&plane, ADMIN) == Some(Role::Admin)
            && [ALICE, BOB, CAROL]
                .iter()
                .all(|p| role(&plane, p) == Some(Role::Member))
            && role(&plane, JO).is_none()
            && invited(&plane, JO)
            && plane.view().withdrawn().is_empty(),
        "K_admin Admin; alice, bob, carol Member; jo invited, not a member; nobody withdrawn",
    );
    c.check(
        "P1-one-admin",
        plane.view().admins().count() == 1,
        "the fixture has one administrator",
    );
    // P5: K_bob's Approve(K_jo) placed as wire intake places it casts no vote.
    let over = sign(approve(JO, Role::Member), &[f.head()], BOB);
    apply(&mut plane, &over);
    c.check(
        "P5-over-authority-no-vote",
        role(&plane, JO).is_none() && invited(&plane, JO),
        "after K_bob's Approve(jo) is placed, jo is still invited",
    );
    // P6: a Member may invite.
    let member_invite = sign(invite(XAVIER, Role::Member), &[*over.hash()], BOB);
    apply(&mut plane, &member_invite);
    c.check(
        "P6-member-invites",
        invited(&plane, XAVIER),
        "K_bob's Invite(xavier) leaves xavier invited",
    );
    // P7: the admin's approval admits.
    let admit = sign(approve(JO, Role::Member), &[*member_invite.hash()], ADMIN);
    apply(&mut plane, &admit);
    c.check(
        "P7-admin-approves",
        role(&plane, JO) == Some(Role::Member) && !invited(&plane, JO),
        "after K_admin's Approve(jo), jo is a Member",
    );
    c.finish();
}

/// P2: GS3's fixture. Two administrators and an admission quorum of two.
#[test]
fn dt21_premises_gs3_two_admin_quorum() {
    let mut c = Checks::new("PREMISE-GS3");
    let f = gs3_fixture();
    let mut plane = plane_of(&f);
    c.check(
        "P2-setup",
        role(&plane, ADMIN2) == Some(Role::Admin)
            && plane.view().policy().admission_quorum() == 2
            && invited(&plane, JO),
        "admin2 Admin, admission quorum 2, jo invited",
    );
    let first = sign(approve(JO, Role::Member), &[f.head()], ADMIN);
    apply(&mut plane, &first);
    c.check(
        "P2-one-approve-invited",
        role(&plane, JO).is_none() && invited(&plane, JO),
        "one admin's Approve(jo): jo still invited",
    );
    let second = sign(approve(JO, Role::Member), &[*first.hash()], ADMIN2);
    apply(&mut plane, &second);
    c.check(
        "P2-two-approves-member",
        role(&plane, JO) == Some(Role::Member),
        "the second admin's Approve(jo): jo Member",
    );
    c.finish();
}

/// P3: GS5's policy changes.
#[test]
fn dt21_premises_gs5_policy() {
    let mut c = Checks::new("PREMISE-GS5");
    let f = gs5_fixture();
    let mut plane = plane_of(&f);
    let raise = sign(policy_change(2), &[f.head()], ADMIN);
    apply(&mut plane, &raise);
    c.check(
        "P3-admin-raises",
        plane.view().policy().admission_quorum() == 2,
        "K_admin's PolicyChange: admission quorum 2",
    );
    let lower = sign(policy_change(1), &[*raise.hash()], ALICE);
    apply(&mut plane, &lower);
    c.check(
        "P3-member-cannot-lower",
        plane.view().policy().admission_quorum() == 2,
        "a Member's PolicyChange placed: admission quorum still 2",
    );
    c.finish();
}

/// P4: GS6's succession.
#[test]
fn dt21_premises_gs6_succession() {
    let mut c = Checks::new("PREMISE-GS6");
    let f = gs6_fixture();
    let mut plane = plane_of(&f);
    let handover = sign(succeed(ADMIN2, ADMIN), &[f.head()], ADMIN);
    apply(&mut plane, &handover);
    c.check(
        "P4-succession",
        role(&plane, ADMIN2) == Some(Role::Admin)
            && role(&plane, ADMIN).is_none()
            && !invited(&plane, ADMIN)
            && withdrawn(&plane, ADMIN),
        "after Succeed: admin2 Admin; K_admin not a member, not invited, withdrawn",
    );
    c.finish();
}
