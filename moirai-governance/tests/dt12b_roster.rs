//! DT.12b oracle, clause 5: the roster of a governed host (vault
//! `spec/items/DT.12b.md`). In process (L2), crypto build.
//!
//! "Construction of the governed host" is in process: a governance plane
//! restored from configuration and persisted state (the genesis, then every
//! governance operation the node had applied, in order), handed with the
//! configured roster cut to the governed constructor
//! `PlaneHost::governed(plane, roster_heads)`. "Restart" is the same
//! construction again, on a plane restored from what the node persisted.
//!
//! - `dt12b_c5_missing_or_unresolved_roster_cut_fails_construction`: an empty
//!   configured cut, a cut naming an operation the plane does not hold, and a
//!   cut with one such head each fail construction and pin nothing; the
//!   configured cut succeeds and the host records it.
//! - `dt12b_c5_conflicting_second_pin_is_refused`: a second pin with other
//!   heads is refused, whether or not they fold to the same writers, at the
//!   plane and at the governed constructor, and the first pin stands.
//! - `dt12b_c5_restart_after_approval_reuses_the_original_roster`: after jo's
//!   approval, a restart pins the configured roster, not the current heads, so
//!   jo still needs an issue witness in a log hosted after the restart.
//!
//! Every case prints the configured roster identity (its heads, and the
//! writers they fold to) as the evidence the claim asks for.

#![cfg(feature = "crypto")]

mod dt12b_common;

use std::collections::{BTreeMap, BTreeSet};

use dt12b_common::*;
use moirai_governance::{PlaneHost, SharedPlane, SignedGovOp};
use moirai_protocol::{
    broadcast::{internalizer::Interner, tcsb::IssueRefused},
    governance::hash::{HASH_LEN, Hash},
    replica::IsReplica,
};

const F3: &str = "F3";

fn f3() -> LogId {
    LogId::from_bytes_named([0xF3; 16], "f3")
}

/// A plane restored from configuration and persisted state: the genesis, then
/// `persisted`, in order.
fn restored(g: &Gov, persisted: &[SignedGovOp]) -> SharedPlane {
    let plane = SharedPlane::from_genesis(g.cert.clone());
    for op in persisted {
        plane.apply(op.clone()).unwrap_or_else(|e| {
            harness_error("c5", format!("a persisted operation must apply: {e:?}"))
        });
    }
    plane
}

/// The writers a plane's pinned roster holds, by cast name. At the configured
/// cut they are the model writers there: the operator key `dt-admin`, an Admin
/// by the genesis (no replica holds it), and the approved members.
fn roster_names(plane: &SharedPlane) -> Option<BTreeSet<String>> {
    plane
        .read()
        .roster()
        .map(|roster| roster.iter().map(|id| short(id)).collect())
}

fn names(phrases: &[&str]) -> BTreeSet<String> {
    phrases
        .iter()
        .map(|p| p.trim_start_matches("dt-").to_owned())
        .collect()
}

fn heads_of(plane: &SharedPlane) -> Option<Vec<Hash>> {
    plane.read().roster_heads().map(<[Hash]>::to_vec)
}

/// The configured roster identity, for the record: the cut, and the writers
/// the cut folds to on a reference plane.
fn identity(g: &Gov) -> String {
    let reference = restored(g, &g.roster);
    let writers: BTreeSet<String> = reference
        .read()
        .dag()
        .fold(&g.roster_heads)
        .map(|view| {
            view.members()
                .keys()
                .map(|p| short(&p.display_id()))
                .collect()
        })
        .unwrap_or_default();
    format!("heads {:?} folding to members {writers:?}", g.roster_heads)
}

/// A node built by the governed constructor on `plane`, hosting nothing yet.
fn governed_node(phrase: &'static str, plane: SharedPlane, heads: &[Hash]) -> Result<Node, String> {
    PlaneHost::<R>::governed(plane, heads)
        .map(|host| Node {
            phrase,
            id: pid(phrase),
            host,
            interner: Interner::new().into_shared(),
            logs: BTreeMap::new(),
            log_ids: BTreeMap::new(),
        })
        .map_err(|e| format!("{e:?}"))
}

#[test]
fn dt12b_c5_missing_or_unresolved_roster_cut_fails_construction() {
    let mut c = Checks::new("c5-construction");
    let gov = gov12b(&[ALICE, BOB]);
    let g = &gov.g;
    c.report("C5-identity", identity(g));
    let unknown = *g.approve_jo.hash();
    let made_up = Hash::from_bytes([0x5A; HASH_LEN]);
    for (case, heads) in [
        ("missing", Vec::new()),
        ("unresolved", vec![unknown]),
        ("made-up", vec![made_up]),
        (
            "partly-unresolved",
            g.roster_heads.iter().copied().chain([made_up]).collect(),
        ),
    ] {
        let plane = restored(g, &g.roster);
        let built = PlaneHost::<R>::governed(plane.clone(), &heads);
        c.check(
            &format!("C5-{case}-fails"),
            built.is_err(),
            format!(
                "the governed host built on configured cut {heads:?}: {:?}",
                built
                    .as_ref()
                    .map(|_| "constructed")
                    .map_err(|e| format!("{e:?}"))
            ),
        );
        c.check(
            &format!("C5-{case}-unpinned"),
            plane.read().roster().is_none() && heads_of(&plane).is_none(),
            format!(
                "the plane after the failed construction: roster {:?}, heads {:?}",
                roster_names(&plane),
                heads_of(&plane)
            ),
        );
    }
    let plane = restored(g, &g.roster);
    let built = governed_node(ALICE, plane.clone(), &g.roster_heads);
    c.check(
        "C5-configured-builds",
        built.is_ok()
            && roster_names(&plane) == Some(names(&[ADMIN, ALICE, BOB]))
            && heads_of(&plane) == Some(g.roster_heads.clone()),
        format!(
            "the configured cut builds the host ({:?}); pinned roster {:?}, heads {:?}",
            built.as_ref().map(|_| "constructed"),
            roster_names(&plane),
            heads_of(&plane)
        ),
    );
    c.finish();
}

#[test]
fn dt12b_c5_conflicting_second_pin_is_refused() {
    let mut c = Checks::new("c5-conflict");
    let gov = gov12b(&[ALICE, BOB]);
    let g = &gov.g;
    c.report("C5-identity", identity(g));
    let plane = restored(
        g,
        &[
            g.roster.clone(),
            vec![g.invite_jo.clone(), g.approve_jo.clone()],
        ]
        .concat(),
    );
    let after_invite = vec![*g.invite_jo.hash()];
    let after_approve = vec![*g.approve_jo.hash()];
    let first = plane.write().pin_roster(&g.roster_heads);
    if first.is_err() {
        harness_error(
            "c5-conflict",
            format!("the first pin with the configured cut must succeed: {first:?}"),
        );
    }
    c.check(
        "C5-conflict-first",
        roster_names(&plane) == Some(names(&[ADMIN, ALICE, BOB]))
            && heads_of(&plane) == Some(g.roster_heads.clone()),
        format!(
            "the first pin: roster {:?}, heads {:?}",
            roster_names(&plane),
            heads_of(&plane)
        ),
    );
    let same_writers = plane.write().pin_roster(&after_invite);
    c.check(
        "C5-conflict-same-writers",
        same_writers.is_err(),
        format!(
            "a second pin at the heads after Invite(jo), which fold to the same writers: \
             {same_writers:?}"
        ),
    );
    let new_writer = plane.write().pin_roster(&after_approve);
    c.check(
        "C5-conflict-new-writer",
        new_writer.is_err(),
        format!("a second pin at the heads after Approve(jo): {new_writer:?}"),
    );
    c.check(
        "C5-conflict-unchanged",
        roster_names(&plane) == Some(names(&[ADMIN, ALICE, BOB]))
            && heads_of(&plane) == Some(g.roster_heads.clone()),
        format!(
            "after the refused pins: roster {:?}, heads {:?}",
            roster_names(&plane),
            heads_of(&plane)
        ),
    );
    let host = PlaneHost::<R>::governed(plane.clone(), &after_approve);
    c.check(
        "C5-conflict-host",
        host.is_err(),
        format!(
            "the governed constructor on the pinned plane with other heads: {:?}",
            host.as_ref()
                .map(|_| "constructed")
                .map_err(|e| format!("{e:?}"))
        ),
    );
    let again = plane.write().pin_roster(&g.roster_heads);
    c.report(
        "C5-repin-same",
        format!("a second pin with the same configured heads answered {again:?} (not judged)"),
    );
    c.check(
        "C5-repin-same-unchanged",
        roster_names(&plane) == Some(names(&[ADMIN, ALICE, BOB]))
            && heads_of(&plane) == Some(g.roster_heads.clone()),
        format!(
            "after it: roster {:?}, heads {:?}",
            roster_names(&plane),
            heads_of(&plane)
        ),
    );
    c.finish();
}

#[test]
fn dt12b_c5_restart_after_approval_reuses_the_original_roster() {
    let ctx = "c5-restart";
    let mut c = Checks::new(ctx);
    let gov = gov12b(&[ALICE, BOB]);
    let g = &gov.g;
    c.report("C5-identity", identity(g));

    // The first start of each node: the configured roster, then the governed
    // host on it; then Invite(jo) and Approve(jo) are applied and persisted.
    let mut persisted = g.roster.clone();
    let mut first: Vec<Node> = Vec::new();
    for phrase in [ALICE, JO] {
        let mut node = governed_node(phrase, restored(g, &persisted), &g.roster_heads)
            .unwrap_or_else(|e| {
                harness_error(ctx, format!("{phrase}: the first start must build: {e}"))
            });
        node.apply(&[g.invite_jo.clone(), g.approve_jo.clone()]);
        if role_of(&node, JO).is_none() {
            harness_error(
                ctx,
                format!("{phrase}: jo must be approved before the restart"),
            );
        }
        first.push(node);
    }
    persisted.extend([g.invite_jo.clone(), g.approve_jo.clone()]);
    drop(first);

    // The restart: a plane restored from the persisted operations, whose
    // current heads are after Approve(jo), and the configured roster cut.
    let alice_plane = restored(g, &persisted);
    let jo_plane = restored(g, &persisted);
    let current = alice_plane.gref().heads().to_vec();
    if current == g.roster_heads {
        harness_error(
            ctx,
            "the restored plane's heads must have moved past the roster",
        );
    }
    let mut alice = governed_node(ALICE, alice_plane.clone(), &g.roster_heads)
        .unwrap_or_else(|e| harness_error(ctx, format!("dt-alice must restart: {e}")));
    let restarted = governed_node(JO, jo_plane.clone(), &g.roster_heads);
    c.check(
        "C5-restart-builds",
        restarted.is_ok(),
        format!(
            "dt-jo's restart on the configured cut: {:?}",
            restarted.as_ref().map(|_| "constructed")
        ),
    );
    let Ok(mut jo) = restarted else {
        c.finish();
        return;
    };
    c.check(
        "C5-restart-roster",
        roster_names(&jo_plane) == Some(names(&[ADMIN, ALICE, BOB])),
        format!(
            "dt-jo's pinned roster after the restart: {:?} (current heads {current:?})",
            roster_names(&jo_plane)
        ),
    );
    c.check(
        "C5-restart-heads",
        heads_of(&jo_plane) == Some(g.roster_heads.clone()),
        format!("dt-jo's pinned roster heads: {:?}", heads_of(&jo_plane)),
    );
    c.check(
        "C5-restart-witness-required",
        jo_plane.read().issue_witness_required(&pid(JO)),
        "jo, outside the original roster, still needs an issue witness per log",
    );

    // F3, hosted after the restart.
    alice.host_log(F3, &f3(), true);
    jo.host_log(F3, &f3(), true);
    let refusal = jo.r(F3).issue_refusal();
    let p = prepared();
    let attempt = jo.r_mut(F3).send_checked(Reg(3001));
    c.check(
        "C5-restart-refused",
        refusal == Some(IssueRefused::NotSynchronized)
            && attempt.is_err()
            && prepared() == p
            && deliveries(&jo, F3).is_empty(),
        format!(
            "jo's first issue in F3 after the restart: refusal {refusal:?}, send {:?}, prepare ran \
             {} times",
            attempt
                .as_ref()
                .map(|m| m.event().id().seq())
                .map_err(|e| format!("{e:?}")),
            prepared() - p
        ),
    );
    let mut ledger = Ledger::new();
    let member = alice.write(F3, 3101);
    if let Ok(message) = &member {
        ledger.push(record(message));
    }
    c.check(
        "C5-restart-member",
        member.is_ok(),
        format!(
            "dt-alice, in the original roster, issues in F3 after her restart with no witness: {:?}",
            member.as_ref().map(|m| m.event().id().seq())
        ),
    );
    sync(&mut alice, F3, &mut jo, F3);
    let ready = jo.write(F3, 3002);
    if let Ok(message) = &ready {
        ledger.push(record(message));
    }
    c.check(
        "C5-restart-ready",
        ready.as_ref().is_ok_and(|m| m.event().id().seq() == 1),
        format!(
            "jo's issue in F3 after dt-alice's marker: {:?}",
            ready.as_ref().map(|m| m.event().id().seq())
        ),
    );
    check_ledger(ctx, &ledger);
    c.finish();
}
