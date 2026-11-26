use super::*;
use crate::{
    key::{PublicKey, ReplicaKeypair},
    session::GenesisCertificate,
    testkit::{Rng, generate, key, keypair},
};

/// Found a cluster under an explicit policy.
fn founded(policy: Policy) -> (ReplicaKeypair, GovDag) {
    let founder = keypair(1);
    let genesis = GenesisCertificate::create(&founder, "cea-crdt", policy);
    (founder, GovDag::from_genesis(genesis))
}

/// Append one operation at a chosen cut and return its hash.
fn at(dag: &mut GovDag, signer: &ReplicaKeypair, op: GovOp, predecessors: Vec<Hash>) -> Hash {
    dag.insert(SignedGovOp::sign(op, predecessors, signer))
        .expect("a well-formed operation appends")
}

/// Append one operation at the DAG's current heads.
fn tip(dag: &mut GovDag, signer: &ReplicaKeypair, op: GovOp) -> Hash {
    let heads = dag.heads().heads().to_vec();
    at(dag, signer, op, heads)
}

fn grant(principal: &PublicKey, role: Role) -> GovOp {
    GovOp::Approve {
        principal: principal.to_owned(),
        role,
        credential: Credential::Human,
    }
}

fn deny(principal: &PublicKey) -> GovOp {
    GovOp::Revoke {
        principal: principal.to_owned(),
    }
}

/// Admit `count` administrators along a single chain and return their
/// keypairs together with the head they all descend from.
///
/// A chain, deliberately: the founder writing several *concurrent*
/// admissions would fork its own history and every one of them would be
/// void, which is a governance test that tests the equivocation rule by
/// accident.
fn admins(
    dag: &mut GovDag,
    founder: &ReplicaKeypair,
    count: u8,
) -> (Vec<ReplicaKeypair>, Hash) {
    let mut admitted = Vec::new();
    let mut head = dag.heads().heads()[0];
    for index in 0..count {
        let admin = keypair(10 + index);
        head = at(
            dag,
            founder,
            grant(&admin.public(), Role::Admin),
            vec![head],
        );
        admitted.push(admin);
    }
    (admitted, head)
}

/// gu1, from the D2 validation plan.
///
/// Setup: a randomly generated governance DAG from a printed seed, folded
/// in a hundred distinct topological orders. Asserted: member set, role map
/// and policy in force are identical across all of them. Falsified by any
/// two orders disagreeing.
///
/// The fold linearises a cut internally and does so canonically, so what
/// this test falsifies is order leaking in from *outside* the fold: through
/// the DAG's storage, through the order heads are presented in, or through
/// an arbitration that resolved concurrency by whichever operation the
/// linearisation happened to put first. Each of those is a real way to
/// build this wrongly and each of them fails here.
#[test]
fn fold_is_a_function_of_the_head_set() {
    let seed = 0x5EED_0000_0000_0001;
    let generated = generate(seed, 5, 12, 3);
    let mut rng = Rng::new(seed ^ 0xA5A5_A5A5);
    let orders = generated.topological_orders(&mut rng, 100);
    assert_eq!(
        orders.len(),
        100,
        "seed {seed:#x}: only {} distinct topological orders; the generated DAG has too \
         little concurrency for this test to mean anything",
        orders.len()
    );

    let reference_dag = generated.assemble(&orders[0]);
    let reference_heads = reference_dag.heads().heads().to_vec();
    let reference = reference_dag
        .view()
        .unwrap_or_else(|e| panic!("seed {seed:#x}: the reference fold failed: {e}"));

    // The fold has to be worth asserting about: a DAG that admitted nobody
    // and arbitrated nothing would pass this test against any
    // implementation at all.
    assert!(
        !reference.members().is_empty(),
        "seed {seed:#x}: the generated DAG admitted nobody"
    );
    assert!(
        !reference.arbitrations().is_empty(),
        "seed {seed:#x}: the generated DAG produced no conflict to arbitrate"
    );

    for (index, order) in orders.iter().enumerate() {
        let dag = generated.assemble(order);
        let mut heads = dag.heads().heads().to_vec();
        assert_eq!(
            heads.iter().copied().collect::<BTreeSet<_>>(),
            reference_heads.iter().copied().collect::<BTreeSet<_>>(),
            "seed {seed:#x}, order {index}: the head set itself moved"
        );

        let view = dag
            .view()
            .unwrap_or_else(|e| panic!("seed {seed:#x}, order {index}: fold failed: {e}"));
        assert_eq!(
            view, reference,
            "seed {seed:#x}, order {index}: the fold disagreed with order 0"
        );

        // And the head *list* is a set: presenting the same heads in a
        // different sequence cannot move the answer either.
        heads.reverse();
        let reversed = dag
            .fold(&heads)
            .unwrap_or_else(|e| panic!("seed {seed:#x}, order {index}: fold failed: {e}"));
        assert_eq!(
            reversed, reference,
            "seed {seed:#x}, order {index}: reversing the head list moved the fold"
        );
    }
}

/// gu2, from the D2 validation plan.
///
/// Setup: `grant(x)` concurrent with `revoke(x)`, plus a policy-change
/// concurrent with both that flips the tie-break away from deny precedence.
/// Asserted: the pair resolves under the policy folded at the pair's
/// greatest common prefix, which is the old one. Falsified by the concurrent
/// policy-change changing the verdict.
#[cfg(feature = "crypto")]
#[test]
fn a_concurrent_policy_change_does_not_arbitrate_its_own_concurrent_pair() {
    let (founder, mut dag) = founded(Policy::new(1, 1, 1, TieBreak::DenyPrecedence));
    let (admin, fork) = admins(&mut dag, &founder, 3);
    let subject = key(200);

    let granted = at(
        &mut dag,
        &admin[0],
        grant(&subject, Role::Member),
        vec![fork],
    );
    let revoked = at(&mut dag, &admin[1], deny(&subject), vec![fork]);
    let flipped = at(
        &mut dag,
        &admin[2],
        GovOp::PolicyChange {
            policy: Policy::new(1, 1, 1, TieBreak::GrantPrecedence),
        },
        vec![fork],
    );

    let view = dag.view().expect("the merged cut folds");

    // The policy change carried — otherwise the test would be asserting
    // that an inert operation changed nothing.
    assert_eq!(view.policy().tie_break(), TieBreak::GrantPrecedence);

    // And it still did not arbitrate the pair it raced. Deny precedence was
    // in force at the pair's common prefix, so the revocation wins.
    assert!(
        !view.is_member(&subject),
        "a policy change concurrent with a conflict must not arbitrate it"
    );
    let record = view
        .arbitrations()
        .get(&Subject::Principal(subject.to_owned()))
        .expect("the pair was arbitrated");
    assert_eq!(record.tie_break(), TieBreak::DenyPrecedence);
    assert_eq!(
        record.cut(),
        dag.greatest_common_prefix(&[granted, revoked])
            .expect("the pair has a common prefix"),
        "the arbitrating cut is the pair's greatest common prefix"
    );
    assert!(
        !dag.cut(record.cut())
            .expect("the arbitrating cut resolves")
            .contains(&flipped),
        "the concurrent policy change is not inside the cut that arbitrated"
    );

    // The control: the same three operations, with the policy change moved
    // into the pair's causal past. Now it *does* govern, and the grant wins.
    // Without this half the test above would pass against an implementation
    // that ignored the tie-break entirely.
    let (founder, mut dag) = founded(Policy::new(1, 1, 1, TieBreak::DenyPrecedence));
    let (admin, chain) = admins(&mut dag, &founder, 3);
    let earlier = at(
        &mut dag,
        &admin[2],
        GovOp::PolicyChange {
            policy: Policy::new(1, 1, 1, TieBreak::GrantPrecedence),
        },
        vec![chain],
    );
    at(
        &mut dag,
        &admin[0],
        grant(&subject, Role::Member),
        vec![earlier],
    );
    at(&mut dag, &admin[1], deny(&subject), vec![earlier]);

    let view = dag.view().expect("the control cut folds");
    assert_eq!(
        view.role_of(&subject),
        Some(Role::Member),
        "a policy change in the pair's past governs the pair"
    );
}

/// gu3, from the D2 validation plan.
///
/// Setup: three and then five mutually concurrent conflicting operations,
/// added in every permutation. Asserted: one joint verdict, equal to the
/// fold at the greatest common prefix of the whole set, independent of
/// insertion order. Falsified by a permutation producing a different
/// outcome, which is the pairwise-cascade failure the design names.
///
/// The arbitration count is what separates the two implementations from the
/// outside. A cascade over an n-member conflict set leaves n − 1 verdicts;
/// the joint rule leaves one, over the whole set, at one cut.
#[test]
fn an_n_ary_conflict_set_resolves_in_one_fold_at_one_cut() {
    for width in [3usize, 5] {
        let subject = key(200);
        let accountable = key(201);
        // Five *distinct* decisions, because two administrators writing
        // byte-identical operations are two votes for one decision rather
        // than two decisions racing.
        let contenders: Vec<GovOp> = vec![
            grant(&subject, Role::Member),
            deny(&subject),
            grant(&subject, Role::Admin),
            grant(&subject, Role::Observer),
            GovOp::Approve {
                principal: subject.to_owned(),
                role: Role::Member,
                credential: Credential::Agent {
                    accountable_to: accountable,
                },
            },
        ];
        let contenders = &contenders[..width];

        let mut permutations = Vec::new();
        permute(&mut (0..width).collect::<Vec<_>>(), 0, &mut permutations);
        assert_eq!(permutations.len(), (1..=width).product::<usize>());

        let mut reference: Option<GovView> = None;
        for order in &permutations {
            let (founder, mut dag) = founded(Policy::new(1, 1, 1, TieBreak::DenyPrecedence));
            let (admin, fork) =
                admins(&mut dag, &founder, u8::try_from(width + 1).unwrap_or(6));

            // A policy change concurrent with the whole set. It is not in
            // the joint cut, so it must not arbitrate — the n-ary rule and
            // gu2's rule are the same rule. Lite has no policy operation,
            // so its arm asserts the same joint fold without the decoy.
            #[cfg(feature = "crypto")]
            at(
                &mut dag,
                &admin[width],
                GovOp::PolicyChange {
                    policy: Policy::new(1, 1, 1, TieBreak::GrantPrecedence),
                },
                vec![fork],
            );

            let mut conflict = Vec::new();
            for slot in order {
                conflict.push(at(
                    &mut dag,
                    &admin[*slot],
                    contenders[*slot].clone(),
                    vec![fork],
                ));
            }

            let view = dag.view().expect("the conflicted cut folds");
            let record = view
                .arbitrations()
                .get(&Subject::Principal(subject.to_owned()))
                .unwrap_or_else(|| {
                    panic!("width {width}, order {order:?}: nothing arbitrated")
                });

            assert_eq!(
                record.conflict().len(),
                width,
                "width {width}, order {order:?}: the conflict set was not taken whole"
            );
            assert_eq!(
                view.arbitrations().len(),
                1,
                "width {width}, order {order:?}: {} arbitrations where the joint rule \
                 leaves exactly one; this is the pairwise cascade",
                view.arbitrations().len()
            );
            assert_eq!(
                record.cut(),
                dag.greatest_common_prefix(&conflict)
                    .expect("the conflict set has a common prefix"),
                "width {width}, order {order:?}: not folded at the whole set's prefix"
            );
            assert_eq!(
                record.tie_break(),
                TieBreak::DenyPrecedence,
                "width {width}, order {order:?}: the concurrent policy change arbitrated"
            );
            assert!(!view.is_member(&subject));

            match &reference {
                None => reference = Some(view),
                Some(first) => assert_eq!(
                    &view, first,
                    "width {width}, order {order:?}: a permutation changed the verdict"
                ),
            }
        }
    }
}

/// gu3b, from the D2 validation plan.
///
/// Setup: a conflict set arbitrated, then a further concurrent member of
/// the same set arrives. Asserted: nothing, today.
///
/// This exists as an executable statement of what note 12's required result
/// 1 still owes — the general mergeability theorem, which must show the
/// joint arbitration rule stable under late-arriving members of a conflict
/// set. D2 states mergeability only for conflict sets known at merge time,
/// and this is the case outside that scope: the lowest-hash rule is stable
/// under *nothing*, because a later operation with a lower hash simply
/// wins, and the verdict a replica already published changes underneath it.
///
/// It follows the suite's own convention of ignoring a test as a bug report
/// rather than leaving the gap silent, and it fails when un-ignored, which
/// is the point.
#[test]
#[ignore = "D2 states mergeability for conflict sets known at merge time; the general theorem is owed"]
fn a_late_arriving_member_of_a_conflict_set_is_not_yet_claimed() {
    let subject = key(200);
    let (founder, mut dag) = founded(Policy::new(1, 1, 1, TieBreak::DenyPrecedence));
    let (admin, fork) = admins(&mut dag, &founder, 6);

    // Two concurrent grants that the restriction order does not compare, so
    // the lowest hash decides.
    let first = at(
        &mut dag,
        &admin[0],
        grant(&subject, Role::Member),
        vec![fork],
    );
    let second = at(
        &mut dag,
        &admin[1],
        grant(&subject, Role::Admin),
        vec![fork],
    );
    let settled = dag.view().expect("the pair folds");
    let settled_role = settled.role_of(&subject);

    // A third member of the same conflict set arrives afterwards, with a
    // lower hash than either. It was concurrent all along; the only thing
    // that changed is that this replica has now seen it.
    let mut late = None;
    for candidate in 2..6u8 {
        let signed = SignedGovOp::sign(
            GovOp::Approve {
                principal: subject.to_owned(),
                role: Role::Observer,
                credential: Credential::Agent {
                    accountable_to: key(220 + candidate),
                },
            },
            vec![fork],
            &admin[usize::from(candidate)],
        );
        if signed.hash() < &first.min(second) {
            late = Some(signed);
            break;
        }
    }
    let late = late.expect("one of the candidates hashes below both incumbents");
    dag.insert(late).expect("the late member appends");

    let merged = dag.view().expect("the widened conflict set folds");
    assert_eq!(
        merged.role_of(&subject),
        settled_role,
        "the verdict on a conflict set must survive a late-arriving member of that set"
    );
}

/// gu4, from the D2 validation plan.
///
/// Setup: two operations the restriction order does not compare. Asserted:
/// both replicas pick the same winner, and the winner is the lower hash.
/// Falsified by any dependence on which replica asks.
///
/// Both halves of the rule are covered, because the tie-break leaves
/// different things uncompared in each. Two concurrent grants are not
/// ordered by deny precedence at all; two concurrent policies that trade one
/// quorum for another are not ordered by the restriction order.
#[test]
fn the_lowest_hash_breaks_what_policy_leaves_tied() {
    let subject = key(200);

    // Two replicas, meaning two DAGs built by inserting the same operations
    // in opposite orders.
    let mut answers = Vec::new();
    let mut winner = None;
    for reversed in [false, true] {
        let (founder, mut dag) = founded(Policy::new(1, 1, 1, TieBreak::DenyPrecedence));
        let (admin, fork) = admins(&mut dag, &founder, 4);

        let member = SignedGovOp::sign(grant(&subject, Role::Member), vec![fork], &admin[0]);
        let administrator =
            SignedGovOp::sign(grant(&subject, Role::Admin), vec![fork], &admin[1]);
        let lower = if member.hash() < administrator.hash() {
            Role::Member
        } else {
            Role::Admin
        };
        winner = Some(lower);

        let pair = if reversed {
            vec![administrator, member]
        } else {
            vec![member, administrator]
        };
        for op in pair {
            dag.insert(op).expect("a grant appends");
        }
        answers.push(dag.view().expect("the tied cut folds").role_of(&subject));
    }
    assert_eq!(
        answers[0], answers[1],
        "the winner must not depend on which replica asks"
    );
    assert_eq!(
        answers[0], winner,
        "deny precedence does not compare two grants, so the lower hash wins"
    );

    // The policy half: two concurrent changes that each raise one quorum
    // and lower another, so neither is the stricter. Crypto only — the
    // lite build has no policy operation to race.
    #[cfg(feature = "crypto")]
    {
        let (founder, mut dag) = founded(Policy::new(1, 1, 1, TieBreak::DenyPrecedence));
        let (admin, fork) = admins(&mut dag, &founder, 4);
        let stricter_admission = Policy::new(3, 1, 1, TieBreak::DenyPrecedence);
        let stricter_revocation = Policy::new(1, 3, 1, TieBreak::DenyPrecedence);
        assert!(!stricter_admission.is_at_least_as_restrictive_as(&stricter_revocation));
        assert!(!stricter_revocation.is_at_least_as_restrictive_as(&stricter_admission));

        let one = SignedGovOp::sign(
            GovOp::PolicyChange {
                policy: stricter_admission,
            },
            vec![fork],
            &admin[0],
        );
        let other = SignedGovOp::sign(
            GovOp::PolicyChange {
                policy: stricter_revocation,
            },
            vec![fork],
            &admin[1],
        );
        let expected = if one.hash() < other.hash() {
            stricter_admission
        } else {
            stricter_revocation
        };
        dag.insert(one).expect("a policy change appends");
        dag.insert(other).expect("a policy change appends");
        assert_eq!(
            *dag.view().expect("the tied policy folds").policy(),
            expected,
            "an uncompared pair of policies resolves to the lower hash, and to a policy \
         somebody actually signed"
        );
    }
}

/// gu7, from the D2 validation plan.
///
/// Setup: a quorum-valid retirement of the last admin, and the composite
/// promote-and-retire that is meant to replace it. Asserted: the first is
/// rejected, the second accepted. Falsified by a quorum-valid history that
/// strands governance, which is note 12's required result 3.
#[test]
fn a_governance_operation_that_would_empty_the_admin_role_is_invalid() {
    let policy = Policy::new(1, 1, 1, TieBreak::DenyPrecedence);
    let successor = keypair(50);

    // The rule is not "revocation of an administrator never works": with two
    // administrators, revoking one is ordinary business and leaves no
    // refusal behind. Without this half the assertions below would pass
    // against an implementation that refused every revocation.
    let (founder, mut dag) = founded(policy);
    let deputy = keypair(11);
    tip(&mut dag, &founder, grant(&deputy.public(), Role::Admin));
    tip(&mut dag, &deputy, deny(&founder.public()));
    let view = dag.view().expect("the two-admin cut folds");
    assert!(!view.is_member(&founder.public()));
    assert_eq!(view.role_of(&deputy.public()), Some(Role::Admin));
    assert!(view.refused_for_stranding().is_empty());

    // Now the deputy is the last administrator and retires itself. The
    // quorum is satisfied — one administrator, a quorum of one — and the
    // operation is still invalid.
    let mut stranding = dag.clone();
    let retirement = tip(&mut stranding, &deputy, deny(&deputy.public()));
    let view = stranding.view().expect("the stranding cut folds");
    assert!(
        view.refused_for_stranding().contains(&retirement),
        "a quorum-valid retirement of the last administrator must be refused"
    );
    assert_eq!(
        view.role_of(&deputy.public()),
        Some(Role::Admin),
        "the refusal has to have an effect: the cluster stays governable"
    );
    assert_eq!(view.admins().count(), 1);

    // The composite is the same retirement with a successor in the same
    // step, and it is accepted, because its post-state has an administrator
    // in it. This is what makes the rule an invariant rather than a trap.
    let mut handover = dag;
    tip(
        &mut handover,
        &deputy,
        GovOp::Succeed {
            successor: successor.public(),
            credential: Credential::Human,
            retiring: deputy.public(),
        },
    );
    let view = handover.view().expect("the handover cut folds");
    assert!(
        view.refused_for_stranding().is_empty(),
        "a composite promote-and-retire is accepted"
    );
    assert_eq!(view.role_of(&successor.public()), Some(Role::Admin));
    assert!(!view.is_member(&deputy.public()));
    assert_eq!(view.admins().count(), 1);
}

#[test]
fn demoting_the_last_administrator_is_the_same_stranding_spelled_differently() {
    // The rule has to be about the act and not about the operation's name,
    // or `Approve{last_admin, Member}` walks around it.
    let (founder, mut dag) = founded(Policy::new(1, 1, 1, TieBreak::DenyPrecedence));
    let demotion = tip(&mut dag, &founder, grant(&founder.public(), Role::Member));
    let view = dag.view().expect("the demotion cut folds");
    assert!(view.refused_for_stranding().contains(&demotion));
    assert_eq!(view.role_of(&founder.public()), Some(Role::Admin));
}

#[test]
fn two_administrators_revoking_each_other_concurrently_keep_the_cluster_governable() {
    let (founder, mut dag) = founded(Policy::new(1, 1, 1, TieBreak::DenyPrecedence));
    let (admin, fork) = admins(&mut dag, &founder, 2);
    // The founder steps aside first so that exactly two administrators are
    // left to destroy each other.
    let handover = at(
        &mut dag,
        &founder,
        GovOp::Succeed {
            successor: admin[0].public(),
            credential: Credential::Human,
            retiring: founder.public(),
        },
        vec![fork],
    );
    let one = at(
        &mut dag,
        &admin[0],
        deny(&admin[1].public()),
        vec![handover],
    );
    let other = at(
        &mut dag,
        &admin[1],
        deny(&admin[0].public()),
        vec![handover],
    );

    let view = dag.view().expect("the mutual revocation folds");
    assert_eq!(
        view.admins().count(),
        2,
        "refusing both revocations is the only answer with no ordering in it"
    );
    assert!(view.refused_for_stranding().contains(&one));
    assert!(view.refused_for_stranding().contains(&other));
}

#[test]
fn a_vote_is_cast_under_the_authority_its_author_held_at_the_time() {
    // The vote is concurrent with its author's own admission, so at the
    // vote's own causal position the author is nobody. Judging it against
    // the outer cut instead would let an admission reach backwards and
    // validate work done before it.
    let (founder, mut dag) = founded(Policy::new(1, 1, 1, TieBreak::DenyPrecedence));
    let stranger = keypair(60);
    let subject = key(200);
    let root = dag.heads().heads()[0];
    at(
        &mut dag,
        &founder,
        grant(&stranger.public(), Role::Admin),
        vec![root],
    );
    at(
        &mut dag,
        &stranger,
        grant(&subject, Role::Member),
        vec![root],
    );

    let view = dag.view().expect("the cut folds");
    assert_eq!(view.role_of(&stranger.public()), Some(Role::Admin));
    assert!(
        !view.is_member(&subject),
        "an operation written without authority does not gain it retroactively"
    );
}

#[cfg(feature = "crypto")]
#[test]
fn a_quorum_is_a_count_of_distinct_administrators() {
    // The cluster is founded under a quorum of one — a founder who could
    // not admit anybody would have nobody to raise the quorum with — and
    // raises it once there are two administrators to satisfy it.
    let (founder, mut dag) = founded(Policy::new(1, 1, 1, TieBreak::DenyPrecedence));
    let (admin, _) = admins(&mut dag, &founder, 2);
    let subject = key(200);
    let chain = tip(
        &mut dag,
        &founder,
        GovOp::PolicyChange {
            policy: Policy::new(2, 2, 1, TieBreak::DenyPrecedence),
        },
    );

    // One vote is not a quorum of two.
    let first = at(
        &mut dag,
        &admin[0],
        grant(&subject, Role::Member),
        vec![chain],
    );
    assert!(!dag.view().expect("folds").is_member(&subject));

    // A second, identical operation from a second administrator is a second
    // vote for the same decision, and it carries.
    at(
        &mut dag,
        &admin[1],
        grant(&subject, Role::Member),
        vec![first],
    );
    assert_eq!(
        dag.view().expect("folds").role_of(&subject),
        Some(Role::Member)
    );
}

#[test]
fn an_observer_writes_nothing_that_counts() {
    let (founder, mut dag) = founded(Policy::new(1, 1, 1, TieBreak::DenyPrecedence));
    let observer = keypair(70);
    let subject = key(200);
    tip(
        &mut dag,
        &founder,
        grant(&observer.public(), Role::Observer),
    );
    tip(&mut dag, &observer, grant(&subject, Role::Member));
    tip(
        &mut dag,
        &observer,
        GovOp::Invite {
            invitee: subject.to_owned(),
            role: Role::Member,
            credential: Credential::Human,
        },
    );

    let view = dag.view().expect("folds");
    assert_eq!(view.role_of(&observer.public()), Some(Role::Observer));
    assert!(!view.is_member(&subject), "an observer cannot admit anyone");
    assert!(
        view.invitations().is_empty(),
        "nor can it invite: the audit seat holds the stream and writes nothing"
    );
}

#[test]
fn an_invitation_stands_until_the_invitee_is_admitted() {
    let (founder, mut dag) = founded(Policy::new(1, 1, 1, TieBreak::DenyPrecedence));
    let invitee = key(80);
    tip(
        &mut dag,
        &founder,
        GovOp::Invite {
            invitee: invitee.to_owned(),
            role: Role::Member,
            credential: Credential::Human,
        },
    );
    let view = dag.view().expect("folds");
    let invitation = view.invitations().get(&invitee).expect("the offer stands");
    assert_eq!(invitation.role(), Role::Member);
    assert_eq!(invitation.inviter(), &founder.public());

    tip(&mut dag, &founder, grant(&invitee, Role::Member));
    let view = dag.view().expect("folds");
    assert!(view.invitations().is_empty());
    assert!(view.is_member(&invitee));
}

#[test]
fn a_later_decision_supersedes_rather_than_conflicts_with_an_earlier_one() {
    // Causally ordered decisions are a state change, not a race, and a fold
    // that arbitrated them would report a conflict on every ordinary
    // membership change in the cluster's history.
    let (founder, mut dag) = founded(Policy::new(1, 1, 1, TieBreak::DenyPrecedence));
    let subject = key(200);
    tip(&mut dag, &founder, grant(&subject, Role::Member));
    tip(&mut dag, &founder, grant(&subject, Role::Admin));
    let view = dag.view().expect("folds");
    assert_eq!(view.role_of(&subject), Some(Role::Admin));
    assert!(view.arbitrations().is_empty());
}

#[test]
fn folding_at_a_head_this_replica_does_not_hold_is_refused() {
    let (_, dag) = founded(Policy::default());
    let stranger = Hash::from_bytes([0x99; 32]);
    assert!(matches!(
        dag.fold(&[stranger]),
        Err(GovernanceError::UnknownHead { head }) if head == stranger
    ));
}

/// lu5, from the D2-lite ablation plan — a known limit, asserted.
///
/// Setup: an admission minted by a peer with no authority whatsoever — no
/// keypair, no seed, nothing but knowledge of an admin's display string —
/// through the same unsigned constructor the lite wire codec funnels every
/// arriving frame through.
///
/// Asserted: the fold applies it. The forgery *succeeds* — the subject is
/// a member, admitted by an operation its claimed author never wrote.
/// This is the design's stated first limit priced as a test rather than
/// hidden: any peer, or any middlebox, can mint an `Admit{anyone}` or
/// `Revoke{anyone}`, which is acceptable only inside a closed deployment
/// of mutually trusting replicas and under no other trust model.
///
/// Falsified by: rejection — a claim of authentication this build cannot
/// make. In the `g7`/`g8` style, this test fails loudly the day someone
/// half-adds verification and believes the deployment is protected.
#[cfg(not(feature = "crypto"))]
#[test]
fn a_forged_admit_folds_as_if_authentic() {
    let (founder, mut dag) = founded(Policy::default());
    let head = dag.heads().heads().to_vec();

    // The forger's entire toolkit: two strings. The admin's display id is
    // public in every frame it ever sent, and the subject is whatever the
    // forger wants admitted.
    let claimed_admin =
        crate::principal::Principal::from_display_id(&founder.public().display_id())
            .expect("a display id reads back as a principal");
    let planted = crate::principal::Principal::from_display_id("planted-by-nobody")
        .expect("any non-empty string is a lite principal");

    let forged =
        SignedGovOp::from_parts_unsigned(grant(&planted, Role::Member), head, claimed_admin);
    dag.insert(forged)
        .expect("the lite DAG checks shape, not authorship");

    let view = dag.view().expect("the forged history folds");
    assert!(
        view.is_member(&planted),
        "the forgery was refused — this build has no means to refuse it, \
         so a refusal here means someone half-added authentication"
    );
}

/// Every permutation of `slots`, appended to `out`.
fn permute(slots: &mut Vec<usize>, start: usize, out: &mut Vec<Vec<usize>>) {
    if start + 1 >= slots.len() {
        out.push(slots.clone());
        return;
    }
    for index in start..slots.len() {
        slots.swap(start, index);
        permute(slots, start + 1, out);
        slots.swap(start, index);
    }
}
