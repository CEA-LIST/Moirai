//! Detecting a forked history, and voiding what the fork certified.

use std::collections::{BTreeMap, BTreeSet};

use crate::seam::hash::Hash;

use crate::{
    dag::{Ancestry, GovDag},
    principal::Principal,
};

/// Whether one author's operations are totally ordered by causality — that is,
/// whether the author wrote a chain and therefore did not fork.
///
/// # Why the sort settles it, and settles it exactly
///
/// The cut's topological order is a linear extension of causality, so an
/// ancestor always sits before its descendant in it. If the author's operations
/// form a chain, ordering them by that position *is* the chain's own order, and
/// every consecutive pair is then ancestor-related; transitivity carries it to
/// every pair. If they do not, some consecutive pair is not, and the pairwise
/// scan runs. So this answers `true` for exactly the chains and never for a
/// fork, which is what lets [`detect`] skip the scan without skipping a case.
///
/// Linear in the author's operations after the sort, against the quadratic scan
/// it replaces. An honest author writes at its own heads and so writes a chain,
/// which makes this the path every governance log that has not been attacked
/// takes: `detect` was 43 % of a fold at two hundred operations, and almost all
/// of it was this question asked pair by pair.
fn is_chain(ancestry: &Ancestry, ops: &[Hash]) -> bool {
    if ops.len() < 2 {
        return true;
    }
    let mut ordered: Vec<&Hash> = ops.iter().collect();
    ordered.sort_unstable_by_key(|hash| ancestry.position(hash));
    ordered
        .windows(2)
        .all(|pair| ancestry.is_ancestor(pair[0], pair[1]))
}

/// Who has provably forked their own history within a cut, and which of their
/// operations that fork voids.
///
/// # The rule, and why it is a proof rather than a suspicion
///
/// An honest author always signs at its current local heads, and its own last
/// operation is always among them, so an honest author's operations form a
/// chain. Two operations by one author that are *concurrent with each other*
/// therefore cannot both come from one honest history: the author must have
/// hidden the first from itself when it wrote the second, which is what showing
/// two partitions different histories looks like from inside the DAG. Both
/// signatures are in the log, so the proof travels with the evidence and every
/// replica holding both derives the same answer.
///
/// This is the shape Elvinger, Oster and Charoy chose a hash-DAG for. A version
/// vector would have authenticated the equivocation after the fact; predecessor
/// hashes make it structural.
///
/// # What is voided, and what deliberately is not
///
/// Exactly the operations that are concurrent with another by the same author —
/// the fork's two arms and everything either arm went on to say. Not the
/// author's history *before* the fork, and this is the whole difference between
/// a rule that works and one that hands the attacker the cluster. D2 says the
/// fold must revert to the governance state at the fork's common context. An
/// equivocating founder that had already admitted two honest administrators
/// before it forked has, on the total reading, those admissions voided too, and
/// then it stands as the sole surviving administrator — which is precisely the
/// capture the rule exists to make unreachable. Pre-fork operations lie in the
/// causal past of both arms, so they are concurrent with nothing of the
/// author's, and this rule leaves them exactly where they are.
///
/// With a quorum expressed as a count of distinct administrators who wrote the
/// same decision, removing the forked operations *is* voiding the equivocator's
/// contribution to every quorum it propped up: a decision it helped certify
/// falls back below its threshold and re-folds away, and a decision that had the
/// votes without it is untouched. That is the design's rule expressed once
/// rather than once per operation kind.
///
/// The genesis needs no exemption. It is an ancestor of every other operation in
/// any cut that contains it, so it is concurrent with nothing and this rule
/// cannot reach it.
///
/// The equivocator also keeps its own membership. Removing it is an eviction,
/// and eviction *policy* — on what evidence, after how long, decided by whom —
/// belongs to Proposal A. What this branch guarantees is narrower and
/// sufficient: every operation the fork produced is inert, so the fork can never
/// again move any replica's fold.
///
/// # Monotone by construction
///
/// The test is existential over pairs inside the cut, so a larger cut can only
/// add pairs, only add equivocators, and only add voided operations. A replica
/// holding one arm of a fork has not converged yet; it can never compute a void
/// set that the other arm would shrink. That is what makes the rule safe to act
/// on before the evidence is complete, and `gu6` is what holds it to account.
pub(crate) fn detect(
    dag: &GovDag,
    cut: &BTreeSet<Hash>,
    ancestry: &Ancestry,
) -> (BTreeSet<Principal>, BTreeSet<Hash>) {
    let mut by_author: BTreeMap<Principal, Vec<Hash>> = BTreeMap::new();
    for hash in cut {
        if let Some(op) = dag.get(hash) {
            by_author
                .entry(op.author().to_owned())
                .or_default()
                .push(*hash);
        }
    }

    let mut equivocators = BTreeSet::new();
    let mut voids = BTreeSet::new();
    for (author, ops) in &by_author {
        if is_chain(ancestry, ops) {
            continue;
        }
        // Quadratic in one author's own operation count, which is the honest
        // cost of an existential over pairs — and reached only for an author
        // that has actually forked, because [`is_chain`] settles an honest one
        // in linear time.
        let forked: Vec<Hash> = ops
            .iter()
            .filter(|one| {
                ops.iter().any(|other| {
                    other != *one
                        && !ancestry.is_ancestor(one, other)
                        && !ancestry.is_ancestor(other, one)
                })
            })
            .copied()
            .collect();
        if !forked.is_empty() {
            equivocators.insert(author.to_owned());
            voids.extend(forked);
        }
    }
    (equivocators, voids)
}

#[cfg(test)]
mod tests {
    use crate::seam::hash::Hash;
    use crate::{
        dag::GovDag,
        key::ReplicaKeypair,
        op::{GovOp, SignedGovOp},
        policy::{Credential, Policy, Role, TieBreak},
        session::GenesisCertificate,
        testkit::{key, keypair},
        view::GovView,
    };
    use std::collections::BTreeSet;

    /// Append one operation at a chosen cut and return its hash.
    fn at(dag: &mut GovDag, signer: &ReplicaKeypair, op: GovOp, predecessors: Vec<Hash>) -> Hash {
        dag.insert(SignedGovOp::sign(op, predecessors, signer))
            .expect("a well-formed operation appends")
    }

    fn grant(principal: &crate::key::PublicKey, role: Role) -> GovOp {
        GovOp::Approve {
            principal: *principal,
            role,
            credential: Credential::Human,
        }
    }

    fn deny(principal: &crate::key::PublicKey) -> GovOp {
        GovOp::Revoke {
            principal: *principal,
        }
    }

    /// The set of principals a view calls administrators.
    fn admins(view: &GovView) -> BTreeSet<crate::key::PublicKey> {
        view.admins().copied().collect()
    }

    /// gu5, from the D2 validation plan.
    ///
    /// Setup: the single-equivocator capture, built explicitly. One Byzantine
    /// admin signs contradictory revocations on both sides of a fork; each
    /// side's quorum certifies. Asserted: on merge, both quorums are void, the
    /// fold reverts to the governance state at the fork's common context, and
    /// the equivocator is not the sole surviving admin. Falsified by the
    /// captured end-state being reachable from a converged log.
    ///
    /// The attacker is the *founder*, which is what makes the capture worth
    /// defending against: it is the one principal whose authority survives
    /// having every operation it wrote thrown away, so if the void rule
    /// discarded an equivocator's whole history rather than the forked part of
    /// it, this attacker would end up holding the cluster alone.
    #[test]
    fn a_quorum_containing_a_proven_equivocator_is_void() {
        let attacker = keypair(1);
        // A revocation quorum of two is what makes the double signature
        // load-bearing: neither honest administrator can revoke the other
        // alone, and the attacker's signature is the second vote on both sides.
        let genesis = GenesisCertificate::create(
            &attacker,
            "cea-crdt",
            Policy::new(1, 2, 1, TieBreak::DenyPrecedence),
        );
        let mut dag = GovDag::from_genesis(genesis);
        let alice = keypair(2);
        let bob = keypair(3);

        let root = dag.heads().heads()[0];
        let admitted_alice = at(
            &mut dag,
            &attacker,
            grant(&alice.public(), Role::Admin),
            vec![root],
        );
        let fork = at(
            &mut dag,
            &attacker,
            grant(&bob.public(), Role::Admin),
            vec![admitted_alice],
        );
        let at_fork = dag.fold(&[fork]).expect("the common context folds");
        assert_eq!(
            admins(&at_fork),
            BTreeSet::from([attacker.public(), alice.public(), bob.public()]),
            "the fork's common context has three administrators"
        );

        // Partition one: Alice moves against Bob, and the attacker seconds her.
        let alice_moves = at(&mut dag, &alice, deny(&bob.public()), vec![fork]);
        let seconded_alice = at(&mut dag, &attacker, deny(&bob.public()), vec![alice_moves]);

        // Partition two: Bob moves against Alice, and the attacker seconds him
        // too, from a cut that hides partition one.
        let bob_moves = at(&mut dag, &bob, deny(&alice.public()), vec![fork]);
        let seconded_bob = at(&mut dag, &attacker, deny(&alice.public()), vec![bob_moves]);

        // Each side's quorum genuinely certifies while it stands alone. Without
        // this the merge assertion below would be asserting that nothing ever
        // happened.
        let side_one = dag.fold(&[seconded_alice]).expect("partition one folds");
        assert!(
            !side_one.is_member(&bob.public()),
            "partition one revoked Bob"
        );
        assert!(side_one.equivocators().is_empty());
        let side_two = dag.fold(&[seconded_bob]).expect("partition two folds");
        assert!(
            !side_two.is_member(&alice.public()),
            "partition two revoked Alice"
        );
        assert!(side_two.equivocators().is_empty());

        // The merge. The very evidence that certified both quorums is the proof
        // that voids them: two operations by one author, concurrent with each
        // other, both signed.
        let merged = dag.view().expect("the merged cut folds");
        assert_eq!(
            merged.equivocators(),
            &BTreeSet::from([attacker.public()]),
            "the double signature is the proof"
        );
        assert_eq!(
            merged.voids(),
            &BTreeSet::from([seconded_alice, seconded_bob]),
            "exactly the forked operations are void, and nothing the attacker wrote before"
        );

        // The captured end-state is unreachable: the attacker does not stand
        // alone, and the fold has reverted to the fork's common context.
        assert_ne!(
            admins(&merged),
            BTreeSet::from([attacker.public()]),
            "the attacker must not be the sole surviving administrator"
        );
        assert_eq!(
            merged.members(),
            at_fork.members(),
            "the fold reverts to the governance state at the fork's common context"
        );
        assert!(merged.is_member(&alice.public()) && merged.is_member(&bob.public()));
    }

    /// gu6, from the D2 validation plan.
    ///
    /// Setup: an evidence ladder with three rungs and a non-empty first rung,
    /// because "one signature against two" is not a test. Evidence `e1` is a
    /// completed equivocation by one admin, yielding void set `S1`; then
    /// `e1 + e2` yields `S2`; then `e1 + e2 + e3` yields `S3`. Asserted: `S1` is
    /// non-empty, `S1` is a strict subset of `S2`, `S2` is a strict subset of
    /// `S3`, and separately the fold under `S1` differs from the fold under
    /// `S2` in at least one member's role.
    ///
    /// Falsified by a void set that shrinks when evidence grows, which would
    /// make convergence depend on message order, or by a void set whose growth
    /// changes no fold, which would mean the rule has a shape and no effect. The
    /// strictness and the fold assertion together are what stop this passing
    /// against an implementation that returns the empty set for every input.
    #[test]
    fn the_void_set_grows_strictly_and_changes_the_fold_as_evidence_arrives() {
        let founder = keypair(1);
        let genesis = GenesisCertificate::create(
            &founder,
            "cea-crdt",
            Policy::new(1, 2, 1, TieBreak::DenyPrecedence),
        );
        let mut dag = GovDag::from_genesis(genesis);
        let first = keypair(2);
        let second = keypair(3);
        let third = keypair(4);
        let member = key(5);

        // A chain: three administrators, one ordinary member, then the
        // admission quorum is raised to two so that a promotion needs a second
        // signature and losing one signature undoes it.
        let mut head = dag.heads().heads()[0];
        for admin in [&first, &second, &third] {
            head = at(
                &mut dag,
                &founder,
                grant(&admin.public(), Role::Admin),
                vec![head],
            );
        }
        head = at(&mut dag, &founder, grant(&member, Role::Member), vec![head]);
        let raised = at(
            &mut dag,
            &founder,
            GovOp::PolicyChange {
                policy: Policy::new(2, 2, 2, TieBreak::DenyPrecedence),
            },
            vec![head],
        );

        // The promotion: the founder proposes, the second administrator
        // seconds. Two distinct administrators, a quorum of two.
        let proposed = at(
            &mut dag,
            &founder,
            grant(&member, Role::Admin),
            vec![raised],
        );
        let seconded = at(
            &mut dag,
            &second,
            grant(&member, Role::Admin),
            vec![proposed],
        );

        // Rung one: the first administrator forks its own history. Two invites,
        // concurrent with each other, both signed.
        let e1a = at(&mut dag, &first, invite(&key(10)), vec![seconded]);
        let e1b = at(&mut dag, &first, invite(&key(11)), vec![seconded]);

        // Rung two: the second administrator forks too, and one arm of *its*
        // fork is the operation that seconded the promotion.
        let e2 = at(&mut dag, &second, invite(&key(12)), vec![proposed]);

        // Rung three: the third administrator forks as well.
        let e3a = at(&mut dag, &third, invite(&key(13)), vec![seconded]);
        let e3b = at(&mut dag, &third, invite(&key(14)), vec![seconded]);

        let rung_one = dag.fold(&[e1a, e1b]).expect("rung one folds");
        let rung_two = dag.fold(&[e1a, e1b, e2]).expect("rung two folds");
        let rung_three = dag
            .fold(&[e1a, e1b, e2, e3a, e3b])
            .expect("rung three folds");

        let s1 = rung_one.voids();
        let s2 = rung_two.voids();
        let s3 = rung_three.voids();

        // Non-empty first rung. A rule that returned the empty set for every
        // input fails right here, which a plain subset assertion would have
        // accepted.
        assert_eq!(
            s1,
            &BTreeSet::from([e1a, e1b]),
            "the first rung is a completed equivocation, not a suspicion"
        );
        assert!(s1.is_subset(s2) && s1.len() < s2.len(), "S1 ⊊ S2");
        assert!(s2.is_subset(s3) && s2.len() < s3.len(), "S2 ⊊ S3");
        assert_eq!(s2, &BTreeSet::from([e1a, e1b, seconded, e2]));
        assert_eq!(
            s3,
            &BTreeSet::from([e1a, e1b, seconded, e2, e3a, e3b]),
            "each rung adds exactly the forked operations of one more author"
        );

        // The equivocator set grows with it, and never the other way.
        assert_eq!(rung_one.equivocators(), &BTreeSet::from([first.public()]));
        assert_eq!(
            rung_two.equivocators(),
            &BTreeSet::from([first.public(), second.public()])
        );
        assert_eq!(
            rung_three.equivocators(),
            &BTreeSet::from([first.public(), second.public(), third.public()])
        );

        // And the growth changes the fold. Losing the second administrator's
        // signature drops the promotion back below its quorum, so the member
        // reverts to the role the earlier, single-signature-era admission gave
        // it. A void set with a shape and no effect fails here.
        assert_eq!(
            rung_one.role_of(&member),
            Some(Role::Admin),
            "the promotion carried while the second signature stood"
        );
        assert_eq!(
            rung_two.role_of(&member),
            Some(Role::Member),
            "voiding the seconding signature re-folds the right it admitted"
        );
        assert_ne!(rung_one.role_of(&member), rung_two.role_of(&member));
    }

    fn invite(invitee: &crate::key::PublicKey) -> GovOp {
        GovOp::Invite {
            invitee: *invitee,
            role: Role::Member,
            credential: Credential::Human,
        }
    }

    #[test]
    fn an_honest_writer_that_chains_its_own_history_is_never_an_equivocator() {
        // The rule has to be discriminating, or every busy administrator is an
        // attacker. A writer that always extends from its own last operation
        // produces a chain, and a chain has no concurrent pair in it.
        let founder = keypair(1);
        let genesis = GenesisCertificate::create(&founder, "cea-crdt", Policy::default());
        let mut dag = GovDag::from_genesis(genesis);
        for index in 2..8u8 {
            let heads = dag.heads().heads().to_vec();
            at(&mut dag, &founder, grant(&key(index), Role::Member), heads);
        }
        let view = dag.view().expect("folds");
        assert!(view.equivocators().is_empty());
        assert!(view.voids().is_empty());
        assert_eq!(view.members().len(), 7);
    }

    #[test]
    fn a_forks_pre_history_survives_it() {
        // The half of the rule that decides whether the capture in gu5 works.
        // Operations written before the fork lie in the causal past of both
        // arms, so they are concurrent with nothing and stay exactly where they
        // are.
        let attacker = keypair(1);
        let genesis = GenesisCertificate::create(&attacker, "cea-crdt", Policy::default());
        let mut dag = GovDag::from_genesis(genesis);
        let honest = key(2);
        let root = dag.heads().heads()[0];
        let before = at(
            &mut dag,
            &attacker,
            grant(&honest, Role::Member),
            vec![root],
        );
        at(&mut dag, &attacker, invite(&key(3)), vec![before]);
        at(&mut dag, &attacker, invite(&key(4)), vec![before]);

        let view = dag.view().expect("folds");
        assert_eq!(view.equivocators().len(), 1);
        assert_eq!(view.voids().len(), 2, "the two arms, and nothing older");
        assert!(!view.voids().contains(&before));
        assert!(
            view.is_member(&honest),
            "a right admitted before the fork is not undone by the fork"
        );
    }
}
