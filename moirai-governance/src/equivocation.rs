//! Detecting a forked history, and voiding what the fork certified.

use std::collections::{BTreeMap, BTreeSet};

use moirai_protocol::governance::hash::Hash;

use crate::{
    dag::{Ancestry, GovDag},
    key::PublicKey,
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
) -> (BTreeSet<PublicKey>, BTreeSet<Hash>) {
    let mut by_author: BTreeMap<PublicKey, Vec<Hash>> = BTreeMap::new();
    for hash in cut {
        if let Some(op) = dag.get(hash) {
            by_author.entry(*op.author()).or_default().push(*hash);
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
            equivocators.insert(*author);
            voids.extend(forked);
        }
    }
    (equivocators, voids)
}

#[cfg(test)]
mod tests;
