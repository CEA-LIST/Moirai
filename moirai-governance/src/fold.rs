//! The fold: from a cut of the governance DAG to the membership it means.
//!
//! # The one property everything else rests on
//!
//! `fold(heads)` is a pure function of the head set. Not of the local clock,
//! not of the order operations arrived in, not of anything a socket touched.
//! Two replicas holding the same heads derive the same member set, the same
//! roles and the same policy, which is what turns an admission decision into
//! something replicas converge on rather than negotiate.
//!
//! # How a quorum is expressed
//!
//! A governance operation carries one signature, so a quorum is not a
//! co-signature bundle: it is a *count of distinct administrators who wrote the
//! same decision*. `Approve{p, Member}` by two admins is one decision with two
//! votes. This is what makes the equivocation rule a single subtraction rather
//! than a special case per operation kind — dropping an equivocator's
//! operations drops its contribution to every quorum at once — and it is the
//! shape Proposal F extends when it adds threshold co-signatures.
//!
//! # Where each question is asked
//!
//! Three different cuts, and conflating any two of them is the plausible wrong
//! implementation:
//!
//! - **Whether a voter had authority** is asked at the vote's *own* causal
//!   position. A vote is cast under the authority its author held when it cast
//!   it, so an admin promoted after a vote does not retroactively validate it,
//!   and an admin revoked after a vote does not retroactively invalidate it.
//! - **How large the quorum is** is asked at the greatest common causal prefix
//!   of the decision's own votes. A quorum raised concurrently with a decision
//!   does not apply to it.
//! - **Which of several concurrent decisions wins** is asked at the greatest
//!   common causal prefix of the *whole conflict set*, once. That is D2's n-ary
//!   rule, and it is why a three-way race is one fold at one cut instead of a
//!   cascade of pairwise verdicts whose outcome would depend on evaluation
//!   order.
//!
//! # Cost, stated rather than discovered
//!
//! Each of those questions is a nested fold at a strictly smaller cut, memoized
//! on the head list it was asked for. A fold at `n` operations therefore folds
//! at `n` smaller cuts, and each of *those* costs `O(n^2)` in the ancestry and
//! in the per-decision common prefix — so a fold whose memo lived for one call
//! was `O(|G|^3)`, measured at 964 ms for the two-hundredth operation of a
//! two-hundred-operation log and 234 ms per apply averaged over building it.
//!
//! Three changes, none of them to the semantics. [`FoldMemo`] outlives the call,
//! so a replica pays for each distinct cut once in its lifetime rather than once
//! per apply; it also holds the common prefix of each ballot, which was the
//! other walk over the whole past. [`crate::equivocation`] settles an author who
//! wrote a chain — which is every honest author — without the pairwise scan. And
//! [`Ancestry`] is a bitmap over the cut's topological order rather than an
//! ancestor set per operation. What remains is one `O(|G|^2)` bitmap build per
//! apply, at about one bit of work per pair.
//!
//! The fold is still the reference implementation the rest of the branch is
//! checked against, and it is still a pure function of the head set: everything
//! above is a cache of that function or a short circuit that provably agrees
//! with it, which is why decision (d)'s *incremental* view — a second
//! implementation of the fold living beside this one — is still not taken.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::{Debug, Formatter, Result as FmtResult},
    sync::Arc,
};

use moirai_protocol::governance::hash::Hash;

#[cfg(feature = "crypto")]
use crate::equivocation::detect;
use crate::{
    dag::{Ancestry, GovDag},
    error::GovernanceError,
    op::{GovOp, SignedGovOp},
    policy::{Credential, Policy, Role, TieBreak},
    principal::Principal,
    view::{Arbitration, GovView, Invitation, Membership, Subject},
};

/// How many folds one memo will remember. See [`FoldMemo::insert`] for what
/// happens at the bound.
///
/// The same number [`crate::fence::MAX_TIES`] uses, for the same reason: a
/// replica must not grow a derived structure without a stated ceiling, and a
/// ceiling nobody has ever reached is the right kind of ceiling. A governance
/// log needs one entry per operation, so this is a cluster that has written
/// sixty-five thousand membership decisions.
pub(crate) const MAX_FOLD_MEMO: usize = 65_536;

/// Folds already computed, keyed by the canonicalised head list they were asked
/// for.
///
/// Keyed by the head list rather than by the cut it expands to because a head
/// list is short — one hash after any quiet period — so a key comparison costs a
/// handful of bytes instead of the whole history. The trade is that two head
/// lists naming the same cut, which happens when one of them redundantly names
/// an ancestor of another head, get two entries holding equal values. That is a
/// missed cache hit and never a wrong answer, because the value is a function of
/// the cut either way.
///
/// # Why this outlives one fold
///
/// It did not, and that was the whole of the cost the evaluation measured. Every
/// fold asks a nested fold at each operation's own predecessors, so a fold at a
/// cut of `n` operations folds at `n` smaller cuts; each of those costs `O(n^2)`
/// in its own right, and a memo thrown away at the end of the call meant the
/// next apply did all of it again. That is `O(|G|^3)` per apply — 964 ms for the
/// two-hundredth operation of a two-hundred-operation log, measured.
///
/// The cut a head list names is *immutable*: [`GovDag`] is append-only and
/// [`GovDag::cut`] refuses a head it does not hold, so an entry is only ever
/// written for a cut that was complete when it was written and complete cuts do
/// not change. A memo entry can therefore be carried between applies, and the
/// answer it holds is the answer the fold would recompute — which is what
/// [`crate::plane::GovPlane`] does with it.
///
/// # What it costs to keep
///
/// One [`GovView`] per distinct cut, shared by [`Arc`] rather than copied, so
/// the ceiling is `MAX_FOLD_MEMO` views. Bounded, and — unlike the tie ledger —
/// reaching the bound costs only time: an entry that is not written is a fold
/// that is taken again, never an answer that is missed.
#[derive(Clone, Default)]
pub(crate) struct FoldMemo {
    entries: BTreeMap<Vec<Hash>, Arc<GovView>>,
    /// The cut each ballot is judged at, by the ballot that named it.
    ///
    /// [`GovDag::greatest_common_prefix`] walks the whole causal past of every
    /// operation in the ballot, so asking it once per decision costs `O(|G|)`
    /// per decision and a governance log has one decision per operation. That
    /// was the other half of the quadratic — `carried` was 44 % of a fold at two
    /// hundred operations — and it is a pure function of the ballot in an
    /// append-only log, exactly like the fold beside it.
    ///
    /// A decision that gathers a second vote has a different ballot and so a
    /// different key: the entry it had is still true of the ballot it was
    /// written for, and the new one is computed once.
    prefixes: BTreeMap<Vec<Hash>, Vec<Hash>>,
}

impl FoldMemo {
    /// The fold at a canonicalised head list, if it has been taken before.
    fn get(&self, key: &[Hash]) -> Option<Arc<GovView>> {
        self.entries.get(key).map(Arc::clone)
    }

    /// Remember one fold, unless this memo is already at its bound.
    ///
    /// Refusing to write rather than evicting something else, because eviction
    /// would be worse than useless here: every entry is read on every apply —
    /// the fold asks about each operation's predecessors in turn — so nothing in
    /// the memo is ever cold, and any eviction policy would simply choose which
    /// fold to pay for twice. Declining to grow leaves the entries that are
    /// there working and puts the excess back on the cost the fold had before
    /// this memo existed, which is a degradation and not a cliff.
    fn insert(&mut self, key: Vec<Hash>, view: &Arc<GovView>) {
        if self.entries.len() < MAX_FOLD_MEMO {
            self.entries.insert(key, Arc::clone(view));
        }
    }

    /// How many folds this memo is holding.
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    /// The cut a ballot is judged at, taking it from the log the first time.
    ///
    /// Bounded by the same count as the folds, and for the same reason: a
    /// governance log needs one entry per decision, so the two grow together.
    fn prefix_of(&mut self, dag: &GovDag, ballot: &[Hash]) -> Result<Vec<Hash>, GovernanceError> {
        if let Some(known) = self.prefixes.get(ballot) {
            return Ok(known.clone());
        }
        let prefix = dag.greatest_common_prefix(ballot)?;
        if self.prefixes.len() < MAX_FOLD_MEMO {
            self.prefixes.insert(ballot.to_vec(), prefix.clone());
        }
        Ok(prefix)
    }
}

impl Debug for FoldMemo {
    /// The size, never the contents.
    ///
    /// A memo holds one folded membership per cut in the governance history, and
    /// [`crate::plane::GovPlane`] derives `Debug`. Printing the entries would
    /// bury every replica dump in the fold's own working notes.
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.debug_struct("FoldMemo")
            .field("folds", &self.entries.len())
            .finish()
    }
}

/// What a decision says. The grouping key that turns votes into decisions.
///
/// Two operations with identical content are two votes for one decision; two
/// operations that differ anywhere — a different role, a different credential,
/// a different quorum — are votes for two different decisions that will then
/// race each other. That is deliberate: an administrator who writes a *slightly*
/// different approval has not seconded the first one, and treating it as if it
/// had would manufacture quorums nobody assembled.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "crypto", derive(Copy))]
enum ClaimKind {
    /// Admit the subject in this role with this credential.
    Grant {
        /// The role the subject is admitted to.
        role: Role,
        /// The subject's credential class.
        credential: Credential,
    },
    /// Withdraw the subject's authority.
    Revoke,
    /// Put this policy in force.
    ///
    /// Never constructed under the lite build — the policy-change operation
    /// does not exist there — but deliberately compiled: the n-ary joint fold
    /// and its policy arbitration are string-and-hash arithmetic the strip map
    /// keeps, so the lite build carries the mechanism and merely has no
    /// operation that reaches it.
    #[cfg_attr(
        not(feature = "crypto"),
        expect(
            dead_code,
            reason = "kept so the joint-fold machinery is shared, not forked"
        )
    )]
    Adopt(Policy),
}

impl ClaimKind {
    /// Whether carrying this decision takes an administrator's authority away.
    ///
    /// A revocation obviously does; so does a grant that admits an incumbent
    /// administrator in a lesser role, which is the same stranding spelled as a
    /// demotion. The last-admin rule has to cover both or it covers a phrasing
    /// rather than an act.
    const fn removes_authority(&self) -> bool {
        match self {
            Self::Revoke => true,
            Self::Grant { role, .. } => !matches!(role, Role::Admin),
            Self::Adopt(_) => false,
        }
    }

    /// The quorum this kind of decision needs under a given policy.
    const fn quorum(&self, policy: &Policy) -> u16 {
        match self {
            Self::Grant { .. } => policy.admission_quorum(),
            Self::Revoke => policy.revocation_quorum(),
            Self::Adopt(_) => policy.policy_change_quorum(),
        }
    }
}

/// The votes gathered for one decision.
#[derive(Debug, Default)]
struct Votes {
    /// The operations that voted, by hash.
    ops: BTreeSet<Hash>,
    /// The distinct administrators behind them, which is what a quorum counts.
    ///
    /// Distinct *claimed* authors, under the lite build: with no signature to
    /// check, one peer can mint as many authors as any quorum requires, so a
    /// lite quorum is a coordination convention among honest replicas rather
    /// than a defence. The design's arbitration section states this limit.
    authors: BTreeSet<Principal>,
}

/// A decision that reached its quorum.
#[derive(Debug)]
struct Carried {
    /// Who or what the decision is about.
    subject: Subject,
    /// What it says.
    kind: ClaimKind,
    /// The operations that voted for it.
    ///
    /// Owned rather than borrowed from the gathered claims. The set holds one
    /// hash in the ordinary case and the alternative is a second lifetime
    /// parameter threaded through the arbiter, which buys back thirty-two bytes
    /// per decision in a fold that is already quadratic by design.
    votes: BTreeSet<Hash>,
    /// The decision's identity for tie-breaking: the lowest hash among its
    /// votes.
    ///
    /// A decision has no hash of its own — it is a set of operations — so the
    /// lowest-hash rule needs a representative, and the minimum is the only
    /// choice that does not depend on which votes arrived. `gu4` asserts the
    /// winner is the lower one.
    decision: Hash,
}

/// Everything the per-subject resolution needs, gathered once so the resolution
/// itself can be run several times against different refusal sets.
///
/// The last-admin rule needs exactly that: it asks what the membership would be
/// if certain decisions had not carried, which is the same computation over a
/// smaller set. Borrowing rather than owning is what makes asking cheap.
struct Arbiter<'a> {
    /// The log the nested folds are taken against.
    dag: &'a GovDag,
    /// Every decision that reached its quorum at this cut.
    carried: &'a [Carried],
    /// Strict ancestors within the cut, for supersession.
    ancestry: &'a Ancestry,
    /// The principal the root made an administrator.
    founder: Principal,
    /// The policy the root put in force, before any change to it.
    genesis_policy: Policy,
}

/// What one pass of the resolution produced.
struct Outcome {
    /// Who holds what.
    members: BTreeMap<Principal, Membership>,
    /// The policy in force.
    policy: Policy,
    /// Where concurrency had to be resolved.
    arbitrations: BTreeMap<Subject, Arbitration>,
    /// The principals whose winning decision at this cut is a withdrawal.
    withdrawn: BTreeSet<Principal>,
    /// The identity of that winning decision for each of them. DT.40, rule
    /// R1m-f-p.
    withdrawals: BTreeMap<Principal, Hash>,
}

/// Whether an author holding `role` at an operation's own predecessors may
/// issue it: an Admin for `Approve`, `Revoke`, `Succeed` and `PolicyChange`,
/// an Admin or a Member for `Invite`. The genesis is not a vote and needs no
/// authority, so it answers `false`.
///
/// The one statement of the rule: the fold counts an operation's vote only
/// when this holds, and the governance door reports an operation's authority
/// by it (note 28 section 4.3).
pub(crate) const fn may_issue(op: &GovOp, role: Option<Role>) -> bool {
    match op {
        GovOp::Genesis { .. } => false,
        GovOp::Invite { .. } => matches!(role, Some(Role::Admin | Role::Member)),
        GovOp::Approve { .. } | GovOp::Revoke { .. } | GovOp::Succeed { .. } => {
            matches!(role, Some(Role::Admin))
        }
        #[cfg(feature = "crypto")]
        GovOp::PolicyChange { .. } => matches!(role, Some(Role::Admin)),
    }
}

impl GovDag {
    /// The governance state at a given cut.
    ///
    /// The head list names the cut; everything reachable from it is read and
    /// nothing else is. Passing this replica's own heads gives the state it
    /// currently believes; passing the head list off an incoming operation's
    /// gref gives the state its writer declared it was acting under, which is
    /// what the plane boundary judges that operation against.
    ///
    /// An unknown head is refused rather than skipped: folding at a cut one is
    /// missing part of would answer a question about a governance state no
    /// replica holds.
    pub fn fold(&self, heads: &[Hash]) -> Result<GovView, GovernanceError> {
        let mut memo = FoldMemo::default();
        self.fold_with(heads, &mut memo)
    }

    /// The governance state at this replica's own heads.
    pub fn view(&self) -> Result<GovView, GovernanceError> {
        let heads = self.heads();
        self.fold(heads.heads())
    }

    /// The same fold, against a memo the caller keeps between calls.
    ///
    /// The one entry point that can be cheap on a long-lived replica. A caller
    /// that folds this log repeatedly — which is every replica, once per
    /// governance apply — hands the same [`FoldMemo`] back each time and pays
    /// for each distinct cut once in the plane's lifetime rather than once per
    /// apply. See [`FoldMemo`] for why that is sound and what it costs.
    pub(crate) fn fold_with(
        &self,
        heads: &[Hash],
        memo: &mut FoldMemo,
    ) -> Result<GovView, GovernanceError> {
        self.fold_at(heads, memo).map(|view| GovView::clone(&view))
    }

    /// This replica's own heads, folded against a memo the caller keeps.
    pub(crate) fn view_with(&self, memo: &mut FoldMemo) -> Result<GovView, GovernanceError> {
        let heads = self.heads();
        self.fold_with(heads.heads(), memo)
    }

    /// The memoized fold. Every nested question the fold asks comes back
    /// through here.
    ///
    /// Termination is structural rather than guarded: every nested call is at a
    /// strictly smaller cut — an operation's predecessors, or a conflict set's
    /// common prefix — and [`GovDag::insert`] refuses an operation whose
    /// predecessors are absent, so the DAG is acyclic by construction and the
    /// recursion bottoms out at the genesis.
    fn fold_at(
        &self,
        heads: &[Hash],
        memo: &mut FoldMemo,
    ) -> Result<Arc<GovView>, GovernanceError> {
        let mut key = heads.to_vec();
        key.sort_unstable();
        key.dedup();
        if let Some(known) = memo.get(&key) {
            return Ok(known);
        }
        let cut = self.cut(&key)?;
        let view = Arc::new(self.fold_cut(&cut, memo)?);
        memo.insert(key, &view);
        Ok(view)
    }

    /// The fold proper, over a cut that has already been resolved from heads.
    fn fold_cut(
        &self,
        cut: &BTreeSet<Hash>,
        memo: &mut FoldMemo,
    ) -> Result<GovView, GovernanceError> {
        let Some((founder, genesis_policy)) = self.root_of(cut) else {
            // No genesis in the cut means the cut is empty, which is what an
            // operation declaring no governance context asks to be judged at.
            return Ok(GovView::empty());
        };
        let ancestry = self.ancestry(cut);
        // The single crypto-adjacent hook in the fold. Under the lite build the
        // void rule is not run at all: on unsigned evidence any peer could
        // forge a "fork" and void an honest member's quorum contributions, so
        // detection would be a weapon rather than a guarantee — the strip map
        // removes it as unsound, not as optional. A fork, malicious or
        // accidental, then folds as ordinary concurrency, which is the
        // design's stated second limit.
        #[cfg(feature = "crypto")]
        let (equivocators, voids) = detect(self, cut, &ancestry);
        #[cfg(not(feature = "crypto"))]
        let (equivocators, voids) = (BTreeSet::<Principal>::new(), BTreeSet::<Hash>::new());

        let (claims, invitations) = self.gather(cut, &voids, memo)?;
        let carried = self.carried(&claims, memo)?;

        let arbiter = Arbiter {
            dag: self,
            carried: &carried,
            ancestry: &ancestry,
            founder,
            genesis_policy,
        };
        let (refused, outcome) = arbiter.resolve_ungoverned(memo)?;

        let refused_hashes = refused
            .iter()
            .filter_map(|index| carried.get(*index))
            .flat_map(|claim| claim.votes.iter().copied())
            .collect();
        let invitations = invitations
            .into_iter()
            .filter(|(invitee, _)| !outcome.members.contains_key(invitee))
            .map(|(invitee, (_, invitation))| (invitee, invitation))
            .collect();

        Ok(GovView::new(
            outcome.members,
            invitations,
            outcome.policy,
            equivocators,
            voids,
            refused_hashes,
            outcome.arbitrations,
            outcome.withdrawn,
            outcome.withdrawals,
        ))
    }

    /// The founder and the policy the cluster started under, if the cut reaches
    /// the root at all.
    ///
    /// Looked up by session id rather than searched for, because the session id
    /// *is* the genesis hash — that is the whole content of the identity rule —
    /// so there is no scan to do and no second definition of "the root" to keep
    /// in step with the first.
    ///
    /// The founder is an administrator by construction, because there is nobody
    /// to approve them, and a `Credential::Human` because a cluster founded by
    /// an agent with no accountable human would have nobody to answer for it —
    /// which is the distinction this system has a governance plane for.
    fn root_of(&self, cut: &BTreeSet<Hash>) -> Option<(Principal, Policy)> {
        let root = self.session_id().as_hash();
        if !cut.contains(root) {
            return None;
        }
        match self.get(root).map(SignedGovOp::op) {
            Some(GovOp::Genesis {
                founder, policy, ..
            }) => Some((founder.to_owned(), *policy)),
            _ => None,
        }
    }

    /// Read every effective operation in the cut once, turning it into votes.
    ///
    /// The authority test is the load-bearing line: an operation's author is
    /// judged at the operation's *own* causal position, which is a nested fold
    /// at that operation's predecessors. Checking against the outer cut instead
    /// would let a revocation reach back and invalidate work its author did
    /// while still authorised, which is the retroactive destruction D2 refuses.
    #[expect(
        clippy::type_complexity,
        reason = "the pair is consumed immediately by the one caller; naming it \
                  would put a type in the crate's vocabulary that exists only to \
                  shorten one signature"
    )]
    fn gather(
        &self,
        cut: &BTreeSet<Hash>,
        voids: &BTreeSet<Hash>,
        memo: &mut FoldMemo,
    ) -> Result<
        (
            BTreeMap<(Subject, ClaimKind), Votes>,
            BTreeMap<Principal, (Hash, Invitation)>,
        ),
        GovernanceError,
    > {
        let mut claims: BTreeMap<(Subject, ClaimKind), Votes> = BTreeMap::new();
        let mut invitations: BTreeMap<Principal, (Hash, Invitation)> = BTreeMap::new();

        for hash in cut.iter().filter(|hash| !voids.contains(*hash)) {
            let Some(op) = self.get(hash) else {
                // Unreachable: the cut is built from this DAG's own storage.
                continue;
            };
            let author = op.author().to_owned();
            let at_issue = self.fold_at(op.predecessors(), memo)?;
            let authorized = may_issue(op.op(), at_issue.role_of(&author));

            let mut vote = |subject, kind| {
                let entry: &mut Votes = claims.entry((subject, kind)).or_default();
                entry.ops.insert(*hash);
                entry.authors.insert(author.to_owned());
            };

            match op.op() {
                // The root confers the founder's authority and is not a vote.
                GovOp::Genesis { .. } => {}
                GovOp::Invite {
                    invitee,
                    role,
                    credential,
                } => {
                    if authorized {
                        // An invitation confers nothing, so several may stand
                        // for one invitee. The lowest hash is taken so that the
                        // record is a function of the cut and not of arrival.
                        let candidate = (
                            *hash,
                            Invitation::new(*role, credential.to_owned(), author.to_owned()),
                        );
                        match invitations.entry(invitee.to_owned()) {
                            std::collections::btree_map::Entry::Occupied(mut held) => {
                                if candidate.0 < held.get().0 {
                                    held.insert(candidate);
                                }
                            }
                            std::collections::btree_map::Entry::Vacant(slot) => {
                                slot.insert(candidate);
                            }
                        }
                    }
                }
                GovOp::Approve {
                    principal,
                    role,
                    credential,
                } => {
                    if authorized {
                        vote(
                            Subject::Principal(principal.to_owned()),
                            ClaimKind::Grant {
                                role: *role,
                                credential: credential.to_owned(),
                            },
                        );
                    }
                }
                GovOp::Revoke { principal } => {
                    if authorized {
                        vote(Subject::Principal(principal.to_owned()), ClaimKind::Revoke);
                    }
                }
                GovOp::Succeed {
                    successor,
                    credential,
                    retiring,
                } => {
                    if authorized {
                        // One operation, two subjects. Each half is counted
                        // under its own quorum, so a composite whose retirement
                        // half cannot gather the votes still promotes, and the
                        // last-admin rule then has an administrator to find.
                        vote(
                            Subject::Principal(successor.to_owned()),
                            ClaimKind::Grant {
                                role: Role::Admin,
                                credential: credential.to_owned(),
                            },
                        );
                        vote(Subject::Principal(retiring.to_owned()), ClaimKind::Revoke);
                    }
                }
                #[cfg(feature = "crypto")]
                GovOp::PolicyChange { policy } => {
                    if authorized {
                        vote(Subject::Policy, ClaimKind::Adopt(*policy));
                    }
                }
            }
        }
        Ok((claims, invitations))
    }

    /// Keep the decisions whose vote count reaches the quorum in force at their
    /// own greatest common causal prefix.
    ///
    /// At the prefix and not at the outer cut, because a quorum raised
    /// concurrently with a decision has not been agreed by the people casting
    /// it. This is the meta-rule that stops a cluster lowering its own bar in
    /// one step, read in the other direction.
    fn carried(
        &self,
        claims: &BTreeMap<(Subject, ClaimKind), Votes>,
        memo: &mut FoldMemo,
    ) -> Result<Vec<Carried>, GovernanceError> {
        let mut carried = Vec::new();
        for ((subject, kind), votes) in claims {
            // `first` on an ordered set is the minimum, which is the decision's
            // identity for the lowest-hash tie-break. A claim with no votes
            // cannot exist — a claim is created *by* a vote — so the `else` is
            // defensive rather than reachable.
            let Some(decision) = votes.ops.first().copied() else {
                continue;
            };
            let ballot: Vec<Hash> = votes.ops.iter().copied().collect();
            let prefix = memo.prefix_of(self, &ballot)?;
            let context = self.fold_at(&prefix, memo)?;
            if votes.authors.len() >= usize::from(kind.quorum(context.policy())) {
                carried.push(Carried {
                    subject: subject.to_owned(),
                    kind: kind.to_owned(),
                    votes: votes.ops.clone(),
                    decision,
                });
            }
        }
        Ok(carried)
    }
}

impl Arbiter<'_> {
    /// Turn the carried decisions into a membership map and a policy, skipping
    /// the decisions named in `refused`.
    fn resolve(
        &self,
        refused: &BTreeSet<usize>,
        memo: &mut FoldMemo,
    ) -> Result<Outcome, GovernanceError> {
        let mut by_subject: BTreeMap<Subject, Vec<usize>> = BTreeMap::new();
        for (index, claim) in self.carried.iter().enumerate() {
            if !refused.contains(&index) {
                by_subject
                    .entry(claim.subject.to_owned())
                    .or_default()
                    .push(index);
            }
        }

        let mut members = BTreeMap::new();
        // The founder holds the root's authority until a decision says
        // otherwise, which is what makes a one-person cluster governable by the
        // one person in it.
        members.insert(
            self.founder.to_owned(),
            Membership::new(Role::Admin, Credential::Human),
        );
        let mut policy = self.genesis_policy;
        let mut arbitrations = BTreeMap::new();
        let mut withdrawn = BTreeSet::new();
        let mut withdrawals = BTreeMap::new();

        for (subject, pool) in &by_subject {
            let front = self.front(pool);
            let (winner, record) = self.arbitrate(subject, &front, memo)?;
            if let Some(record) = record {
                arbitrations.insert(subject.to_owned(), record);
            }
            let Some(winner) = winner.and_then(|index| self.carried.get(index)) else {
                continue;
            };
            match (subject, &winner.kind) {
                (Subject::Principal(principal), ClaimKind::Grant { role, credential }) => {
                    members.insert(
                        principal.to_owned(),
                        Membership::new(*role, credential.to_owned()),
                    );
                }
                (Subject::Principal(principal), ClaimKind::Revoke) => {
                    members.remove(principal);
                    // DT.40: recorded whether or not the principal was a
                    // member, so that a withdrawn invitation is visible.
                    withdrawn.insert(principal.to_owned());
                    // DT.40, rule R1m-f-p: and which decision withdrew it, by
                    // the identity the tie-break gives a decision, so that a
                    // fence record can name the effective withdrawal.
                    withdrawals.insert(principal.to_owned(), winner.decision);
                }
                (Subject::Policy, ClaimKind::Adopt(adopted)) => policy = *adopted,
                // A policy decision about a principal, or a membership decision
                // about the policy, cannot be built: `gather` pairs the two.
                _ => {}
            }
        }

        Ok(Outcome {
            members,
            policy,
            arbitrations,
            withdrawn,
            withdrawals,
        })
    }

    /// The decisions in a pool that nothing else in the pool supersedes.
    ///
    /// A decision is superseded when every one of its votes lies in the strict
    /// causal past of every vote of another decision — that is, when the cluster
    /// demonstrably moved on. Anything left is concurrent with everything else
    /// left, which is exactly the conflict set D2 arbitrates jointly.
    fn front(&self, pool: &[usize]) -> Vec<usize> {
        pool.iter()
            .copied()
            .filter(|index| {
                !pool
                    .iter()
                    .any(|other| other != index && self.supersedes(*index, *other))
            })
            .collect()
    }

    /// Whether every vote of `earlier` precedes every vote of `later`.
    fn supersedes(&self, earlier: usize, later: usize) -> bool {
        let (Some(earlier), Some(later)) = (self.carried.get(earlier), self.carried.get(later))
        else {
            return false;
        };
        earlier.votes.iter().all(|before| {
            later
                .votes
                .iter()
                .all(|after| self.ancestry.is_ancestor(before, after))
        })
    }

    /// Pick the winner of a front, arbitrating jointly if there is more than
    /// one member.
    ///
    /// One member is a state change and leaves no record. More than one is a
    /// conflict set, and it is resolved in a single step at a single cut: the
    /// greatest common causal prefix of every vote of every member. There is no
    /// pairwise stage, which is the point — a cascade of pairwise verdicts on a
    /// three-way race gives an answer that depends on which pair was taken
    /// first.
    fn arbitrate(
        &self,
        subject: &Subject,
        front: &[usize],
        memo: &mut FoldMemo,
    ) -> Result<(Option<usize>, Option<Arbitration>), GovernanceError> {
        match front {
            [] => Ok((None, None)),
            [only] => Ok((Some(*only), None)),
            _ => {
                let ballot: Vec<Hash> = front
                    .iter()
                    .filter_map(|index| self.carried.get(*index))
                    .flat_map(|claim| claim.votes.iter().copied())
                    .collect();
                let cut = memo.prefix_of(self.dag, &ballot)?;
                let tie_break = self.dag.fold_at(&cut, memo)?.policy().tie_break();
                let winner = match subject {
                    Subject::Principal(_) => self.principal_winner(front, tie_break),
                    Subject::Policy => self.policy_winner(front),
                };
                let Some(winner) = winner else {
                    return Ok((None, None));
                };
                let mut conflict: Vec<Hash> = front
                    .iter()
                    .filter_map(|index| self.carried.get(*index))
                    .map(|claim| claim.decision)
                    .collect();
                conflict.sort_unstable();
                let decision = self.carried.get(winner).map(|claim| claim.decision);
                Ok((
                    Some(winner),
                    decision.map(|decision| Arbitration::new(conflict, cut, tie_break, decision)),
                ))
            }
        }
    }

    /// Which concurrent decision about a principal prevails.
    ///
    /// The tie-break decides between grants and revocations; the lowest
    /// decision hash decides whatever the tie-break leaves uncompared, which is
    /// every case where the front holds only grants or only revocations. Both
    /// halves are needed: the first is a governance value a cluster chooses, the
    /// second is the determinism that makes any choice convergent.
    fn principal_winner(&self, front: &[usize], tie_break: TieBreak) -> Option<usize> {
        let (revokes, grants): (Vec<usize>, Vec<usize>) = front
            .iter()
            .copied()
            .partition(|index| self.kind_of(*index) == Some(ClaimKind::Revoke));
        let preferred = match tie_break {
            TieBreak::DenyPrecedence if !revokes.is_empty() => revokes,
            TieBreak::DenyPrecedence => grants,
            TieBreak::GrantPrecedence if !grants.is_empty() => grants,
            TieBreak::GrantPrecedence => revokes,
        };
        self.lowest(&preferred)
    }

    /// Which concurrent policy prevails.
    ///
    /// The stricter policy, and where "stricter" does not compare — a change
    /// that raises one quorum while lowering another — the lowest decision
    /// hash. The winner is always a policy some administrator actually signed:
    /// merging the fields into a maximum would put the cluster under a policy
    /// nobody wrote.
    fn policy_winner(&self, front: &[usize]) -> Option<usize> {
        let maximal: Vec<usize> = front
            .iter()
            .copied()
            .filter(|index| {
                let Some(ClaimKind::Adopt(mine)) = self.kind_of(*index) else {
                    return false;
                };
                !front.iter().any(|other| {
                    let Some(ClaimKind::Adopt(theirs)) = self.kind_of(*other) else {
                        return false;
                    };
                    theirs.is_at_least_as_restrictive_as(&mine)
                        && !mine.is_at_least_as_restrictive_as(&theirs)
                })
            })
            .collect();
        self.lowest(&maximal)
    }

    /// The decision with the lowest hash among a set of candidates.
    fn lowest(&self, candidates: &[usize]) -> Option<usize> {
        candidates
            .iter()
            .copied()
            .min_by_key(|index| self.carried.get(*index).map(|claim| claim.decision))
    }

    /// One carried decision's kind.
    fn kind_of(&self, index: usize) -> Option<ClaimKind> {
        self.carried.get(index).map(|claim| claim.kind.to_owned())
    }

    /// Apply the last-admin invariant, refusing whatever would leave the
    /// cluster ungoverned, and return both the refusals and the outcome.
    ///
    /// # The rule as D2 states it, and as it is applied here
    ///
    /// "A G operation whose post-state would empty the admin role is invalid."
    /// The post-state is the fold's own, at the cut being folded: if an
    /// administrator remains, nothing is refused and this costs one resolution.
    /// If none does, the decisions that took the last administrator's authority
    /// away are refused and the fold is taken again.
    ///
    /// # Which decisions, and why that choice is forced
    ///
    /// Two filters, and each is load-bearing.
    ///
    /// A decision is a *candidate* only if refusing every authority-removing
    /// decision about its own subject brings that subject back as an
    /// administrator. That is what keeps the rule aimed at the act rather than
    /// at a phrasing: it catches a demotion of the last administrator as
    /// readily as a retirement, and it does not touch an ordinary admission of
    /// somebody who was never one.
    ///
    /// Among the candidates, only the causally *latest* are refused — those no
    /// other candidate lies in the past of. This is the half that would be easy
    /// to get wrong. Refusing every candidate at once would also undo the
    /// perfectly good handover that happened earlier in the same history, which
    /// is collateral damage rather than an invariant. Refusing the latest is
    /// the design's own rule read literally: the operation whose post-state
    /// empties the role is the one that empties it, not its ancestors.
    ///
    /// A set of *mutually concurrent* removals is refused whole, because they
    /// are all latest and no ordering among them exists to prefer one by. Two
    /// administrators revoking each other across a partition therefore both
    /// survive the merge. That is a real answer rather than a fallback: any
    /// other outcome would decide a governance question by a tiebreak nobody
    /// voted on, and erring towards a governable cluster is the direction a
    /// re-revocation can repair.
    ///
    /// The composite promote-and-retire never enters this path at all, because
    /// its post-state has the successor in it — which is the design's own reason
    /// for the composite existing.
    fn resolve_ungoverned(
        &self,
        memo: &mut FoldMemo,
    ) -> Result<(BTreeSet<usize>, Outcome), GovernanceError> {
        let mut refused = BTreeSet::new();
        let mut outcome = self.resolve(&refused, memo)?;
        // Each pass refuses at least one decision or stops, and there are
        // finitely many decisions, so this terminates.
        while !outcome
            .members
            .values()
            .any(|held| held.role() == Role::Admin)
        {
            let candidates = self.rescuable(&refused, memo)?;
            let latest: BTreeSet<usize> = candidates
                .iter()
                .copied()
                .filter(|one| {
                    !candidates
                        .iter()
                        .any(|other| other != one && self.supersedes(*one, *other))
                })
                .collect();
            if latest.is_empty() {
                // Nothing in this cut took an administrator's authority away,
                // so the cut simply never had one to lose.
                break;
            }
            refused.extend(latest);
            outcome = self.resolve(&refused, memo)?;
        }
        Ok((refused, outcome))
    }

    /// The authority-removing decisions whose refusal would bring their own
    /// subject back as an administrator.
    fn rescuable(
        &self,
        refused: &BTreeSet<usize>,
        memo: &mut FoldMemo,
    ) -> Result<Vec<usize>, GovernanceError> {
        let subjects: BTreeSet<Principal> = self
            .carried
            .iter()
            .filter_map(|claim| match &claim.subject {
                Subject::Principal(principal) => Some(principal.to_owned()),
                Subject::Policy => None,
            })
            .collect();

        let mut candidates = Vec::new();
        for principal in subjects {
            let mine: Vec<usize> = self
                .carried
                .iter()
                .enumerate()
                .filter(|(index, claim)| {
                    !refused.contains(index)
                        && matches!(&claim.subject, Subject::Principal(subject) if *subject == principal)
                        && claim.kind.removes_authority()
                })
                .map(|(index, _)| index)
                .collect();
            if mine.is_empty() {
                continue;
            }
            let mut trial = refused.clone();
            trial.extend(mine.iter().copied());
            if self
                .resolve(&trial, memo)?
                .members
                .get(&principal)
                .map(Membership::role)
                == Some(Role::Admin)
            {
                candidates.extend(mine);
            }
        }
        Ok(candidates)
    }
}

#[cfg(test)]
mod tests {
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
}
