//! One replica, one governance plane, N model logs.
//!
//! This is the module the whole design exists to make possible, and it is small
//! on purpose. D2's claim is not that governance is cheap; it is that a
//! replica's governance cost is a function of the governance history and *not*
//! of how many model logs that replica hosts. The claim is only true if there is
//! exactly one place where a governance operation is applied and exactly one
//! copy of the state it produces, and everything below is in service of making
//! that structurally so rather than conventionally so.
//!
//! # What one apply costs, itemised
//!
//! Applying a governance operation through [`PlaneHost::apply`] costs one DAG
//! insert, one membership fold, and then one drain per subscribed model log.
//! Only the last of those is a function of N, and it is model-plane work each
//! log would do anyway on its next frame: the drain re-asks the gate about the
//! operations *that log* is holding, which is zero on a quiet log and is not
//! governance work at all. The governance half — the insert, the fold, the
//! bytes ingested, the signature already verified when the operation was built
//! — happens once whatever N is. That is the whole of the amortization claim
//! and `gm16` counts exactly those two numbers.
//!
//! A per-log design pays the governance half N times. That is D1's shape, and
//! the falsifier D2 registers against itself is its own numbers taking it on.
//!
//! # Why the sessions are owned here
//!
//! Because applying and draining have to be one call. The gate answers
//! differently from the instant of the apply — every oracle is a clone of one
//! `Arc`, so that half needs no notification at all — but operations already
//! held are examined by nothing until somebody re-asks, and a caller that
//! applied and forgot to drain would have a plane that fenced correctly and a
//! log that never released the work an admission had just authorised. Owning
//! the sessions makes the second half unforgettable.
//!
//! A deployment that cannot own them — the threaded node, where each model log
//! has its own event loop and its own socket — has the other half of the same
//! obligation, and it is stated where it lives: a loop that watches
//! [`crate::GovPlane::applied`] for a change and drains its own replica when it
//! moves. What must not appear on either path is a channel, a request-response
//! hop or a service endpoint *between the plane and a gate*, because that is
//! what turns one apply into N round trips, and it would do it invisibly since
//! the answers would still be correct.

use std::ops::{Index, IndexMut};

use moirai_protocol::{
    broadcast::tcsb::IsTcsb,
    governance::{admission::AdmissionOracle, hash::Hash},
    replica::Replica,
    state::log::IsLog,
};

use crate::{
    error::GovernanceError, merge::Merged, op::SignedGovOp, plane::SharedPlane,
    session::GenesisCertificate,
};

/// A model log that reads a governance plane through its admission gate.
///
/// One method, and it is an obligation rather than a convenience: applying a
/// governance operation is one of the two things that can lift a hold, and the
/// other one — a later model frame — may never come on a quiet log. Without
/// this call an operation the gate diverted into the hold is buffered in
/// appearance and lost in fact.
pub trait GovSubscriber {
    /// Governance changed. Re-ask the gate about everything it was holding, and
    /// about every principal it was masking.
    fn on_governance_applied(&mut self);
}

impl<L, T> GovSubscriber for Replica<L, T>
where
    L: IsLog,
    T: IsTcsb<L::Op>,
{
    /// Both halves of what a governance apply changes, which is exactly what
    /// `Replica::drain_ready` is.
    ///
    /// Implemented here rather than left to each caller so that "a governance
    /// apply obliges a drain" is written down once. A caller that wrote its own
    /// version would sooner or later write the half it remembered.
    fn on_governance_applied(&mut self) {
        self.drain_ready();
    }
}

/// The model logs one replica hosts against one governance plane.
///
/// Generic in the session type rather than holding trait objects, because a
/// caller has to be able to *use* its sessions — write into them, read their
/// state — and a `Box<dyn GovSubscriber>` can only be drained. The plane itself
/// is type-free and always was: [`crate::plane::PlaneOracle`] carries no model
/// type parameter, which is what lets one plane govern logs of different types
/// in the same process. A host is a convenience over one such family; several
/// hosts on one [`SharedPlane`] is the shape when the types differ.
#[derive(Debug)]
pub struct PlaneHost<S> {
    plane: SharedPlane,
    sessions: Vec<S>,
}

impl<S> PlaneHost<S>
where
    S: GovSubscriber,
{
    /// Open a plane on a cluster's genesis certificate and host nothing yet.
    pub fn open(genesis: GenesisCertificate) -> Self {
        Self::on(SharedPlane::from_genesis(genesis))
    }

    /// Host model logs against a plane that already exists.
    ///
    /// Cloning a [`SharedPlane`] shares it, so two hosts opened this way are two
    /// families of model logs over one governance state and one set of counters
    /// — which is the right unit, because G-A10 counts per replica.
    pub fn on(plane: SharedPlane) -> Self {
        Self {
            plane,
            sessions: Vec::new(),
        }
    }

    /// A governed host: pin the roster at the cut `roster_heads` names, from
    /// configuration, then host nothing yet (DT.40, the readiness contract).
    ///
    /// The construction of a node from its configuration and persisted
    /// state, and again at every restart: `plane` is the plane restored from
    /// the genesis and every governance operation the node had applied, and
    /// the roster is folded at the configured cut, never at the plane's
    /// current heads, so a restart after an approval pins the same roster.
    /// Refused, pinning nothing, when the cut is empty, names an operation the
    /// plane does not hold, or differs from a cut the plane already pinned.
    pub fn governed(plane: SharedPlane, roster_heads: &[Hash]) -> Result<Self, GovernanceError> {
        plane.write().pin_roster(roster_heads)?;
        Ok(Self::on(plane))
    }

    /// The plane every session here reads.
    pub const fn plane(&self) -> &SharedPlane {
        &self.plane
    }

    /// Add a model log, and return the index it will be reached by.
    ///
    /// The gate is handed *in* rather than fetched by the caller afterwards,
    /// because a session subscribed to the host but not wired to the plane is
    /// the exact bug this type exists to prevent: it would drain on every apply,
    /// look subscribed from the outside, and admit everything.
    pub fn subscribe<F>(&mut self, build: F) -> usize
    where
        F: FnOnce(Box<dyn AdmissionOracle>) -> S,
    {
        let index = self.sessions.len();
        self.sessions.push(build(self.plane.oracle()));
        index
    }

    /// How many model logs this replica hosts.
    pub fn len(&self) -> usize {
        self.sessions.len()
    }

    /// Whether this replica hosts no model log at all.
    ///
    /// True of an audit replica, which subscribes to the governance stream and
    /// occupies no position in any model log. Not a degenerate case: it is the
    /// configuration G-A9 is about, and `gm11` builds exactly this.
    pub fn is_empty(&self) -> bool {
        self.sessions.is_empty()
    }

    /// Every model log here, in subscription order.
    pub fn sessions(&self) -> impl Iterator<Item = &S> {
        self.sessions.iter()
    }

    /// Every model log here, mutably, in subscription order.
    pub fn sessions_mut(&mut self) -> impl Iterator<Item = &mut S> {
        self.sessions.iter_mut()
    }

    /// Apply one governance operation for every model log on this replica.
    ///
    /// One insert, one fold, then one drain per log. Read
    /// [`GovSubscriber::on_governance_applied`] for why the drain is not
    /// optional and the module header for why only the drain scales with N.
    ///
    /// A redelivery of an operation already held still drains: the plane treats
    /// it as a no-op and reports so through its counters, but a log may be
    /// holding work for a reason an *earlier* apply already lifted, and
    /// refusing to look would be an optimisation that loses operations.
    pub fn apply(&mut self, op: SignedGovOp) -> Result<Hash, GovernanceError> {
        let hash = self.plane.write().apply(op)?;
        for session in &mut self.sessions {
            session.on_governance_applied();
        }
        Ok(hash)
    }

    /// Take a peer's governance operations for every model log on this replica.
    ///
    /// The heal's shape of the same obligation: one batch, one refold, then one
    /// drain per log. Draining after the whole batch rather than after each
    /// operation is not only cheaper — it is the only order that does not offer
    /// a model log a governance state made of half of one partition's evidence.
    /// See [`crate::GovPlane::merge`].
    ///
    /// The sessions are drained even when the merge placed nothing, for the
    /// reason [`PlaneHost::apply`] gives about redeliveries: a log may be
    /// holding work that an earlier arrival already authorised.
    pub fn merge<I>(&mut self, ops: I) -> Merged
    where
        I: IntoIterator<Item = SignedGovOp>,
    {
        let merged = self.plane.write().merge(ops);
        for session in &mut self.sessions {
            session.on_governance_applied();
        }
        merged
    }
}

impl<S> Index<usize> for PlaneHost<S> {
    type Output = S;

    /// # Panics
    ///
    /// On an index no session was ever subscribed at. That is the contract
    /// `Vec` has and the right one here: a session index is a value the host
    /// itself handed out by [`PlaneHost::subscribe`], so an out-of-range one is
    /// a bug in the caller rather than a condition to be handled.
    fn index(&self, index: usize) -> &S {
        &self.sessions[index]
    }
}

impl<S> IndexMut<usize> for PlaneHost<S> {
    /// # Panics
    ///
    /// On an index no session was ever subscribed at, exactly as the shared
    /// borrow above does.
    fn index_mut(&mut self, index: usize) -> &mut S {
        &mut self.sessions[index]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        key::{ReplicaKeypair, SEED_LENGTH},
        op::GovOp,
        policy::{Credential, Policy, Role},
    };

    /// A session that records nothing but the fact of being drained.
    ///
    /// The host's own contract is about *when* a session is told, not about
    /// what it does afterwards, so the double here is the smallest thing that
    /// can answer the question. The real subscriber — `Replica` — is exercised
    /// on replicas in `gm10`.
    #[derive(Debug, Default)]
    struct Counted(usize);

    impl GovSubscriber for Counted {
        fn on_governance_applied(&mut self) {
            self.0 += 1;
        }
    }

    fn keypair(seed: u8) -> ReplicaKeypair {
        ReplicaKeypair::from_seed(&[seed; SEED_LENGTH])
    }

    fn host(sessions: usize) -> (PlaneHost<Counted>, ReplicaKeypair) {
        let founder = keypair(1);
        let genesis = GenesisCertificate::create(&founder, "cea-crdt", Policy::default());
        let mut host = PlaneHost::open(genesis);
        for _ in 0..sessions {
            host.subscribe(|_oracle| Counted::default());
        }
        (host, founder)
    }

    fn approve(host: &PlaneHost<Counted>, admin: &ReplicaKeypair, principal: u8) -> SignedGovOp {
        SignedGovOp::sign(
            GovOp::Approve {
                principal: keypair(principal).public(),
                role: Role::Member,
                credential: Credential::Human,
            },
            host.plane().gref().heads().to_vec(),
            admin,
        )
    }

    #[test]
    fn one_apply_reaches_every_session_and_is_counted_once() {
        let (mut host, founder) = host(4);
        let op = approve(&host, &founder, 2);
        host.apply(op).expect("the admission appends");

        assert_eq!(host.plane().applied(), 1, "one apply, whatever N is");
        for index in 0..host.len() {
            assert_eq!(
                host[index].0, 1,
                "session {index} was not told that governance moved"
            );
        }
    }

    #[test]
    fn a_redelivered_operation_is_not_a_second_apply() {
        let (mut host, founder) = host(2);
        let op = approve(&host, &founder, 2);
        host.apply(op.clone()).expect("the admission appends");
        host.apply(op)
            .expect("a redelivery is a no-op, not an error");

        assert_eq!(host.plane().applied(), 1);
        // The sessions are still drained, because a redelivery says nothing
        // about what they may be holding for an earlier reason.
        assert_eq!(host[0].0, 2);
    }

    #[test]
    fn an_audit_host_subscribes_to_governance_and_hosts_no_model_log() {
        let (mut host, founder) = host(0);
        assert!(host.is_empty());
        host.apply(approve(&host, &founder, 2))
            .expect("the admission appends");
        assert_eq!(host.plane().applied(), 1, "governance is held all the same");
    }
}
