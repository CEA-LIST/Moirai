use moirai_protocol::broadcast::internalizer::{Interner, SharedInterner};
use moirai_protocol::broadcast::tcsb::{
    AdoptRefused, IssueRefused, IssueWitness, StabilitySnapshot, StateSnapshot, Tcsb,
};
use moirai_protocol::clock::version_vector::Seq;
use moirai_protocol::governance::admission::AdmissionOracle;
use moirai_protocol::governance::gref::Gref;
use moirai_protocol::governance::hash::Hash;
use moirai_protocol::governance::signature::EventAuthenticator;
use moirai_protocol::replica::{DeliveryObserver, IsReplica, IssueError, Replica};
use moirai_protocol::state::log::IsLog;

use crate::log_id::LogId;
use crate::message::{BatchMessage, EventMessage, SinceMessage};

/// A protocol replica with the identity used to dispatch its network frames.
#[derive(Debug)]
pub struct LogReplica<L: IsLog> {
    inner: Replica<L, Tcsb<L::Update>>,
    log_id: LogId,
    foreign_log_refusals: u64,
}

impl<L: IsLog> std::ops::Deref for LogReplica<L> {
    type Target = Replica<L, Tcsb<L::Update>>;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<L: IsLog> LogReplica<L> {
    pub fn bootstrap_with_log_id(id: String, members: &[&str], log_id: LogId) -> Self {
        Self::bootstrap_with_log_id_and_interner(id, members, log_id, Interner::new().into_shared())
    }

    pub fn bootstrap_with_log_id_and_interner(
        id: String,
        members: &[&str],
        log_id: LogId,
        interner: SharedInterner,
    ) -> Self {
        for member in std::iter::once(id.as_str()).chain(members.iter().copied()) {
            moirai_protocol::replica::validate_replica_id(member)
                .unwrap_or_else(|error| panic!("{error}"));
        }
        Self {
            inner: Replica::bootstrap_with_interner(id.into(), members, interner),
            log_id,
            foreign_log_refusals: 0,
        }
    }

    pub(crate) fn inner(&self) -> &Replica<L, Tcsb<L::Update>> {
        &self.inner
    }

    pub fn id(&self) -> &str {
        self.inner.id().as_ref()
    }

    pub fn log_id(&self) -> &LogId {
        &self.log_id
    }

    pub fn stability(&self) -> StabilitySnapshot {
        self.inner.tcsb().stability()
    }

    pub fn foreign_log_refusals(&self) -> u64 {
        self.foreign_log_refusals
    }

    pub fn has_history_for(&self, id: &str) -> bool {
        self.inner.tcsb().has_history_for(id)
    }

    pub fn query<Q>(&self, query: &Q) -> Q::Response
    where
        Q: moirai_protocol::data_type::query::QueryOperation,
        L: moirai_protocol::state::log::EvalNested<Q>,
    {
        self.inner.query(query)
    }

    /// Issue a command, refused first when the log is not ready for its
    /// principal's first operation (DT.40, port design H12).
    pub fn send(
        &mut self,
        command: L::Command,
    ) -> Result<EventMessage<L::Update>, IssueError<L::Rejection>> {
        let message = self.inner.send_checked(command)?;
        Ok(self.envelope(message))
    }

    /// Issue a command under a declared governance cut and causal context,
    /// refused as [`Self::send`] refuses.
    pub fn send_in_context(
        &mut self,
        command: L::Command,
        gref: Gref,
        predecessors: Vec<Hash>,
    ) -> Result<EventMessage<L::Update>, IssueError<L::Rejection>> {
        let message = self.inner.send_in_context(command, gref, predecessors)?;
        Ok(self.envelope(message))
    }

    fn envelope(
        &self,
        message: moirai_protocol::broadcast::message::EventMessage<L::Update>,
    ) -> EventMessage<L::Update> {
        EventMessage::new(
            message.event().clone(),
            message.resolver().clone(),
            self.log_id.clone(),
        )
    }

    /// Put this log under a governance plane: its admission gate, and the
    /// authenticator that signs and verifies under this log's id.
    pub fn set_governance(
        &mut self,
        oracle: Box<dyn AdmissionOracle>,
        authenticator: Box<dyn EventAuthenticator<L::Update>>,
    ) {
        self.inner.set_oracle(oracle);
        self.inner
            .set_authenticator(authenticator, self.log_id.as_str());
    }

    /// Replace only the authenticator, still bound to this log's id.
    pub fn set_authenticator(&mut self, authenticator: Box<dyn EventAuthenticator<L::Update>>) {
        self.inner
            .set_authenticator(authenticator, self.log_id.as_str());
    }

    pub fn set_delivery_observer(&mut self, observer: Box<dyn DeliveryObserver<L::Update>>) {
        self.inner.set_delivery_observer(observer);
    }

    pub fn drain_ready(&mut self) {
        self.inner.drain_ready();
    }

    pub fn causal_frontier(&self) -> Vec<Hash> {
        self.inner.causal_frontier()
    }

    pub fn issue_refusal(&self) -> Option<IssueRefused> {
        self.inner.issue_refusal()
    }

    pub fn issue_witness(&self) -> Option<&IssueWitness> {
        self.inner.issue_witness()
    }

    pub fn accept_transfer_witness(&mut self, donor: &str, heads: &Gref) -> bool {
        self.inner.accept_transfer_witness(donor, heads)
    }

    pub fn delivered_frontier(&self) -> Vec<(String, Seq)> {
        self.inner.delivered_frontier()
    }

    pub fn refuted_refusals(&self) -> u64 {
        self.inner.refuted_refusals()
    }

    pub fn held_by_origin(&self) -> Vec<(String, usize)> {
        self.inner.tcsb().held_by_origin()
    }

    pub fn snapshot(&self) -> StateSnapshot<L::Update> {
        self.inner.snapshot()
    }

    pub fn try_adopt(
        &mut self,
        snapshot: StateSnapshot<L::Update>,
        state: L,
    ) -> Result<(), AdoptRefused> {
        self.inner.try_adopt(snapshot, state)
    }

    pub fn refuted_in_suffix(&self, snapshot: &StateSnapshot<L::Update>) -> usize {
        self.inner.tcsb().refuted_in_suffix(snapshot)
    }

    pub fn receive(&mut self, message: EventMessage<L::Update>) {
        if message.log_id() != &self.log_id {
            self.foreign_log_refusals += 1;
            return;
        }
        self.inner
            .receive(moirai_protocol::broadcast::message::EventMessage::new(
                message.event().clone(),
                message.resolver().clone(),
            ));
    }

    pub fn receive_batch(&mut self, message: BatchMessage<L::Update>) {
        if message.log_id() != &self.log_id {
            self.foreign_log_refusals += 1;
            return;
        }
        let (batch, resolver) = message.into_parts();
        self.inner
            .receive_batch(moirai_protocol::broadcast::message::BatchMessage::new(
                batch, resolver,
            ));
    }

    pub fn since(&self) -> SinceMessage {
        let message = self.inner.since();
        SinceMessage::new(
            message.since().clone(),
            message.resolver().clone(),
            self.log_id.clone(),
        )
    }

    pub fn pull(&mut self, message: SinceMessage) -> BatchMessage<L::Update> {
        if message.log_id() != &self.log_id {
            self.foreign_log_refusals += 1;
            let since = self.inner.since();
            return BatchMessage::new(
                moirai_protocol::broadcast::batch::Batch::new(
                    Vec::new(),
                    since.since().version().clone(),
                ),
                since.resolver().clone(),
                self.log_id.clone(),
            );
        }
        let batch = self
            .inner
            .pull(moirai_protocol::broadcast::message::SinceMessage::new(
                message.since().clone(),
                message.resolver().clone(),
            ));
        BatchMessage::new(
            batch.batch().clone(),
            batch.resolver().clone(),
            self.log_id.clone(),
        )
    }

    pub fn adopt(
        &mut self,
        snapshot: moirai_protocol::broadcast::tcsb::StateSnapshot<L::Update>,
        state: L,
    ) {
        self.inner.adopt(snapshot, state);
    }
}
