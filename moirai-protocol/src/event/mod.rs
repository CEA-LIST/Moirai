pub mod id;
pub mod lamport;
pub mod tag;
pub mod tagged_op;

use std::fmt::{Debug, Display};

#[cfg(feature = "test_utils")]
use deepsize::DeepSizeOf;
#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

use crate::{
    clock::version_vector::Version,
    event::{id::EventId, lamport::Lamport},
    governance::{
        gref::Gref,
        hash::Hash,
        signature::{Authorship, EventSignature},
    },
};

/// One operation as it travels: who issued it, where it sits causally, and the
/// governance context it declares, if any.
///
/// The governance fields are those of `akira/governance-plane` at `eab1c73`.
/// Nothing on this branch reads them yet: every event the model plane mints
/// through [`Event::new`] is ungoverned (an empty gref, no predecessors, no
/// signature, [`Authorship::Unproven`], no digest), and so is every event it
/// decodes from a peer that sends none.
///
/// On the wire an ungoverned event is exactly what it was before the fields
/// existed: the three that travel are left out when empty and default to empty
/// when absent. `authorship` and `digest` never travel; they are a receiver's
/// own conclusions about the bytes that arrived.
#[derive(Clone, Debug)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "test_utils", derive(DeepSizeOf))]
pub struct Event<O> {
    id: EventId,
    lamport: Lamport,
    op: O,
    version: Version,
    /// The governance heads the writer had applied when it issued this. Empty
    /// means no governance context declared.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Gref::is_empty")
    )]
    gref: Gref,
    /// The operations this one names as its causal predecessors, by digest.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Vec::is_empty")
    )]
    predecessors: Vec<Hash>,
    /// The writer's signature, or `None` for an operation nobody signed.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    signature: Option<EventSignature>,
    /// What this replica established about the signature. Never on the wire.
    #[cfg_attr(feature = "serde", serde(skip))]
    authorship: Authorship,
    /// The name this replica computed for the operation. Never on the wire.
    #[cfg_attr(feature = "serde", serde(skip))]
    digest: Option<Hash>,
    /// Receiver-local signing bytes retained before index translation for
    /// delivery capture. Never accepted from, or sent to, a peer.
    #[cfg_attr(feature = "serde", serde(skip))]
    attested_preimage: Option<Vec<u8>>,
}

impl<O> Event<O> {
    /// Build an ungoverned event: no gref, no predecessors, no signature,
    /// [`Authorship::Unproven`] and no digest.
    pub fn new(id: EventId, lamport: Lamport, op: O, version: Version) -> Self {
        Self::governed(id, lamport, op, version, Gref::empty(), Vec::new())
    }

    /// Build an event with an explicit governance context. Unsigned, unproven
    /// and unnamed until [`Event::with_signature`], [`Event::with_authorship`]
    /// and [`Event::with_digest`] say otherwise.
    pub fn governed(
        id: EventId,
        lamport: Lamport,
        op: O,
        version: Version,
        gref: Gref,
        predecessors: Vec<Hash>,
    ) -> Self {
        Self {
            id,
            lamport,
            op,
            version,
            gref,
            predecessors,
            signature: None,
            authorship: Authorship::Unproven,
            digest: None,
            attested_preimage: None,
        }
    }

    /// Attach a signature to an event that has just been built.
    #[must_use]
    pub fn with_signature(mut self, signature: Option<EventSignature>) -> Self {
        self.signature = signature;
        self
    }

    /// Record what this replica established about the writer.
    #[must_use]
    pub fn with_authorship(mut self, authorship: Authorship) -> Self {
        self.authorship = authorship;
        self
    }

    /// Record the name this replica computed for the operation.
    #[must_use]
    pub fn with_digest(mut self, digest: Option<Hash>) -> Self {
        self.digest = digest;
        self
    }

    #[must_use]
    pub fn with_attested_preimage(mut self, preimage: Option<Vec<u8>>) -> Self {
        self.attested_preimage = preimage;
        self
    }

    pub fn attested_preimage(&self) -> Option<&[u8]> {
        self.attested_preimage.as_deref()
    }

    /// Re-wrap this event around a different operation. The gref and the
    /// predecessors travel with it; the signature, the authorship and the
    /// digest do not, since they are statements about the old payload.
    pub fn unfold<N>(self, op: N) -> Event<N> {
        Event::governed(
            self.id,
            self.lamport,
            op,
            self.version,
            self.gref,
            self.predecessors,
        )
    }

    pub fn unfold_with_disambiguator<N>(self, disambiguator: u32, op: N) -> Event<N> {
        Event::governed(
            self.id.with_disambiguator(disambiguator),
            self.lamport,
            op,
            self.version,
            self.gref,
            self.predecessors,
        )
    }

    pub const fn id(&self) -> &EventId {
        &self.id
    }

    pub const fn op(&self) -> &O {
        &self.op
    }

    pub const fn lamport(&self) -> &Lamport {
        &self.lamport
    }

    pub const fn version(&self) -> &Version {
        &self.version
    }

    /// The governance cut this operation declared. See [`Gref`].
    pub fn gref(&self) -> &Gref {
        &self.gref
    }

    /// The operations this one names as predecessors.
    pub fn predecessors(&self) -> &[Hash] {
        &self.predecessors
    }

    /// The writer's signature, if it made one. See [`EventSignature`].
    pub const fn signature(&self) -> Option<&EventSignature> {
        self.signature.as_ref()
    }

    /// What this replica established about the writer. See [`Authorship`].
    pub const fn authorship(&self) -> Authorship {
        self.authorship
    }

    /// The name this replica computed for the operation, if it computed one.
    pub const fn digest(&self) -> Option<Hash> {
        self.digest
    }
}

impl<O> Display for Event<O>
where
    O: Debug,
{
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "[{:?}, {}]", self.op, self.version)
    }
}
