//! Everything that can go wrong on the governance side, as one enumeration.

use moirai_protocol::governance::hash::Hash;
use thiserror::Error;

use crate::session::SessionId;

/// A refusal by the governance plane.
///
/// # Why refusals here are not the drop the design forbids
///
/// D2 forbids *discarding a model operation* over transient governance lag,
/// and none of these variants does that: they refuse to build or extend a
/// governance DAG out of material that does not verify. A model operation
/// whose governance context has not arrived is held by the admission oracle
/// and never reaches this type.
#[derive(Debug, Error)]
pub enum GovernanceError {
    /// A session id was presented that the genesis certificate does not
    /// produce.
    ///
    /// The identity rule is that a cluster's name *is* its founding key
    /// material, so this is the check that stops a replica from being talked
    /// into treating somebody else's cluster as this one. It is the only
    /// refusal in this list that a peer can trigger by lying rather than by
    /// being broken.
    #[error("session id {claimed} was claimed for a genesis certificate hashing to {derived}")]
    SessionIdMismatch {
        /// The id the peer or the operator asserted.
        claimed: SessionId,
        /// The id the genesis certificate actually derives.
        derived: SessionId,
    },

    /// The signature over an operation's canonical bytes does not verify
    /// against the author's public key.
    #[cfg(feature = "crypto")]
    #[error("operation {hash} does not verify under the key it names as its author")]
    InvalidSignature {
        /// The operation, by its content hash.
        hash: Hash,
    },

    /// A public key is not a point on the curve.
    #[cfg(feature = "crypto")]
    #[error("{context}: not a valid Ed25519 public key")]
    MalformedPublicKey {
        /// Where the bytes came from, so the message names something a reader
        /// can go and look at.
        context: &'static str,
    },

    /// An operation names a predecessor the DAG does not hold.
    ///
    /// This is a *local* statement about one DAG, not a verdict on the
    /// operation: the fix is to fetch the named operation from the peer that
    /// sent this one, which necessarily applied it first.
    #[error("operation {operation} names predecessor {missing}, which is not in this DAG")]
    UnknownPredecessor {
        /// The operation that could not be inserted.
        operation: Hash,
        /// The predecessor it names.
        missing: Hash,
    },

    /// A fold was asked for at a head this DAG does not hold.
    ///
    /// Distinct from [`GovernanceError::UnknownPredecessor`] because the remedy
    /// differs: that one names an operation that cannot be *stored* yet, this
    /// one names a cut that cannot be *read*. Folding at a partially known cut
    /// would answer a question about a governance state no replica holds, which
    /// is worse than refusing, so the caller fetches the named operation and
    /// asks again.
    #[error("cannot fold at head {head}, which is not in this DAG")]
    UnknownHead {
        /// The head that could not be resolved.
        head: Hash,
    },

    /// A roster was to be pinned at a cut that names no governance operation.
    ///
    /// The roster a governed node starts from comes from configuration
    /// (DT.40, the readiness contract): an empty cut is a missing
    /// configuration, and pinning the plane's current heads in its place would
    /// make a restart after an approval pin a different roster.
    #[error("the configured roster cut names no governance operation")]
    EmptyRosterCut,

    /// A roster was to be pinned at other heads than the plane already pinned.
    ///
    /// The first pin stands. Refused whether or not the other heads fold to
    /// the same writers: the pinned cut is a configured identity, and two
    /// configurations for one node are a mistake to report, not to merge.
    #[error("a roster is already pinned at {pinned:?}; refusing to pin {offered:?}")]
    RosterAlreadyPinned {
        /// The heads the plane pinned first.
        pinned: Vec<Hash>,
        /// The heads offered now.
        offered: Vec<Hash>,
    },

    /// A genesis operation was offered somewhere a genesis cannot go, or a
    /// non-genesis was offered where one was required.
    #[error("{0}")]
    MisplacedGenesis(&'static str),

    /// A non-genesis operation declares no predecessors.
    ///
    /// Every operation but the root must name at least one, or it is a second
    /// root: a DAG with two roots has no common causal prefix, and arbitration
    /// is defined at exactly that point.
    #[error("operation {hash} declares no predecessors but is not the genesis")]
    RootlessOperation {
        /// The offending operation.
        hash: Hash,
    },

    /// The operating system refused to produce entropy for a fresh keypair.
    ///
    /// Fatal by construction: a replica with no key has no identity, and D2's
    /// identity *is* the key. There is no degraded mode to fall back to, which
    /// is why this is returned rather than papered over with a clock-derived
    /// seed.
    #[cfg(feature = "crypto")]
    #[error("could not obtain operating-system entropy for a signing key: {source}")]
    Entropy {
        /// The underlying failure.
        #[from]
        source: getrandom::Error,
    },
}
