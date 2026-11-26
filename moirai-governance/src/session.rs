//! The cluster's name, which is its founding key material.

use std::fmt::{Debug, Display, Formatter, Result as FmtResult};

use moirai_protocol::governance::hash::Hash;

#[cfg(feature = "crypto")]
use crate::key::ReplicaKeypair;
#[cfg(not(feature = "crypto"))]
use crate::principal::Principal;
use crate::{
    error::GovernanceError,
    op::{GovOp, SignedGovOp},
    policy::Policy,
};

/// A cluster's identity: the hash of its genesis certificate.
///
/// # Why not a random 128-bit value
///
/// Because a random id is a name a registry assigns, and a name a registry
/// assigns is a name a registry can reassign. Deriving the id from the genesis
/// certificate roots it in the group's own founding key material instead: a
/// replica handed a session id and a governance DAG can check for itself that
/// the two belong together, with no third party to trust and no lookup to
/// perform. That is what makes the bootnode's membership-head check meaningful
/// while the bootnode remains a memoryless directory that verifies nothing.
///
/// # The honest limit
///
/// This is a client-side convention. `moirai-relay` never validates a session
/// id — it routes by the id a client claims and parses nothing — so genesis-hash
/// identity costs nothing at the relay and buys nothing there either. What it
/// buys is at the endpoints, which is where the member set is folded.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
// A newtype, so this is the inner hash's own base64 codec and not a second
// spelling of it: a session id on the wire looks exactly like the genesis hash
// it is.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct SessionId(moirai_protocol::governance::hash::Hash);

impl SessionId {
    /// The underlying hash, for a wire format or a routing key.
    pub const fn as_hash(&self) -> &Hash {
        &self.0
    }

    /// A short form for log lines. Not an identity; prefixes collide.
    pub fn short(&self) -> String {
        self.0.short()
    }
}

impl Display for SessionId {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        Display::fmt(&self.0, f)
    }
}

impl Debug for SessionId {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "SessionId({}…)", self.short())
    }
}

/// The signed root of a governance DAG.
///
/// A newtype over [`SignedGovOp`] rather than a separate structure, because a
/// genesis *is* an ordinary governance operation — it is signed the same way,
/// hashed the same way and folded the same way — and the only thing that
/// distinguishes it is a pair of structural facts: it carries a
/// [`GovOp::Genesis`] and it names no predecessors. This type is the proof that
/// both were checked, so the DAG does not have to re-check them and no other
/// code can be tempted to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GenesisCertificate(SignedGovOp);

impl GenesisCertificate {
    /// Found a cluster.
    ///
    /// The founder is an administrator by construction: there is nobody to
    /// approve them, and a cluster whose first operation could not be written
    /// would have no second one.
    #[cfg(feature = "crypto")]
    pub fn create(founder: &ReplicaKeypair, label: &str, policy: Policy) -> Self {
        let op = GovOp::Genesis {
            founder: founder.public(),
            label: label.to_owned(),
            policy,
        };
        Self(SignedGovOp::sign(op, Vec::new(), founder))
    }

    /// Found a lite cluster: the same root, unsigned.
    ///
    /// The hash of an unsigned genesis names the session exactly as a signed
    /// one does — and, because the lite build hashes under its own encoding
    /// domain, it can never equal any signed cluster's id, so a lite node and
    /// a full node can never silently share a session. The founder here is a
    /// claim, like every lite author; anyone holding the certificate could
    /// have minted it, which is the design's stated trust model.
    #[cfg(not(feature = "crypto"))]
    pub fn create_unsigned(founder: Principal, label: &str, policy: Policy) -> Self {
        let op = GovOp::Genesis {
            founder: founder.to_owned(),
            label: label.to_owned(),
            policy,
        };
        Self(SignedGovOp::from_parts_unsigned(op, Vec::new(), founder))
    }

    /// Accept a signed operation as a genesis, checking that it is one.
    ///
    /// Two refusals, and they are different failures. An operation that is not
    /// a [`GovOp::Genesis`] is somebody trying to root a DAG at an ordinary
    /// membership change. A genesis that names predecessors is a root that is
    /// not a root — a DAG with two roots has no greatest common causal prefix,
    /// and arbitration is defined at exactly that point, so this would not be a
    /// parse error but a silently unarbitrable history.
    pub fn from_signed(signed: SignedGovOp) -> Result<Self, GovernanceError> {
        if !signed.op().is_genesis() {
            return Err(GovernanceError::MisplacedGenesis(
                "a governance DAG can only be rooted at a genesis operation",
            ));
        }
        if !signed.predecessors().is_empty() {
            return Err(GovernanceError::MisplacedGenesis(
                "a genesis operation cannot name predecessors",
            ));
        }
        Ok(Self(signed))
    }

    /// This cluster's session id.
    ///
    /// The hash of the certificate and nothing else: no salt, no counter, no
    /// clock. Everything that goes into it is in the preimage, so any replica
    /// holding the certificate derives the same answer, and a replica holding a
    /// *different* certificate cannot derive this one.
    pub fn session_id(&self) -> SessionId {
        SessionId(*self.0.hash())
    }

    /// The certificate as an ordinary signed operation, for insertion into a
    /// DAG or transmission to a joiner.
    pub const fn signed(&self) -> &SignedGovOp {
        &self.0
    }
}

#[cfg(test)]
mod tests;
