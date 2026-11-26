//! The signed membership head a replica shows a directory.
//!
//! # What it is for
//!
//! The bootnode is a directory and not a router: it never sees an operation and
//! never holds model state, and a hostile one can withhold addresses but cannot
//! corrupt anything replicated. That property is why discovery is allowed to be
//! centralised in a local-first system, and it is also why the bootnode has had
//! no way to tell one caller from another — anybody could register under
//! anybody's id, and the `epoch` field it has carried since day one was parsed
//! by every client and read by none.
//!
//! A membership head closes exactly the gap a directory can close, and no more.
//! It proves two things to a party that holds no governance log of its own: that
//! the caller holds the private half of the key its replica id spells, and which
//! membership cut it is registering at. It proves *nothing* about whether that
//! cut is genuine — a bootnode cannot check a governance DAG it does not have,
//! and giving it one would make it a member. Verification of the cut itself
//! happens between replicas, where the DAG is.
//!
//! # Why the session id is inside the signature
//!
//! Because without it a head presented in one session is a head presented in
//! every session. The session id is the genesis hash, so binding to it binds the
//! assertion to one cluster's founding key material rather than to a name a
//! directory made up.
//!
//! # The epoch, and what it honestly means
//!
//! The number of governance operations the asserting replica holds. It is
//! monotone at one replica and comparable across replicas of the same session
//! only in the weak sense that a larger number cannot be produced by a replica
//! that has seen less — which is the sense a directory can use, because all it
//! does with the number is notice that the session's membership has moved and
//! tell its clients to look again.

use moirai_protocol::governance::hash::Hash;
use serde::{Deserialize, Serialize};

use crate::{
    encoding::{CanonicalWriter, MODEL_DOMAIN},
    key::{PublicKey, ReplicaKeypair, Signature},
    session::SessionId,
};

/// Domain separator for a membership head.
///
/// Its own, and not the governance or model separator, so that a head can never
/// be reinterpreted as either — the byte string a replica signs to register with
/// a directory must not double as an admission it never authored.
const HEAD_DOMAIN: &[u8] = b"moirai/membership-head/v1\0";

/// The most heads one assertion may name.
///
/// The same bound and the same reason as everywhere else on this branch: the
/// list arrives from the network, and a directory that allocated whatever a
/// caller named would be denied service by one request.
pub const MAX_HEAD_ASSERTION: usize = 1024;

/// A replica's signed claim about which session it is in and how far its
/// governance log has got.
///
/// # The invariant
///
/// A value of this type says nothing on its own. Unlike
/// [`crate::SignedGovOp`], whose codec refuses anything that does not verify,
/// this one deserialises whatever is well-formed and leaves the checking to
/// [`MembershipHead::verifies_for`] — because the caller that checks it is a bootnode,
/// which has to answer *400 with a reason* rather than fail to parse, and
/// because refusing at the codec would make "malformed" and "forged"
/// indistinguishable in its logs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MembershipHead {
    /// The cluster this assertion is about, which is its genesis hash.
    session: SessionId,
    /// How many governance operations the asserting replica holds.
    epoch: u64,
    /// The heads of its governance DAG.
    heads: Vec<Hash>,
    /// Who signed, and therefore who this replica claims to be.
    author: PublicKey,
    /// The signature over everything above.
    signature: Signature,
}

impl MembershipHead {
    /// Assert this replica's membership cut.
    pub fn assert(
        session: SessionId,
        epoch: u64,
        heads: Vec<Hash>,
        keypair: &ReplicaKeypair,
    ) -> Self {
        let heads = canonical(heads);
        let signature = keypair.sign(&preimage(&session, epoch, &heads, &keypair.public()));
        Self {
            session,
            epoch,
            heads,
            author: keypair.public(),
            signature,
        }
    }

    /// Whether this assertion holds up: the signature checks out under the key
    /// it names, the head list is within bounds, and the id the caller
    /// registered under is the display form of that key.
    ///
    /// The last of those is the whole point at a directory. A signature that
    /// verifies under some key proves that somebody signed; what a bootnode
    /// needs is that the caller registering as `id` is the holder of `id`.
    pub fn verifies_for(&self, id: &str) -> bool {
        self.heads.len() <= MAX_HEAD_ASSERTION
            && self.author.display_id() == id
            && self.author.verify(
                &preimage(&self.session, self.epoch, &self.heads, &self.author),
                &self.signature,
            )
    }

    /// The session this assertion is about.
    pub const fn session(&self) -> &SessionId {
        &self.session
    }

    /// How many governance operations the asserting replica holds.
    pub const fn epoch(&self) -> u64 {
        self.epoch
    }

    /// The governance heads it named.
    pub fn heads(&self) -> &[Hash] {
        &self.heads
    }

    /// Who signed it. Meaningless until [`MembershipHead::verifies_for`] has
    /// said so.
    pub const fn author(&self) -> &PublicKey {
        &self.author
    }
}

/// Sort and deduplicate a head list into the one form that signs.
///
/// A head *set* has no order, and two replicas holding the same cut must produce
/// the same bytes — the same rule [`crate::SignedGovOp`] applies to its
/// predecessors.
fn canonical(mut heads: Vec<Hash>) -> Vec<Hash> {
    heads.sort_unstable();
    heads.dedup();
    heads
}

/// The bytes a membership head is signed over.
fn preimage(session: &SessionId, epoch: u64, heads: &[Hash], author: &PublicKey) -> Vec<u8> {
    // Not `CanonicalWriter::new`, whose separator is the governance one. Spelled
    // out here so that the choice is visible at the point it matters.
    debug_assert_ne!(HEAD_DOMAIN, MODEL_DOMAIN);
    let mut out = CanonicalWriter::for_domain(HEAD_DOMAIN);
    out.fixed(author.as_bytes());
    out.hash(session.as_hash());
    out.u64(epoch);
    out.hashes(heads);
    out.finish()
}

#[cfg(test)]
mod tests;
