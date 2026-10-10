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
mod tests {
    use super::*;
    use crate::{key::SEED_LENGTH, policy::Policy, session::GenesisCertificate};

    fn keypair(seed: u8) -> ReplicaKeypair {
        ReplicaKeypair::from_seed(&[seed; SEED_LENGTH])
    }

    fn session(seed: u8) -> SessionId {
        GenesisCertificate::create(&keypair(seed), "cea-crdt", Policy::default()).session_id()
    }

    fn head(tag: u8) -> Hash {
        Hash::from_bytes([tag; moirai_protocol::governance::hash::HASH_LEN])
    }

    #[test]
    fn an_honest_head_verifies_only_under_the_id_it_was_signed_as() {
        let key = keypair(2);
        let assertion = MembershipHead::assert(session(1), 3, vec![head(1)], &key);

        assert!(assertion.verifies_for(&key.public().display_id()));
        assert!(
            !assertion.verifies_for("replica-a"),
            "a directory would have listed a caller under an id no key of its \
             own spells"
        );
        assert!(
            !assertion.verifies_for(&keypair(3).public().display_id()),
            "a head signed by one key was accepted as another key's"
        );
    }

    /// Each covered field, one tampered copy each. The session is in there
    /// because a head that did not name its cluster would be presentable in
    /// every cluster at once.
    #[test]
    fn every_covered_field_is_covered() {
        let key = keypair(2);
        let id = key.public().display_id();
        let honest = MembershipHead::assert(session(1), 3, vec![head(1)], &key);
        assert!(honest.verifies_for(&id), "the fixture has to verify");

        let mut wrong_session = honest.clone();
        wrong_session.session = session(9);
        let mut wrong_epoch = honest.clone();
        wrong_epoch.epoch = 4;
        let mut wrong_heads = honest.clone();
        wrong_heads.heads = vec![head(2)];
        let mut wrong_author = honest;
        wrong_author.author = keypair(3).public();

        for (name, tampered) in [
            ("the session", wrong_session),
            ("the epoch", wrong_epoch),
            ("the heads", wrong_heads),
            ("the author", wrong_author),
        ] {
            assert!(
                !tampered.verifies_for(&id)
                    && !tampered.verifies_for(&keypair(3).public().display_id()),
                "{name} is not covered by the signature"
            );
        }
    }

    #[test]
    fn a_head_list_above_the_bound_does_not_verify_however_well_signed() {
        let key = keypair(2);
        let heads: Vec<Hash> = (0..=MAX_HEAD_ASSERTION)
            .map(|i| {
                let mut bytes = [0u8; moirai_protocol::governance::hash::HASH_LEN];
                bytes[0] = (i % 251) as u8;
                bytes[1] = (i / 251) as u8;
                Hash::from_bytes(bytes)
            })
            .collect();
        let assertion = MembershipHead::assert(session(1), 1, heads, &key);
        assert!(!assertion.verifies_for(&key.public().display_id()));
    }

    #[test]
    fn a_head_signs_its_cut_as_a_set() {
        let key = keypair(2);
        let one = MembershipHead::assert(session(1), 1, vec![head(1), head(2)], &key);
        let other = MembershipHead::assert(session(1), 1, vec![head(2), head(1), head(1)], &key);
        assert_eq!(one, other);
    }

    #[test]
    fn a_head_round_trips_and_a_malformed_one_is_an_error() {
        let key = keypair(2);
        let assertion = MembershipHead::assert(session(1), 7, vec![head(1)], &key);
        let json = serde_json::to_string(&assertion).expect("a head serializes");
        let back: MembershipHead = serde_json::from_str(&json).expect("and comes back");
        assert_eq!(back, assertion);
        assert!(back.verifies_for(&key.public().display_id()));

        for bad in [
            r"{}",
            r#"{"session":"AAAA","epoch":1,"heads":[],"author":"AAAA","signature":"AAAA"}"#,
            r#"{"session":1,"epoch":"one","heads":null,"author":null,"signature":null}"#,
        ] {
            assert!(
                serde_json::from_str::<MembershipHead>(bad).is_err(),
                "accepted {bad}"
            );
        }
    }
}
