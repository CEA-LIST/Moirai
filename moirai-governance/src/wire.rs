//! The governance stream on the wire: how a signed operation travels.
//!
//! # Why this codec is written by hand where the rest are derived
//!
//! [`SignedGovOp`] has an invariant its own documentation states: a value of
//! that type always carries a signature that verifies and a hash that matches
//! its contents, because both of its constructors check. A derived
//! `Deserialize` writes the fields straight into the struct and would produce
//! values that satisfy neither, so every reader downstream — the DAG, the fold,
//! the void rule, the equivocation detector — would be holding something that
//! only looks like a governance operation. The codec therefore goes through
//! [`SignedGovOp::from_parts`], the same door the rest of the crate uses, and a
//! frame that does not check out is a deserialization error rather than a value.
//!
//! [`GovOp`] and [`crate::Policy`] are derived, and that is not an
//! inconsistency: neither has an invariant between its fields, and both are
//! covered by the signature this module checks, so a rewritten operation fails
//! here rather than becoming a plausible one.
//!
//! # Nothing here panics
//!
//! Everything this module reads was written by a peer. Every fallible step — the
//! base64 decode, the signature width, the length bound, the key's point-on-curve
//! check inside [`crate::PublicKey`]'s own codec, and the signature itself —
//! returns an error, and none of them indexes, unwraps or adds.
//!
//! # The bound on the predecessor list
//!
//! A governance operation names its causal predecessors and the list arrives
//! from the network, where every hash in it is looked up in the DAG and, when
//! absent, reported back as something to fetch. [`MAX_PREDECESSORS`] refuses at
//! the codec, which is the one place it costs a well-formed frame nothing — the
//! same discipline `moirai_protocol::governance::gref::MAX_GREF_HEADS` already
//! applies to the gref.

#[cfg(feature = "crypto")]
use base64::{Engine as _, engine::general_purpose::STANDARD};
use moirai_protocol::governance::hash::Hash;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};

#[cfg(feature = "crypto")]
use crate::key::{SIGNATURE_LEN, Signature};
use crate::{
    op::{GovOp, SignedGovOp},
    principal::Principal,
};

/// The most causal predecessors one governance operation may name.
///
/// A bound rather than a budget. A governance operation names one predecessor
/// after any quiet period and one per concurrent branch otherwise, and no honest
/// cluster comes near this.
pub const MAX_PREDECESSORS: usize = 1024;

/// [`SignedGovOp`] on the wire: the operation, its predecessors, its author, and
/// the signature over all three.
///
/// The hash is not sent. An operation's identity is its content — see
/// [`SignedGovOp`] — so a hash a sender supplied would be at best redundant and
/// at worst a second opinion a receiver would have to choose between.
#[derive(Serialize, Deserialize)]
struct SignedGovOpWire {
    op: GovOp,
    predecessors: Vec<Hash>,
    author: Principal,
    /// Base64 over the sixty-four bytes, for the same reason every other opaque
    /// value in this system travels that way.
    ///
    /// The lite frame simply has no such field: dropping it (together with the
    /// author's key form) is the whole of the wire delta the ablation's L-E2
    /// measures, and a lite receiver that was handed a signed frame refuses it
    /// as an unknown shape rather than ignoring the evidence it cannot check.
    #[cfg(feature = "crypto")]
    signature: String,
    /// Refuse a signed frame rather than silently discarding its signature:
    /// serde ignores unknown fields by default, and a lite node that accepted
    /// a full node's frames minus their signatures would be exactly the silent
    /// cross-mode interoperation the encoding-domain bump exists to prevent.
    /// (The domain bump already guarantees the hashes disagree; this refusal
    /// makes the failure a parse error instead of a hash mismatch later.)
    #[cfg(not(feature = "crypto"))]
    #[serde(default, skip_serializing, rename = "signature")]
    refused_signature: Option<serde::de::IgnoredAny>,
}

impl Serialize for SignedGovOp {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        SignedGovOpWire {
            op: self.op().clone(),
            predecessors: self.predecessors().to_vec(),
            author: self.author().to_owned(),
            #[cfg(feature = "crypto")]
            signature: STANDARD.encode(self.signature().to_bytes()),
            #[cfg(not(feature = "crypto"))]
            refused_signature: None,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for SignedGovOp {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        SignedGovOpWire::deserialize(deserializer)?
            .check()
            .map_err(D::Error::custom)
    }
}

/// Why a value offered as a signed governance operation is not one: the
/// first step of the governance door (note 28 section 4.3), which answers a
/// signature that does not check apart from a value of the wrong shape.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unreadable {
    /// The shape is right and the signature is not the author's over these
    /// contents, or is not a signature at all.
    BadSignature,
    /// Not the shape of a signed governance operation, with the reason.
    Malformed(String),
}

impl std::fmt::Display for Unreadable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BadSignature => f.write_str(
                "the signature does not verify under the key the operation names as its author",
            ),
            Self::Malformed(why) => f.write_str(why),
        }
    }
}

impl std::error::Error for Unreadable {}

/// Decode one submitted value through the same checked door a frame takes,
/// keeping a bad signature apart from a malformed value.
pub fn decode_submitted(value: serde_json::Value) -> Result<SignedGovOp, Unreadable> {
    serde_json::from_value::<SignedGovOpWire>(value)
        .map_err(|e| Unreadable::Malformed(e.to_string()))?
        .check()
}

impl SignedGovOpWire {
    /// The checked value: the bound on predecessors, then the signature
    /// through [`SignedGovOp::from_parts`] (the lite build: the shape alone).
    fn check(self) -> Result<SignedGovOp, Unreadable> {
        if self.predecessors.len() > MAX_PREDECESSORS {
            return Err(Unreadable::Malformed(format!(
                "a governance operation names at most {MAX_PREDECESSORS} predecessors, got {}",
                self.predecessors.len()
            )));
        }
        #[cfg(feature = "crypto")]
        {
            let signature = STANDARD
                .decode(&self.signature)
                .map_err(|_| Unreadable::BadSignature)?;
            let signature: [u8; SIGNATURE_LEN] =
                signature.try_into().map_err(|_| Unreadable::BadSignature)?;
            // The one door. `from_parts` rebuilds the preimage, recomputes the
            // hash and checks the signature, so a value of this type still means
            // what its own documentation says it means.
            SignedGovOp::from_parts(
                self.op,
                self.predecessors,
                self.author,
                Signature::from_bytes(&signature),
            )
            .map_err(|e| match e {
                crate::error::GovernanceError::InvalidSignature { .. } => Unreadable::BadSignature,
                other => Unreadable::Malformed(other.to_string()),
            })
        }
        #[cfg(not(feature = "crypto"))]
        {
            if self.refused_signature.is_some() {
                return Err(Unreadable::Malformed(
                    "a signed governance frame reached a lite node, which cannot \
                     check it; the two builds do not share a session"
                        .to_owned(),
                ));
            }
            // The lite door: shape checks only. The hash is recomputed, the
            // authorship is a claim — the design's stated first limit.
            Ok(SignedGovOp::from_parts_unsigned(
                self.op,
                self.predecessors,
                self.author,
            ))
        }
    }
}

#[cfg(test)]
mod tests;
