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
mod tests {
    use super::*;
    #[cfg(feature = "crypto")]
    use crate::policy::TieBreak;
    use crate::{
        key::{ReplicaKeypair, SEED_LENGTH},
        policy::{Credential, Policy, Role},
        session::GenesisCertificate,
    };
    #[cfg(feature = "crypto")]
    use moirai_protocol::governance::hash::HASH_LEN;

    fn keypair(seed: u8) -> ReplicaKeypair {
        ReplicaKeypair::from_seed(&[seed; SEED_LENGTH])
    }

    fn signed(op: GovOp, predecessors: Vec<Hash>) -> SignedGovOp {
        SignedGovOp::sign(op, predecessors, &keypair(1))
    }

    /// Part of `gu12`: the payload the three governance transport variants carry
    /// has to survive the same `serde_json` round trip the wire performs, with
    /// its identity intact — two replicas holding one operation must not hold
    /// two.
    #[test]
    fn every_variant_round_trips_with_its_hash_intact() {
        let genesis = GenesisCertificate::create(&keypair(1), "cea-crdt", Policy::default());
        let head = *genesis.signed().hash();
        #[cfg_attr(
            not(feature = "crypto"),
            expect(unused_mut, reason = "the lite build pushes no policy change")
        )]
        let mut ops = vec![
            genesis.signed().clone(),
            signed(
                GovOp::Invite {
                    invitee: keypair(2).public(),
                    role: Role::Member,
                    credential: Credential::Agent {
                        accountable_to: keypair(1).public(),
                    },
                },
                vec![head],
            ),
            signed(
                GovOp::Approve {
                    principal: keypair(2).public(),
                    role: Role::Admin,
                    credential: Credential::Human,
                },
                vec![head],
            ),
            signed(
                GovOp::Revoke {
                    principal: keypair(2).public(),
                },
                vec![head],
            ),
            signed(
                GovOp::Succeed {
                    successor: keypair(3).public(),
                    credential: Credential::Human,
                    retiring: keypair(1).public(),
                },
                vec![head],
            ),
        ];
        // The lite build has no policy operation to round-trip.
        #[cfg(feature = "crypto")]
        ops.push(signed(
            GovOp::PolicyChange {
                policy: Policy::new(2, 3, 4, TieBreak::GrantPrecedence),
            },
            vec![head],
        ));

        for op in &ops {
            let json = serde_json::to_string(op).expect("a governance operation serializes");
            let back: SignedGovOp = serde_json::from_str(&json).expect("and comes back");
            assert_eq!(&back, op);
            assert_eq!(
                back.hash(),
                op.hash(),
                "the identity did not survive the wire, so two replicas holding \
                 one operation would hold two"
            );
        }
    }

    /// The codec is the only door into this type from the network, so a frame
    /// whose signature does not cover it must not become a value.
    ///
    /// Crypto only: the lite codec checks shape and nothing else — a rewritten
    /// lite frame is simply a *different* operation, which is the design's
    /// stated first limit and `lu5`'s subject.
    #[cfg(feature = "crypto")]
    #[test]
    fn a_tampered_frame_is_an_error_and_not_a_value() {
        let genesis = GenesisCertificate::create(&keypair(1), "cea-crdt", Policy::default());
        let op = signed(
            GovOp::Revoke {
                principal: keypair(2).public(),
            },
            vec![*genesis.signed().hash()],
        );
        let json = serde_json::to_string(&op).expect("it serializes");

        // The victim swapped for somebody else and nothing else touched, which
        // is the rewrite a relaying peer would make.
        let tampered = json.replace(
            &STANDARD.encode(keypair(2).public().as_bytes()),
            &STANDARD.encode(keypair(3).public().as_bytes()),
        );
        assert_ne!(tampered, json, "the fixture has to name the victim");
        assert!(
            serde_json::from_str::<SignedGovOp>(&tampered).is_err(),
            "a revocation whose subject was rewritten in flight became a value"
        );
    }

    #[test]
    fn a_malformed_frame_is_refused_rather_than_panicking() {
        for bad in [
            r#"{"op":{"Revoke":{"principal":"not base64"}},"predecessors":[],"author":"AA","signature":"AA"}"#,
            r#"{"op":{"Revoke":{"principal":"AAAA"}},"predecessors":[],"author":"AAAA","signature":"AAAA"}"#,
            r#"{"op":{"Nonexistent":{}},"predecessors":[],"author":"AAAA","signature":"AAAA"}"#,
            r#"{"op":{"Revoke":{"principal":"AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI="}},"predecessors":[],"author":"AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI=","signature":"AAAA"}"#,
            r"{}",
            r"[]",
            r"null",
        ] {
            assert!(
                serde_json::from_str::<SignedGovOp>(bad).is_err(),
                "accepted {bad}"
            );
        }
    }

    /// The predecessor list arrives from the network, and every hash in it is
    /// looked up and, when absent, allocated into a fetch request.
    ///
    /// Crypto only for its fixture — the author travels as key base64, which
    /// the lite frame does not have. The bound itself is shared code, and the
    /// lite frame's pinned literals are `lu4`'s subject.
    #[cfg(feature = "crypto")]
    #[test]
    fn a_predecessor_list_above_the_bound_is_refused_at_the_codec() {
        let heads: Vec<String> = (0..=MAX_PREDECESSORS)
            .map(|i| {
                let mut bytes = [0u8; HASH_LEN];
                bytes[0] = (i % 251) as u8;
                bytes[1] = (i / 251) as u8;
                format!("\"{}\"", STANDARD.encode(bytes))
            })
            .collect();
        let frame = format!(
            r#"{{"op":{{"Revoke":{{"principal":"{}"}}}},"predecessors":[{}],"author":"{}","signature":"{}"}}"#,
            STANDARD.encode(keypair(2).public().as_bytes()),
            heads.join(","),
            STANDARD.encode(keypair(1).public().as_bytes()),
            STANDARD.encode([0u8; SIGNATURE_LEN]),
        );
        assert!(
            serde_json::from_str::<SignedGovOp>(&frame).is_err(),
            "an unbounded predecessor list was accepted"
        );
    }

    /// lu4, from the D2-lite ablation plan — the lite variant of `gu12`.
    ///
    /// Setup: every governance operation variant this build carries, pinned as
    /// a literal frame encoding, payload included — the corrected-`gu12`
    /// discipline, because a round trip alone is satisfied by a format that
    /// changed in both directions at once. The three `TransportMessage`
    /// governance envelopes in `moirai-network` all carry exactly this
    /// `SignedGovOp` codec as their payload (their tags are pinned in
    /// `transport.rs`), so this is the governance half of the wire, pinned at
    /// the crate that owns it — the network crate builds only against the
    /// crypto feature, which is where the plan's "every lite `TransportMessage`
    /// variant" had to bend to the code.
    ///
    /// Asserted, per mode: the frames match their pinned literals and decode
    /// back to the value that produced them, hash intact. Under lite the
    /// frames carry a plain-string author and no signature field at all —
    /// dropping those two is the whole wire delta L-E2 measures — and a frame
    /// that *does* carry a signature is refused rather than silently stripped.
    /// Under crypto the pinned literals are the shipped encodings, byte for
    /// byte, which is L-A7's wire half. Falsified by: any literal moving, or
    /// a lite frame admitting the field it exists to drop.
    #[test]
    fn the_lite_wire_frame_round_trips_and_the_full_frames_are_untouched() {
        let genesis = GenesisCertificate::create(&keypair(1), "cea-crdt", Policy::default());
        let head = *genesis.signed().hash();
        #[cfg_attr(
            not(feature = "crypto"),
            expect(unused_mut, reason = "the lite build pins no policy change")
        )]
        let mut frames: Vec<(SignedGovOp, &str)> = vec![
            (
                genesis.signed().clone(),
                #[cfg(feature = "crypto")]
                r#"{"op":{"Genesis":{"founder":"iojj3XQJ8ZX9UtstPLpdcspnCb8dlBIb83SIAbQPb1w=","label":"cea-crdt","policy":{"admission_quorum":1,"revocation_quorum":1,"policy_change_quorum":1,"tie_break":"DenyPrecedence"}}},"predecessors":[],"author":"iojj3XQJ8ZX9UtstPLpdcspnCb8dlBIb83SIAbQPb1w=","signature":"OOn85FS2E7LLsGPCXN1XPuVm1vgL9RCNgTt2bzWNKqZtlyDt5sWlJiHw9UNqqs6kBrFHpBYG4nqzOpJQ0A8ZBQ=="}"#,
                #[cfg(not(feature = "crypto"))]
                r#"{"op":{"Genesis":{"founder":"0101010101010101010101010101010101010101010101010101010101010101","label":"cea-crdt","policy":{"admission_quorum":1,"revocation_quorum":1,"policy_change_quorum":1,"tie_break":"DenyPrecedence"}}},"predecessors":[],"author":"0101010101010101010101010101010101010101010101010101010101010101"}"#,
            ),
            (
                signed(
                    GovOp::Invite {
                        invitee: keypair(2).public(),
                        role: Role::Member,
                        credential: Credential::Agent {
                            accountable_to: keypair(1).public(),
                        },
                    },
                    vec![head],
                ),
                #[cfg(feature = "crypto")]
                r#"{"op":{"Invite":{"invitee":"gTl3Dqh9F19Wo1Rmw0x+zMuNipG07jeiXfYPW4/Js5Q=","role":"Member","credential":{"Agent":{"accountable_to":"iojj3XQJ8ZX9UtstPLpdcspnCb8dlBIb83SIAbQPb1w="}}}},"predecessors":["PuIFNG9wOqJhlKQm1melcySC1kZsohhul1oDks6LAqg="],"author":"iojj3XQJ8ZX9UtstPLpdcspnCb8dlBIb83SIAbQPb1w=","signature":"jaKYeCoaGVeVmtfDgkQZ+bAW+550eUHo+JRwyh86A/HrJ4o6NBpjTCW5hhTZf9O1gr/B7NIxLNhajHdumNFlBg=="}"#,
                #[cfg(not(feature = "crypto"))]
                r#"{"op":{"Invite":{"invitee":"0202020202020202020202020202020202020202020202020202020202020202","role":"Member","credential":{"Agent":{"accountable_to":"0101010101010101010101010101010101010101010101010101010101010101"}}}},"predecessors":["mS3lkgiyJQLgjti9v/g4Q0f+idycYJJeS8ch8MMkerk="],"author":"0101010101010101010101010101010101010101010101010101010101010101"}"#,
            ),
            (
                signed(
                    GovOp::Approve {
                        principal: keypair(2).public(),
                        role: Role::Admin,
                        credential: Credential::Human,
                    },
                    vec![head],
                ),
                #[cfg(feature = "crypto")]
                r#"{"op":{"Approve":{"principal":"gTl3Dqh9F19Wo1Rmw0x+zMuNipG07jeiXfYPW4/Js5Q=","role":"Admin","credential":"Human"}},"predecessors":["PuIFNG9wOqJhlKQm1melcySC1kZsohhul1oDks6LAqg="],"author":"iojj3XQJ8ZX9UtstPLpdcspnCb8dlBIb83SIAbQPb1w=","signature":"xdOuxwohBtkzQJ3ej2zXn3EBJViwK4tewKckF6oVHE00z3NZE++y9uExuY4d/eE0uRapSAeWJATXv+tXFQoGAQ=="}"#,
                #[cfg(not(feature = "crypto"))]
                r#"{"op":{"Approve":{"principal":"0202020202020202020202020202020202020202020202020202020202020202","role":"Admin","credential":"Human"}},"predecessors":["mS3lkgiyJQLgjti9v/g4Q0f+idycYJJeS8ch8MMkerk="],"author":"0101010101010101010101010101010101010101010101010101010101010101"}"#,
            ),
            (
                signed(
                    GovOp::Revoke {
                        principal: keypair(2).public(),
                    },
                    vec![head],
                ),
                #[cfg(feature = "crypto")]
                r#"{"op":{"Revoke":{"principal":"gTl3Dqh9F19Wo1Rmw0x+zMuNipG07jeiXfYPW4/Js5Q="}},"predecessors":["PuIFNG9wOqJhlKQm1melcySC1kZsohhul1oDks6LAqg="],"author":"iojj3XQJ8ZX9UtstPLpdcspnCb8dlBIb83SIAbQPb1w=","signature":"S194mjIUeI2kVLyrGjujDxczh+SwICg6LDhNHQvnw5YDJ4fLF6v2jdqoUNEOpEM4ZNwj3hrhf90h5Ob74jviAw=="}"#,
                #[cfg(not(feature = "crypto"))]
                r#"{"op":{"Revoke":{"principal":"0202020202020202020202020202020202020202020202020202020202020202"}},"predecessors":["mS3lkgiyJQLgjti9v/g4Q0f+idycYJJeS8ch8MMkerk="],"author":"0101010101010101010101010101010101010101010101010101010101010101"}"#,
            ),
            (
                signed(
                    GovOp::Succeed {
                        successor: keypair(3).public(),
                        credential: Credential::Human,
                        retiring: keypair(1).public(),
                    },
                    vec![head],
                ),
                #[cfg(feature = "crypto")]
                r#"{"op":{"Succeed":{"successor":"7UkoxijRwsbq6QM4kFmVYSlZJzpcY/k2NsFGFKyHN9E=","credential":"Human","retiring":"iojj3XQJ8ZX9UtstPLpdcspnCb8dlBIb83SIAbQPb1w="}},"predecessors":["PuIFNG9wOqJhlKQm1melcySC1kZsohhul1oDks6LAqg="],"author":"iojj3XQJ8ZX9UtstPLpdcspnCb8dlBIb83SIAbQPb1w=","signature":"p7p9zLtNllSDICUj3qHyUgDJJstbK4Dil+GdpxkDq5bR6i/MUmqXZtS/3HJcSwb5tKXBxr/23PYRtYXecQgyAQ=="}"#,
                #[cfg(not(feature = "crypto"))]
                r#"{"op":{"Succeed":{"successor":"0303030303030303030303030303030303030303030303030303030303030303","credential":"Human","retiring":"0101010101010101010101010101010101010101010101010101010101010101"}},"predecessors":["mS3lkgiyJQLgjti9v/g4Q0f+idycYJJeS8ch8MMkerk="],"author":"0101010101010101010101010101010101010101010101010101010101010101"}"#,
            ),
        ];
        #[cfg(feature = "crypto")]
        frames.push((
            signed(
                GovOp::PolicyChange {
                    policy: Policy::new(2, 3, 4, TieBreak::GrantPrecedence),
                },
                vec![head],
            ),
            r#"{"op":{"PolicyChange":{"policy":{"admission_quorum":2,"revocation_quorum":3,"policy_change_quorum":4,"tie_break":"GrantPrecedence"}}},"predecessors":["PuIFNG9wOqJhlKQm1melcySC1kZsohhul1oDks6LAqg="],"author":"iojj3XQJ8ZX9UtstPLpdcspnCb8dlBIb83SIAbQPb1w=","signature":"XWJvHk6qgQ7HONgcWNNKImE9g9a1XXdlrlVMQG+mtgp5gz3mZ7cR1UAbbm+NqgMM4rgqPPdSMUThJbBnGYr0Bg=="}"#,
        ));

        for (op, pinned) in &frames {
            let json = serde_json::to_string(op).expect("a governance operation serializes");
            assert_eq!(
                &json, pinned,
                "this frame's encoding changed, so a replica on this build and \
                 one on the previous build no longer understand each other"
            );
            let back: SignedGovOp =
                serde_json::from_str(pinned).expect("the pinned literal still decodes");
            assert_eq!(&back, op);
            assert_eq!(
                back.hash(),
                op.hash(),
                "the identity did not survive the wire"
            );
            #[cfg(not(feature = "crypto"))]
            assert!(
                !pinned.contains("\"signature\""),
                "a lite frame grew the field the subtraction exists to drop"
            );
        }

        // The refusal half of the lite codec: a frame carrying a signature —
        // any signature, over any bytes — is an error at the parse, never a
        // value with its evidence silently discarded.
        #[cfg(not(feature = "crypto"))]
        {
            let smuggled =
                frames[3]
                    .1
                    .replacen(",\"author\":", ",\"signature\":\"AAAA\",\"author\":", 1);
            assert_ne!(smuggled, frames[3].1, "the fixture has to carry the field");
            assert!(
                serde_json::from_str::<SignedGovOp>(&smuggled).is_err(),
                "a signed governance frame was accepted by a lite node that \
                 cannot check it — the silent cross-mode interoperation L-A6 \
                 forbids"
            );
        }
    }
}
