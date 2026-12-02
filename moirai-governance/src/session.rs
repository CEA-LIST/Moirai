//! The cluster's name, which is its founding key material.

use std::fmt::{Debug, Display, Formatter, Result as FmtResult};

use crate::seam::hash::Hash;

#[cfg(any(feature = "gov-crypto", all(feature = "signing", not(test))))]
use crate::key::ReplicaKeypair;
#[cfg(not(feature = "gov-crypto"))]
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
pub struct SessionId(crate::seam::hash::Hash);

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
    #[cfg(any(feature = "gov-crypto", all(feature = "signing", not(test))))]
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
    #[cfg(not(feature = "gov-crypto"))]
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

/// The lite test suite's stand-in for `create`, so retained tests found their
/// clusters through one spelling in both modes. The "keypair" holds no key —
/// see `crate::key_lite` — only the principal a seed names.
#[cfg(all(test, not(feature = "gov-crypto")))]
impl GenesisCertificate {
    pub(crate) fn create(
        founder: &crate::key::ReplicaKeypair,
        label: &str,
        policy: Policy,
    ) -> Self {
        Self::create_unsigned(founder.public(), label, policy)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        dag::GovDag,
        key::{ReplicaKeypair, SEED_LENGTH},
        policy::{Credential, Role, TieBreak},
    };

    fn keypair(seed: u8) -> ReplicaKeypair {
        ReplicaKeypair::from_seed(&[seed; SEED_LENGTH])
    }

    /// gu8, from the D2 validation plan.
    ///
    /// The setup is a governance log with a genesis certificate, a session id
    /// derived from it, and then a divergent genesis claiming the same id.
    /// Asserted: the mismatch is refused, and the id is unchanged by every
    /// later suffix. Falsified by acceptance under a mismatched genesis.
    #[test]
    fn the_session_id_is_the_genesis_hash_and_nothing_else() {
        let founder = keypair(1);
        let genesis = GenesisCertificate::create(&founder, "cea-crdt", Policy::default());
        let derived = genesis.session_id();

        // The id *is* the genesis operation's hash. Nothing else contributed.
        assert_eq!(derived.as_hash(), genesis.signed().hash());
        // And it is reproducible from the same certificate, which is what lets
        // a joiner check an id it was handed rather than trust it.
        assert_eq!(
            GenesisCertificate::create(&founder, "cea-crdt", Policy::default()).session_id(),
            derived
        );

        // Every field of the certificate reaches the id: a divergent genesis is
        // a different cluster however small the divergence.
        let divergent_founder =
            GenesisCertificate::create(&keypair(2), "cea-crdt", Policy::default());
        let divergent_label = GenesisCertificate::create(&founder, "cea-crdt-b", Policy::default());
        let divergent_policy = GenesisCertificate::create(
            &founder,
            "cea-crdt",
            Policy::new(1, 1, 1, TieBreak::GrantPrecedence),
        );
        for divergent in [&divergent_founder, &divergent_label, &divergent_policy] {
            assert_ne!(divergent.session_id(), derived);
        }

        // A divergent genesis presented under the original's id is refused.
        // This is the assertion the whole test exists for: acceptance here is
        // the falsifier.
        let refused = GovDag::open(divergent_founder.clone(), &derived);
        assert!(
            matches!(refused, Err(GovernanceError::SessionIdMismatch { .. })),
            "a genesis that does not hash to the claimed id must be refused"
        );
        // The same certificate under its own id opens, so the refusal above is
        // the identity check and not a constructor that never succeeds.
        let divergent_id = divergent_founder.session_id();
        assert!(GovDag::open(divergent_founder, &divergent_id).is_ok());

        // The id is unchanged by every later suffix.
        let mut dag = GovDag::open(genesis, &derived).expect("the genesis opens under its own id");
        let initial_heads = dag.heads();
        let member = keypair(3);
        #[cfg_attr(
            not(feature = "gov-crypto"),
            expect(unused_mut, reason = "the lite build pushes no policy change")
        )]
        let mut suffix = vec![
            GovOp::Invite {
                invitee: member.public(),
                role: Role::Member,
                credential: Credential::Human,
            },
            GovOp::Approve {
                principal: member.public(),
                role: Role::Member,
                credential: Credential::Human,
            },
            GovOp::Revoke {
                principal: member.public(),
            },
        ];
        // The lite build has no policy operation; the suffix is one shorter.
        #[cfg(feature = "gov-crypto")]
        suffix.push(GovOp::PolicyChange {
            policy: Policy::new(2, 2, 2, TieBreak::DenyPrecedence),
        });
        let expected_operations = suffix.len() + 1;
        for op in suffix {
            let signed = SignedGovOp::sign(op, dag.heads().heads().to_vec(), &founder);
            dag.insert(signed).expect("a well-formed suffix appends");
            assert_eq!(
                dag.session_id(),
                &derived,
                "the session id moved when the log grew"
            );
        }

        // The suffix really landed: a test whose log never grew would assert
        // stability against nothing.
        assert_eq!(dag.operation_count(), expected_operations);
        assert_ne!(dag.heads(), initial_heads);
    }

    /// lu1, from the D2-lite ablation plan.
    ///
    /// Setup: byte-identical logical fields — one founder identity string, one
    /// label, one policy — hashed under each build's governance domain, with
    /// the other build's results pinned as literals so one binary can compare
    /// across a wall it can only see one side of.
    ///
    /// Asserted: the two domains cannot prefix one another, every derived
    /// governance hash differs across the modes, the two session ids differ,
    /// and a gref naming the other mode's genesis resolves to nothing in this
    /// mode's DAG. Falsified by: any cross-mode collision, which would let a
    /// mixed deployment silently interoperate — the failure the encoding-domain
    /// bump exists to make impossible. Discharges L-A6.
    ///
    /// The bump is deliberately scoped to the governance domain: the model
    /// preimage's `MODEL_DOMAIN` is shared by both builds, and `lu2` (in
    /// `model.rs`) is where the model-side names are pinned.
    #[test]
    fn a_lite_op_and_a_signed_op_never_share_a_hash_space() {
        // Both walls, spelled out, so that this test watches the constant the
        // build cannot see as well as the one it can.
        const SIGNED_DOMAIN: &[u8] = b"moirai/governance/v1\0";
        const LITE_DOMAIN: &[u8] = b"moirai/governance-lite/v1\0";
        // The founder's display identity, identical in both modes: under
        // crypto it is `keypair(1)`'s public key, and under lite the same
        // string adopted as a plain principal, so the only thing that differs
        // between the two preimages below is the mode itself.
        const FOUNDER_ID: &str = "8a88e3dd7409f195fd52db2d3cba5d72ca6709bf1d94121bf3748801b40f6f5c";
        // The four pinned hashes: what each mode derives from the identical
        // logical content above. Harvested from each build in turn; a pin
        // moving in its *own* mode is an encoding change (L-A7's subject on
        // the signed side), and a pin matching across modes is the collision
        // this test exists to refuse.
        const SIGNED_SESSION_ID: &str =
            "3ee205346f703aa26194a426d667a5732482d6466ca2186e975a0392ce8b02a8";
        const LITE_SESSION_ID: &str =
            "f998f08f5587abfb2a1f6517953acdd0fdc334c5fd3ca706df65f02750b3772b";
        const SIGNED_REVOKE_HASH: &str =
            "cf12fa224888d67f40eb1f3c459020f2a79d5d00fd8f82af81fb5b461000d413";
        const LITE_REVOKE_HASH: &str =
            "7fb78424c3726912f14ac20174781dd6fc0b9b52ada2c678f19691c10fd225d9";
        // The other mode's session id in its wire spelling, to build the
        // foreign gref from.
        #[cfg(feature = "gov-crypto")]
        const FOREIGN_SESSION_B64: &str = "+Zjwj1WHq/sqH2UXlTrN0P3DNMX9PKcG32XwJ1Czdys=";
        #[cfg(not(feature = "gov-crypto"))]
        const FOREIGN_SESSION_B64: &str = "PuIFNG9wOqJhlKQm1melcySC1kZsohhul1oDks6LAqg=";

        assert!(
            !SIGNED_DOMAIN.starts_with(LITE_DOMAIN) && !LITE_DOMAIN.starts_with(SIGNED_DOMAIN),
            "one domain prefixes the other, so a preimage under one could be \
             read as a preimage under the other"
        );
        #[cfg(feature = "gov-crypto")]
        assert_eq!(
            crate::encoding::DOMAIN,
            SIGNED_DOMAIN,
            "the signed domain moved"
        );
        #[cfg(not(feature = "gov-crypto"))]
        assert_eq!(
            crate::encoding::DOMAIN,
            LITE_DOMAIN,
            "the lite domain moved"
        );

        // This mode's founder, carrying the shared display identity.
        #[cfg(feature = "gov-crypto")]
        let founder = {
            let signer = keypair(1);
            assert_eq!(
                signer.public().display_id(),
                FOUNDER_ID,
                "the fixture no longer names the identity the pins were derived from"
            );
            signer.public()
        };
        #[cfg(not(feature = "gov-crypto"))]
        let founder = crate::principal::Principal::from_display_id(FOUNDER_ID)
            .expect("a non-empty display id is a lite principal");

        #[cfg(feature = "gov-crypto")]
        let genesis = GenesisCertificate::create(&keypair(1), "cea-crdt", Policy::default());
        #[cfg(not(feature = "gov-crypto"))]
        let genesis =
            GenesisCertificate::create_unsigned(founder.clone(), "cea-crdt", Policy::default());

        #[cfg(feature = "gov-crypto")]
        let (own_session, foreign_session) = (SIGNED_SESSION_ID, LITE_SESSION_ID);
        #[cfg(not(feature = "gov-crypto"))]
        let (own_session, foreign_session) = (LITE_SESSION_ID, SIGNED_SESSION_ID);
        assert_eq!(
            genesis.session_id().to_string(),
            own_session,
            "this mode's session id moved, so the pins no longer pin anything"
        );
        assert_ne!(
            genesis.session_id().to_string(),
            foreign_session,
            "one founding certificate produced one session id in both modes: a \
             lite node and a full node could silently join one session"
        );

        // An ordinary operation over the same identity, predecessors empty so
        // that the two preimages differ in nothing but the mode.
        let op = GovOp::Revoke {
            principal: founder.to_owned(),
        };
        #[cfg(feature = "gov-crypto")]
        let revoke = SignedGovOp::sign(op, Vec::new(), &keypair(1));
        #[cfg(not(feature = "gov-crypto"))]
        let revoke = SignedGovOp::from_parts_unsigned(op, Vec::new(), founder);

        #[cfg(feature = "gov-crypto")]
        let (own_revoke, foreign_revoke) = (SIGNED_REVOKE_HASH, LITE_REVOKE_HASH);
        #[cfg(not(feature = "gov-crypto"))]
        let (own_revoke, foreign_revoke) = (LITE_REVOKE_HASH, SIGNED_REVOKE_HASH);
        assert_eq!(
            revoke.hash().to_string(),
            own_revoke,
            "this mode's op hash moved"
        );
        assert_ne!(
            revoke.hash().to_string(),
            foreign_revoke,
            "a lite operation hashed equal to its signed counterpart"
        );

        // And the wall as a receiver meets it: a gref naming the other mode's
        // genesis resolves to nothing here — a fetch request for hashes this
        // mode can never hold, not a silent cross-mode resolution.
        let foreign_hash: Hash = serde_json::from_str(&format!("\"{FOREIGN_SESSION_B64}\""))
            .expect("a pinned hash literal decodes");
        let dag = GovDag::from_genesis(genesis);
        let resolution = dag.resolve(&crate::seam::gref::Gref::new(vec![foreign_hash]));
        assert!(
            !resolution.is_resolved(),
            "a gref from the other mode resolved against this mode's DAG"
        );
        assert_eq!(
            resolution.missing(),
            &[foreign_hash],
            "the foreign head must be reported as missing, not dropped"
        );
    }

    #[test]
    fn an_ordinary_operation_cannot_root_a_governance_log() {
        let founder = keypair(1);
        let signed = SignedGovOp::sign(
            GovOp::Revoke {
                principal: keypair(2).public(),
            },
            Vec::new(),
            &founder,
        );
        assert!(matches!(
            GenesisCertificate::from_signed(signed),
            Err(GovernanceError::MisplacedGenesis(_))
        ));
    }

    #[test]
    fn a_genesis_that_names_predecessors_is_not_a_root() {
        let founder = keypair(1);
        let signed = SignedGovOp::sign(
            GovOp::Genesis {
                founder: founder.public(),
                label: "cea-crdt".to_owned(),
                policy: Policy::default(),
            },
            vec![Hash::from_bytes([1u8; 32])],
            &founder,
        );
        assert!(matches!(
            GenesisCertificate::from_signed(signed),
            Err(GovernanceError::MisplacedGenesis(_))
        ));
    }
}
