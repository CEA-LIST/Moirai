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
        not(feature = "crypto"),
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
    #[cfg(feature = "crypto")]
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
    #[cfg(feature = "crypto")]
    const FOREIGN_SESSION_B64: &str = "+Zjwj1WHq/sqH2UXlTrN0P3DNMX9PKcG32XwJ1Czdys=";
    #[cfg(not(feature = "crypto"))]
    const FOREIGN_SESSION_B64: &str = "PuIFNG9wOqJhlKQm1melcySC1kZsohhul1oDks6LAqg=";

    assert!(
        !SIGNED_DOMAIN.starts_with(LITE_DOMAIN) && !LITE_DOMAIN.starts_with(SIGNED_DOMAIN),
        "one domain prefixes the other, so a preimage under one could be \
         read as a preimage under the other"
    );
    #[cfg(feature = "crypto")]
    assert_eq!(
        crate::encoding::DOMAIN,
        SIGNED_DOMAIN,
        "the signed domain moved"
    );
    #[cfg(not(feature = "crypto"))]
    assert_eq!(
        crate::encoding::DOMAIN,
        LITE_DOMAIN,
        "the lite domain moved"
    );

    // This mode's founder, carrying the shared display identity.
    #[cfg(feature = "crypto")]
    let founder = {
        let signer = keypair(1);
        assert_eq!(
            signer.public().display_id(),
            FOUNDER_ID,
            "the fixture no longer names the identity the pins were derived from"
        );
        signer.public()
    };
    #[cfg(not(feature = "crypto"))]
    let founder = crate::principal::Principal::from_display_id(FOUNDER_ID)
        .expect("a non-empty display id is a lite principal");

    #[cfg(feature = "crypto")]
    let genesis = GenesisCertificate::create(&keypair(1), "cea-crdt", Policy::default());
    #[cfg(not(feature = "crypto"))]
    let genesis =
        GenesisCertificate::create_unsigned(founder.clone(), "cea-crdt", Policy::default());

    #[cfg(feature = "crypto")]
    let (own_session, foreign_session) = (SIGNED_SESSION_ID, LITE_SESSION_ID);
    #[cfg(not(feature = "crypto"))]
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
    #[cfg(feature = "crypto")]
    let revoke = SignedGovOp::sign(op, Vec::new(), &keypair(1));
    #[cfg(not(feature = "crypto"))]
    let revoke = SignedGovOp::from_parts_unsigned(op, Vec::new(), founder);

    #[cfg(feature = "crypto")]
    let (own_revoke, foreign_revoke) = (SIGNED_REVOKE_HASH, LITE_REVOKE_HASH);
    #[cfg(not(feature = "crypto"))]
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
    let resolution = dag.resolve(&moirai_protocol::governance::gref::Gref::new(vec![
        foreign_hash,
    ]));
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
