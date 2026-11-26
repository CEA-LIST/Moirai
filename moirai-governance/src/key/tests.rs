use super::*;
use base64::Engine as _;

#[test]
fn a_seed_determines_the_identity() {
    let one = ReplicaKeypair::from_seed(&[7u8; SEED_LENGTH]);
    let same = ReplicaKeypair::from_seed(&[7u8; SEED_LENGTH]);
    let other = ReplicaKeypair::from_seed(&[8u8; SEED_LENGTH]);
    assert_eq!(one.public(), same.public());
    assert_ne!(one.public(), other.public());
}

/// A seed phrase names one identity, and two phrases name two.
///
/// The rule whatever mints a cluster's admissions depends on: it derives a
/// member's public half from the word that member's process will be handed,
/// so a phrase that produced a different key in the two places would admit
/// principals that never arrive.
#[test]
fn a_seed_phrase_names_one_identity() {
    assert_eq!(
        ReplicaKeypair::from_phrase("replica-a").public(),
        ReplicaKeypair::from_seed(&derive_seed(b"replica-a")).public()
    );
    assert_ne!(
        ReplicaKeypair::from_phrase("replica-a").public(),
        ReplicaKeypair::from_phrase("replica-b").public()
    );
}

/// An empty `MOIRAI_GOV_SEED` asks for nothing, and asking for nothing is
/// not asking for the empty string's key.
///
/// Falsified by: two replicas started with an empty seed sharing one
/// identity. Compose and Kubernetes both pass an unset variable through as
/// `FOO=""`, so a rig that forwarded the seed without setting it would hand
/// every replica in the cluster the same principal — and the cluster would
/// converge anyway, which is what makes this a defect no other test finds.
#[test]
fn an_empty_seed_is_not_a_seed() {
    let empty = ReplicaKeypair::from_phrase_or_generate(Some(""))
        .expect("the OS provides entropy")
        .public();
    let unset = ReplicaKeypair::from_phrase_or_generate(None)
        .expect("the OS provides entropy")
        .public();
    assert_ne!(empty, unset, "an empty seed was treated as a seed");
    assert_ne!(
        empty,
        ReplicaKeypair::from_phrase("").public(),
        "an empty seed produced the empty string's key"
    );
    assert_eq!(
        ReplicaKeypair::from_phrase_or_generate(Some("replica-a"))
            .expect("a phrase needs no entropy")
            .public(),
        ReplicaKeypair::from_phrase("replica-a").public()
    );
}

#[test]
fn a_generated_identity_is_not_the_previous_one() {
    let one = ReplicaKeypair::generate().expect("the OS provides entropy");
    let other = ReplicaKeypair::generate().expect("the OS provides entropy");
    assert_ne!(one.public(), other.public());
}

#[test]
fn a_signature_verifies_only_under_its_own_key_and_its_own_message() {
    let signer = ReplicaKeypair::from_seed(&[1u8; SEED_LENGTH]);
    let stranger = ReplicaKeypair::from_seed(&[2u8; SEED_LENGTH]);
    let signature = signer.sign(b"approve(d)");

    assert!(signer.public().verify(b"approve(d)", &signature));
    assert!(!signer.public().verify(b"revoke(d)", &signature));
    assert!(!stranger.public().verify(b"approve(d)", &signature));
}

/// A batch answers about the batch, and it answers the same way the
/// single-signature path does about each of its members.
#[test]
fn a_batch_agrees_with_the_single_check_it_replaces() {
    let signers: Vec<ReplicaKeypair> = (1..=4)
        .map(|seed| ReplicaKeypair::from_seed(&[seed as u8; SEED_LENGTH]))
        .collect();
    let messages: Vec<Vec<u8>> = (0..4).map(|n| vec![n as u8; 512]).collect();
    let refs: Vec<&[u8]> = messages.iter().map(Vec::as_slice).collect();
    let keys: Vec<PublicKey> = signers.iter().map(ReplicaKeypair::public).collect();
    let mut signatures: Vec<Signature> = signers
        .iter()
        .zip(&messages)
        .map(|(signer, message)| signer.sign(message))
        .collect();

    assert!(verify_batch(&refs, &signatures, &keys));
    assert!(
        keys.iter()
            .zip(&refs)
            .zip(&signatures)
            .all(|((key, message), signature)| key.verify(message, signature))
    );

    // One signature moved onto its neighbour's message. The batch is a
    // single answer, so it goes false; the per-claim answers stay true
    // except for the one that was moved.
    signatures[2] = signers[2].sign(b"something else entirely");
    assert!(
        !verify_batch(&refs, &signatures, &keys),
        "a batch containing an invalid signature was accepted"
    );
    for (nth, ((key, message), signature)) in
        keys.iter().zip(&refs).zip(&signatures).enumerate()
    {
        assert_eq!(
            key.verify(message, signature),
            nth != 2,
            "claim {nth} was decided by the batch rather than on its own"
        );
    }

    // Mismatched lengths are a caller error and are refused rather than
    // silently checking a prefix.
    assert!(!verify_batch(&refs[..2], &signatures, &keys));
}

/// A forgery is refused wherever it sits in the batch, first or last.
///
/// The equation is one sum over every claim, so the failure this shape of
/// code has is an off-by-one in the range it sums: a batch that asked about
/// `[..n - 1]` would answer correctly about every forgery except one in the
/// final position, and would answer correctly about every honest batch as
/// well. `a_batch_agrees_with_the_single_check_it_replaces` puts its forgery
/// at index 2 of 4 and cannot see that. This sweeps the position instead of
/// picking one, so no single index can be the one that is not asked about.
///
/// Falsified by any width and position at which a batch carrying a forged
/// claim is accepted.
#[test]
fn a_forgery_is_refused_at_every_position_in_the_batch() {
    for width in 1..=5u8 {
        let signers: Vec<ReplicaKeypair> = (1..=width)
            .map(|seed| ReplicaKeypair::from_seed(&[seed; SEED_LENGTH]))
            .collect();
        let messages: Vec<Vec<u8>> = (0..width).map(|n| vec![n; 512]).collect();
        let refs: Vec<&[u8]> = messages.iter().map(Vec::as_slice).collect();
        let keys: Vec<PublicKey> = signers.iter().map(ReplicaKeypair::public).collect();
        let honest: Vec<Signature> = signers
            .iter()
            .zip(&messages)
            .map(|(signer, message)| signer.sign(message))
            .collect();
        assert!(
            verify_batch(&refs, &honest, &keys),
            "the honest batch of {width} was refused, so the sweep below \
             would pass for the wrong reason"
        );

        for at in 0..usize::from(width) {
            let mut signatures = honest.clone();
            // The right author over the wrong bytes: the one refusal only
            // the equation can make, so a batch that skipped this claim
            // would have no other check to fall back on.
            signatures[at] = signers[at].sign(b"bytes this claim does not carry");
            assert!(
                !verify_batch(&refs, &signatures, &keys),
                "a batch of {width} claims was accepted with the forgery at \
                 position {at}, so the equation is not being asked about \
                 every claim in it"
            );
        }
    }
}

/// The forgery the batch equation alone would accept.
///
/// With the identity point as the public key, `[h]A` is the identity for
/// every message, so `[s]B = R + [h]A` holds for *any* scalar `s` once `R`
/// is set to `[s]B`. That is a signature which verifies over every message
/// anybody ever sends, under a key that is not a key. `verify_strict`
/// refuses it on the small-order public key; the batch equation has no such
/// clause, so [`verify_batch`] has to carry it, and this is what says it
/// still does.
#[test]
fn a_small_order_key_forges_nothing_in_a_batch_either() {
    use curve25519_dalek::{constants::ED25519_BASEPOINT_TABLE, scalar::Scalar};

    // The compressed identity: y = 1, sign bit clear.
    let mut compressed = [0u8; PUBLIC_KEY_LENGTH];
    compressed[0] = 1;
    let weak = PublicKey::from_bytes(&compressed, "test")
        .expect("the identity point is a well-formed encoding");

    let scalar = Scalar::from(0x0BAD_C0FFEE_u64);
    let mut forged = [0u8; SIGNATURE_LENGTH];
    forged[..PUBLIC_KEY_LENGTH]
        .copy_from_slice((ED25519_BASEPOINT_TABLE * &scalar).compress().as_bytes());
    forged[PUBLIC_KEY_LENGTH..].copy_from_slice(scalar.as_bytes());
    let forged = Signature::from_bytes(&forged);

    assert!(
        !weak.verify(b"whatever it likes", &forged),
        "the single-signature path accepted a small-order key, so the \
         batch assertion below proves nothing"
    );
    assert!(
        !verify_batch(&[b"whatever it likes"], &[forged], &[weak]),
        "a batch accepted a signature that verifies under a key of small \
         order, which is exactly the claim one signature must not make \
         under two identities"
    );

    // And it does not launder itself by travelling with honest company.
    let signer = ReplicaKeypair::from_seed(&[9u8; SEED_LENGTH]);
    let honest = signer.sign(b"honest work");
    assert!(verify_batch(
        &[b"honest work"],
        &[honest],
        &[signer.public()]
    ));
    assert!(!verify_batch(
        &[b"honest work", b"whatever it likes"],
        &[honest, forged],
        &[signer.public(), weak]
    ));
}

/// The other clause the batch equation leaves out: a commitment of small
/// order.
///
/// Asserted against the predicate rather than through a forged batch,
/// because a signature whose commitment is small order *and* which solves
/// the verification equation under a real key would need that key's discrete
/// logarithm. The clause is unreachable from outside; the predicate is not,
/// and an edit that dropped it would pass every other test in this file.
#[test]
fn a_commitment_of_small_order_is_not_strict() {
    // The compressed identity again, this time in the commitment half.
    let mut bytes = [0u8; SIGNATURE_LENGTH];
    bytes[0] = 1;
    assert!(!Signature::from_bytes(&bytes).commits_strictly());

    // Thirty-two bytes that decompress to nothing at all.
    let mut bytes = [0u8; SIGNATURE_LENGTH];
    bytes[..PUBLIC_KEY_LENGTH].copy_from_slice(&[0x02; PUBLIC_KEY_LENGTH]);
    assert!(!Signature::from_bytes(&bytes).commits_strictly());

    let signer = ReplicaKeypair::from_seed(&[4u8; SEED_LENGTH]);
    assert!(signer.sign(b"honest work").commits_strictly());
}

#[test]
fn the_display_id_is_injective_where_a_prefix_would_not_be() {
    let key = ReplicaKeypair::from_seed(&[3u8; SEED_LENGTH]).public();
    // Full width, because the interner keys matrix-clock columns on it.
    assert_eq!(key.display_id().len(), PUBLIC_KEY_LENGTH * 2);
    assert_eq!(key.short().len(), 8);
    assert!(key.display_id().starts_with(&key.short()));
}

/// The mask on the stability denominator turns an interned replica id back
/// into a principal, so the display form has to be readable as well as
/// writable — and unreadable for every string that is not one, since a
/// bootstrap name reaching the fold as a principal would be an identity
/// nobody signed for.
#[test]
fn a_display_id_reads_back_as_the_identity_and_nothing_else_does() {
    let key = ReplicaKeypair::from_seed(&[6u8; SEED_LENGTH]).public();
    assert_eq!(PublicKey::from_display_id(&key.display_id()), Some(key));

    assert_eq!(PublicKey::from_display_id("replica-a"), None, "a name");
    assert_eq!(PublicKey::from_display_id(&key.short()), None, "too short");
    assert_eq!(
        PublicKey::from_display_id(&key.display_id().to_uppercase()),
        None,
        "the display form is lowercase, and one canonical spelling is what \
         stops two ids meaning one principal"
    );
    assert_eq!(
        PublicKey::from_display_id(&"02".repeat(PUBLIC_KEY_LENGTH)),
        None,
        "well-formed hexadecimal that is not a point on the curve"
    );
    assert_eq!(
        PublicKey::from_display_id(&"zz".repeat(PUBLIC_KEY_LENGTH)),
        None,
        "the right length and not hexadecimal"
    );
}

#[test]
fn a_public_key_round_trips_through_the_wire_and_a_fabricated_one_does_not() {
    let key = ReplicaKeypair::from_seed(&[11u8; SEED_LENGTH]).public();
    let json = serde_json::to_string(&key).expect("a key serializes");
    assert_eq!(
        json.len(),
        46,
        "44 base64 characters and two quotes: {json}"
    );
    assert_eq!(
        serde_json::from_str::<PublicKey>(&json).expect("and comes back"),
        key
    );

    // Refused on the way in rather than carried as a key that can never
    // verify: right width, well-formed base64, not on the curve.
    let off_curve = serde_json::to_string(
        &base64::engine::general_purpose::STANDARD.encode([0x02u8; PUBLIC_KEY_LENGTH]),
    )
    .expect("a string serializes");
    assert!(serde_json::from_str::<PublicKey>(&off_curve).is_err());
    assert!(serde_json::from_str::<PublicKey>("\"AAAA\"").is_err());
    assert!(serde_json::from_str::<PublicKey>("\"not base64\"").is_err());
}

#[test]
fn a_public_key_round_trips_through_its_bytes() {
    let key = ReplicaKeypair::from_seed(&[4u8; SEED_LENGTH]).public();
    let back = PublicKey::from_bytes(key.as_bytes(), "test").expect("a real key parses");
    assert_eq!(back, key);
}

#[test]
fn bytes_off_the_curve_are_refused_rather_than_adopted() {
    // Roughly half of all 32-byte strings decompress to a curve point and
    // half do not; 0x02 repeated is one that does not, checked rather than
    // assumed. Refusing here is what stops a fabricated principal from
    // being carried around as a key that can never verify anything.
    let refused = PublicKey::from_bytes(&[0x02u8; PUBLIC_KEY_LENGTH], "test");
    assert!(matches!(
        refused,
        Err(GovernanceError::MalformedPublicKey { .. })
    ));
    // And a real key is not refused, so the check above is discriminating.
    let real = ReplicaKeypair::from_seed(&[5u8; SEED_LENGTH]).public();
    assert!(PublicKey::from_bytes(real.as_bytes(), "test").is_ok());
}

#[test]
fn a_seeded_environment_value_is_reproducible() {
    let one = ReplicaKeypair::from_seed(&derive_seed(b"replica-a"));
    let same = ReplicaKeypair::from_seed(&derive_seed(b"replica-a"));
    let other = ReplicaKeypair::from_seed(&derive_seed(b"replica-b"));
    assert_eq!(one.public(), same.public());
    assert_ne!(one.public(), other.public());
}

#[test]
fn debug_never_prints_the_private_half() {
    let keypair = ReplicaKeypair::from_seed(&[9u8; SEED_LENGTH]);
    let printed = format!("{keypair:?}");
    // The seed is 0x09 repeated; its hexadecimal form must not appear.
    assert!(!printed.contains("0909"), "{printed}");
    assert!(printed.contains(&keypair.public().short()));
}
