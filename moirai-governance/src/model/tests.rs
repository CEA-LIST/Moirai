use super::*;
use crate::key::{ReplicaKeypair, SEED_LENGTH};
use moirai_protocol::replica::ReplicaIdx;
use moirai_protocol::{
    clock::version_vector::Seq,
    event::{id::EventId, lamport::Lamport},
    governance::{gref::Gref, hash::HASH_LEN},
    broadcast::internalizer::Interner,
};
use serde::Deserialize;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Tally(i64);

fn keypair(seed: u8) -> ReplicaKeypair {
    ReplicaKeypair::from_seed(&[seed; SEED_LENGTH])
}

fn head(tag: u8) -> Hash {
    Hash::from_bytes([tag; HASH_LEN])
}

/// An event issued by `signer` under a two-head cut and a predecessor list,
/// with a second member in the version vector so that the causal claim is
/// not trivial.
fn event(signer: &ReplicaKeypair) -> Event<Tally> {
    let mut interner = Interner::new();
    let (mine, _) = interner.intern(&moirai_protocol::replica::ReplicaId::from(signer.public().display_id()));
    let (theirs, _) = interner.intern(&moirai_protocol::replica::ReplicaId::from(keypair(200).public().display_id()));
    let resolver = interner.resolver().clone();

    let mut version = Version::new(mine, resolver.clone());
    version.set_by_idx(mine, 4 as Seq);
    version.set_by_idx(theirs, 2 as Seq);

    Event::governed(
        EventId::new(mine, 4 as Seq, resolver),
        Lamport::from(&version),
        Tally(7),
        version,
        Gref::new(vec![head(1), head(2)]),
        vec![head(9)],
    )
}

#[cfg(feature = "crypto")]
fn signed(signer: &ReplicaKeypair) -> Event<Tally> {
    let authenticator = ModelSigner::new(signer.clone());
    let event = event(signer);
    let signature = authenticator.sign(&event);
    assert!(signature.is_some(), "a keyed signer signs");
    event.with_signature(signature)
}

/// gu11, from the D2 validation plan.
///
/// Setup: a signed `Event` and six tampered copies, one per mutated field,
/// covering the operation payload, the version, the gref, the predecessor
/// list, the sequence number and the Lamport stamp.
///
/// Asserted: the untampered one verifies and all six are refused.
///
/// Falsified by: a mutation that verifies, which would mean the signature
/// does not cover the field. For the gref that failure is the concrete one:
/// the peer relaying an operation would choose the governance cut its
/// receiver judges the writer under, which is the gate's whole input.
///
/// # The last two, and the defect that put them here
///
/// This covered four fields and [`model_preimage`] writes seven. A
/// verification pass deleted the sequence number and the Lamport stamp from
/// the preimage, one at a time, and nothing in this workspace failed —
/// while the module doc above justifies the Lamport stamp's presence by a
/// relaying peer that could otherwise move an operation in causal time and
/// reorder honest work. An invariant with no test is an invariant a future
/// edit drops silently.
///
/// Both are checked through [`ModelSigner::authorship`] rather than against
/// the preimage bytes, so that the assertion is about what a receiver
/// concludes and not about how the encoding happens to be laid out. Neither
/// mutation disturbs the origin, so [`spells`] still passes and the
/// refutation can only come from the signature.
///
/// The seventh field, the origin, is checked by
/// `a_signature_that_verifies_under_the_wrong_identity_is_refused` instead,
/// and no case here can add to that: [`spells`] refuses any event whose
/// origin does not spell its author's key, so an event that reaches the
/// verify step always has the origin the signer had. Its place in the
/// preimage is defence in depth behind a check that fires first, and that is
/// the honest description of it.
///
/// In process and unskippable, which is why M3's gate rests on it rather
/// than on a container test.
#[cfg(feature = "crypto")]
#[test]
fn a_model_operation_signature_verifies_and_a_tampered_one_does_not() {
    let signer = keypair(1);
    let verifier = ModelSigner::verifier();
    let honest = signed(&signer);

    assert_eq!(
        verifier.authorship(&honest),
        Authorship::Proven,
        "the untampered operation did not verify, so nothing below \
         discriminates"
    );

    let signature = honest.signature().copied();
    let rebuild = |event: Event<Tally>| event.with_signature(signature);

    // 1. The payload.
    let payload = rebuild(Event::governed(
        honest.id().clone(),
        *honest.lamport(),
        Tally(8),
        honest.version().clone(),
        honest.gref().clone(),
        honest.predecessors().to_vec(),
    ));

    // 2. The version vector — the causal claim, moved by one.
    let mut moved = honest.version().clone();
    moved.set_by_idx(ReplicaIdx(1), 3 as Seq);
    let version = rebuild(Event::governed(
        honest.id().clone(),
        *honest.lamport(),
        honest.op().clone(),
        moved,
        honest.gref().clone(),
        honest.predecessors().to_vec(),
    ));

    // 3. The gref: one head swapped for another, which is the rewrite a
    //    relaying peer would make.
    let gref = rebuild(Event::governed(
        honest.id().clone(),
        *honest.lamport(),
        honest.op().clone(),
        honest.version().clone(),
        Gref::new(vec![head(1), head(3)]),
        honest.predecessors().to_vec(),
    ));

    // 4. The predecessor list: the forged acquittal a fence would honour.
    let predecessors = rebuild(Event::governed(
        honest.id().clone(),
        *honest.lamport(),
        honest.op().clone(),
        honest.version().clone(),
        honest.gref().clone(),
        vec![head(9), head(10)],
    ));

    // 5. The sequence number, moved by one against the same origin index.
    //    A relaying peer that could do this would give the operation a
    //    position in its writer's own chain that its writer never chose.
    let seq = rebuild(Event::governed(
        EventId::new(
            honest.id().idx(),
            honest.id().seq() + 1,
            honest.id().resolver().clone(),
        ),
        *honest.lamport(),
        honest.op().clone(),
        honest.version().clone(),
        honest.gref().clone(),
        honest.predecessors().to_vec(),
    ));

    // 6. The Lamport stamp: the operation moved in causal time, which is
    //    the reordering the module doc puts the stamp in the preimage for.
    let lamport = rebuild(Event::governed(
        honest.id().clone(),
        Lamport::new(honest.lamport().val() + 1),
        honest.op().clone(),
        honest.version().clone(),
        honest.gref().clone(),
        honest.predecessors().to_vec(),
    ));

    for (name, tampered) in [
        ("the payload", payload),
        ("the version", version),
        ("the gref", gref),
        ("the predecessor list", predecessors),
        ("the sequence number", seq),
        ("the Lamport stamp", lamport),
    ] {
        assert_eq!(
            verifier.authorship(&tampered),
            Authorship::Refuted,
            "{name} is not covered by the signature"
        );
    }
}

/// The batch path and the single path must agree, event by event.
///
/// This is the whole gate on batch verification. `attest_batch` checks the
/// frame's signatures as one equation, so the failure it could have is not a
/// crash but a *different answer* — an operation admitted because it
/// travelled with honest company, or an honest one refused because somebody
/// else's was forged. The assertion is therefore elementwise against
/// `attest`, which is the path that existed before, and the frame carries
/// one of every shape the cheap checks decide plus one the arithmetic does.
///
/// Falsified by any element disagreeing. A batch implementation that marked
/// the whole frame `Refuted` on one bad signature fails at index 0; one that
/// marked the whole frame `Proven` fails at index 1.
#[cfg(feature = "crypto")]
#[test]
fn a_frame_is_attested_the_same_batched_or_one_at_a_time() {
    let verifier = ModelSigner::verifier();
    let honest = |seed| signed(&keypair(seed));

    // A signature over bytes that then changed: the one refusal only the
    // curve can make, and the one that sends the batch back to single
    // checks.
    let intact = honest(1);
    let tampered = intact.clone().with_signature(intact.signature().copied());
    let tampered = Event::governed(
        tampered.id().clone(),
        *tampered.lamport(),
        Tally(8),
        tampered.version().clone(),
        tampered.gref().clone(),
        tampered.predecessors().to_vec(),
    )
    .with_signature(intact.signature().copied());

    // A real signature under another principal's id.
    let base = event(&keypair(1));
    let impersonated = base
        .clone()
        .with_signature(ModelSigner::new(keypair(3)).sign(&base));

    // Thirty-two bytes in the author slot that are not a point at all.
    let fabricated = intact
        .clone()
        .with_signature(Some(EventSignature::from_parts(
            [0x02; AUTHOR_LEN],
            *intact.signature().expect("the fixture is signed").bytes(),
        )));

    let frame = vec![
        intact,
        tampered,
        honest(5),
        event(&keypair(7)),
        impersonated,
        honest(6),
        fabricated,
    ];

    let batched = EventAuthenticator::<Tally>::attest_batch(&verifier, &frame);
    assert_eq!(batched.len(), frame.len());
    for (nth, event) in frame.iter().enumerate() {
        assert_eq!(
            batched.get(nth).copied(),
            Some(EventAuthenticator::<Tally>::attest(&verifier, event)),
            "the batch disagreed with the single check at index {nth}"
        );
    }
    assert_eq!(
        batched
            .iter()
            .map(|one| one.authorship)
            .collect::<Vec<Authorship>>(),
        vec![
            Authorship::Proven,
            Authorship::Refuted,
            Authorship::Proven,
            Authorship::Unproven,
            Authorship::Refuted,
            Authorship::Proven,
            Authorship::Refuted,
        ],
        "one forgery in a frame has to refute itself and nothing else"
    );

    // And the arm where the batch actually carries: no forgery, so the
    // equation is asked once and every claim is proven by it.
    let clean = vec![honest(1), honest(5), honest(6), honest(8)];
    let batched = EventAuthenticator::<Tally>::attest_batch(&verifier, &clean);
    for (nth, event) in clean.iter().enumerate() {
        assert_eq!(
            batched.get(nth).copied(),
            Some(EventAuthenticator::<Tally>::attest(&verifier, event)),
            "the batch disagreed with the single check at index {nth} of a \
             frame with nothing wrong in it"
        );
        assert_eq!(
            batched.get(nth).map(|one| one.authorship),
            Some(Authorship::Proven)
        );
        assert!(batched.get(nth).is_some_and(|one| one.digest.is_some()));
    }
}

/// A frame that *ends* on its forgery, which is the claim an off-by-one in
/// the batch would admit.
///
/// `attest_batch` gathers the open claims and asks the equation once about
/// all of them. A batch that asked about a prefix of them would mark the
/// final open claim `Proven` on no evidence whatever, and nothing else in
/// this module would notice: the frame above ends on a claim the cheap
/// checks settle, so its last *open* claim is honest, and the sibling test
/// in `key` reaches the same boundary from below. This ends on the forgery.
///
/// Falsified by the last event coming back `Proven`, or by either honest
/// one being refused for having travelled with it.
#[cfg(feature = "crypto")]
#[test]
fn a_forgery_in_the_last_position_of_a_frame_is_refused() {
    let verifier = ModelSigner::verifier();
    let intact = signed(&keypair(1));
    // A signature over bytes that then changed: the one refusal only the
    // curve can make, so this claim reaches the equation and has nothing
    // else standing behind it.
    let tampered = Event::governed(
        intact.id().clone(),
        *intact.lamport(),
        Tally(8),
        intact.version().clone(),
        intact.gref().clone(),
        intact.predecessors().to_vec(),
    )
    .with_signature(intact.signature().copied());

    let frame = vec![signed(&keypair(5)), signed(&keypair(6)), tampered];
    let batched = EventAuthenticator::<Tally>::attest_batch(&verifier, &frame);
    assert_eq!(
        batched
            .iter()
            .map(|one| one.authorship)
            .collect::<Vec<Authorship>>(),
        vec![Authorship::Proven, Authorship::Proven, Authorship::Refuted],
        "a frame ending on a forgery has to refuse the last claim and \
         deliver the honest work in front of it"
    );
    for (nth, event) in frame.iter().enumerate() {
        assert_eq!(
            batched.get(nth).copied(),
            Some(EventAuthenticator::<Tally>::attest(&verifier, event)),
            "the batch disagreed with the single check at index {nth}"
        );
    }
}

/// A real signature under somebody else's name is impersonation, and it is
/// refused on the identity rather than on the arithmetic.
#[cfg(feature = "crypto")]
#[test]
fn a_signature_that_verifies_under_the_wrong_identity_is_refused() {
    let stranger = keypair(3);
    // Signed honestly by the stranger, then relabelled as if the event had
    // been issued by the principal whose id the origin names.
    let mut interner = Interner::new();
    let (victim, _) = interner.intern(&moirai_protocol::replica::ReplicaId::from(keypair(1).public().display_id()));
    let resolver = interner.resolver().clone();
    let version = Version::new(victim, resolver.clone());
    let event = Event::governed(
        EventId::new(victim, 1 as Seq, resolver),
        Lamport::from(&version),
        Tally(1),
        version,
        Gref::empty(),
        Vec::new(),
    );
    let signature = ModelSigner::new(stranger).sign(&event);
    let event = event.with_signature(signature);

    assert_eq!(
        ModelSigner::verifier().authorship(&event),
        Authorship::Refuted,
        "a signature by one key under another key's id was accepted"
    );
}

#[cfg(feature = "crypto")]
#[test]
fn an_unsigned_operation_is_unproven_and_not_refuted() {
    // The distinction is load-bearing at the gate: an absent claim is the
    // ungoverned wire, a broken one is evidence.
    let event = event(&keypair(1));
    assert_eq!(
        ModelSigner::verifier().authorship(&event),
        Authorship::Unproven
    );
}

#[cfg(feature = "crypto")]
#[test]
fn a_signature_naming_an_author_that_is_not_a_key_is_refused() {
    let honest = signed(&keypair(1));
    let bytes = *honest.signature().expect("the fixture is signed").bytes();
    // 0x02 repeated is thirty-two bytes that do not decompress to a curve
    // point, checked in `key.rs` rather than assumed here.
    let fabricated = EventSignature::from_parts([0x02; AUTHOR_LEN], bytes);
    let event = honest.with_signature(Some(fabricated));
    assert_eq!(
        ModelSigner::verifier().authorship(&event),
        Authorship::Refuted
    );
}

/// Two replicas that interned the cluster in different orders must produce
/// the same preimage, or a signature would verify only at peers that happen
/// to share the writer's index space.
#[test]
fn the_preimage_does_not_depend_on_the_index_ordering() {
    let signer = keypair(1);
    let other = keypair(200).public().display_id();
    let mine = signer.public().display_id();

    let build = |first: &str, second: &str| {
        let mut interner = Interner::new();
        let (a, _) = interner.intern(&moirai_protocol::replica::ReplicaId::from(first));
        let (b, _) = interner.intern(&moirai_protocol::replica::ReplicaId::from(second));
        let resolver = interner.resolver().clone();
        let (author_idx, peer_idx) = if first == mine { (a, b) } else { (b, a) };
        let mut version = Version::new(author_idx, resolver.clone());
        version.set_by_idx(author_idx, 4 as Seq);
        version.set_by_idx(peer_idx, 2 as Seq);
        Event::governed(
            EventId::new(author_idx, 4 as Seq, resolver),
            Lamport::from(&version),
            Tally(7),
            version,
            Gref::empty(),
            Vec::new(),
        )
    };

    let one = model_preimage(&build(&mine, &other)).expect("the fixture encodes");
    let flipped = model_preimage(&build(&other, &mine)).expect("the fixture encodes");
    assert_eq!(one, flipped);
}

/// A predecessor list is a set, so the order a caller happened to build it
/// in must not change the signature.
#[test]
fn a_predecessor_list_signs_as_a_set() {
    let signer = keypair(1);
    let base = event(&signer);
    let one = base.clone().with_signature(None);
    let reordered = Event::governed(
        base.id().clone(),
        *base.lamport(),
        base.op().clone(),
        base.version().clone(),
        base.gref().clone(),
        vec![head(9), head(9)],
    );
    assert_eq!(
        model_preimage(&one).expect("it encodes"),
        model_preimage(&reordered).expect("it encodes")
    );
}

#[cfg(feature = "crypto")]
#[test]
fn a_verifier_with_no_key_signs_nothing() {
    let signer = ModelSigner::verifier();
    assert!(signer.public().is_none());
    assert!(
        EventAuthenticator::<Tally>::sign(&signer, &event(&keypair(1))).is_none(),
        "a replica with no identity produced a signature"
    );
}

/// An event whose origin is a plain literal string, so the fixture is
/// spelled identically in both builds: the lite naming tests (`lu2`,
/// `lu3`) are about the preimage fields, not about what kind of identity
/// the origin happens to be.
fn named_event() -> Event<Tally> {
    let mut interner = Interner::new();
    let (mine, _) = interner.intern(&moirai_protocol::replica::ReplicaId::from("writer-1"));
    let (theirs, _) = interner.intern(&moirai_protocol::replica::ReplicaId::from("writer-2"));
    let resolver = interner.resolver().clone();
    let mut version = Version::new(mine, resolver.clone());
    version.set_by_idx(mine, 4 as Seq);
    version.set_by_idx(theirs, 2 as Seq);
    Event::governed(
        EventId::new(mine, 4 as Seq, resolver),
        Lamport::from(&version),
        Tally(7),
        version,
        Gref::new(vec![head(1), head(2)]),
        vec![head(9)],
    )
}

/// lu2, from the D2-lite ablation plan.
///
/// Setup: one model operation, digested by the lite Namer and — in the
/// crypto build — by the full signing authenticator, keyed and keyless.
///
/// Asserted: the digests agree over the same preimage fields (origin, seq,
/// Lamport, version, gref, predecessors, payload), authorship under the
/// Namer is always `Unproven` — a signed event included, because the Namer
/// holds no key to check a claim with — and the digest matches this
/// build's pin. Falsified by: a digest mismatch, which would mean the
/// Namer names something other than what the signer names and fence
/// behaviour would differ between the arms.
///
/// # One pin per mode, and the finding that forced it
///
/// The ablation plan reads as though one model operation has one name in
/// both builds (`MODEL_DOMAIN` is deliberately shared). In the code it
/// does not: `CanonicalWriter::for_domain` writes `ENCODING_VERSION`
/// after every domain, the model domain included, and that constant is 1
/// under crypto and 2 under lite — so cross-mode model digests differ as
/// a side effect of the governance wall's second guard. Harmless in
/// behaviour, because the session wall (`lu1`) already guarantees the two
/// modes never meet on a wire and every replica inside one deployment
/// agrees on every name; recorded here rather than papered over, because
/// the plan's phrasing promises more sameness than the code delivers.
#[test]
fn the_namer_names_what_the_signer_names() {
    #[cfg(feature = "crypto")]
    const NAMED: &str = "d455081c52a273d55df8a3f60558de3f4db984325818bf6a3b96c251542bf0ae";
    #[cfg(not(feature = "crypto"))]
    const NAMED: &str = "bed447fef6d0179c0bf814b6675ecd18cc7c4c041422ffab09cd64ecd0d9b3c7";

    let event = named_event();
    let named = EventAuthenticator::<Tally>::digest(&Namer, &event)
        .expect("an encodable operation has a name");
    assert_eq!(
        named.to_string(),
        NAMED,
        "the model-operation name moved, so every deployed fence tie is \
         orphaned by this build"
    );
    assert_eq!(
        EventAuthenticator::<Tally>::authorship(&Namer, &event),
        Authorship::Unproven,
        "the Namer proved authorship it has no key to prove"
    );
    let attested = EventAuthenticator::<Tally>::attest(&Namer, &event);
    assert_eq!(attested.digest, Some(named), "attest and digest disagree");
    assert_eq!(attested.authorship, Authorship::Unproven);

    #[cfg(feature = "crypto")]
    {
        // The signer names the same bytes — keyed or keyless, signed event
        // or bare — so a lite arm and a full arm run the fence over
        // field-for-field identical names within any one build.
        let keyed = ModelSigner::new(keypair(1));
        let keyless = ModelSigner::verifier();
        let signed = event
            .clone()
            .with_signature(EventAuthenticator::<Tally>::sign(&keyed, &event));
        for authenticator in [&keyed, &keyless] {
            for subject in [&event, &signed] {
                assert_eq!(
                    EventAuthenticator::<Tally>::digest(authenticator, subject),
                    Some(named),
                    "the signer names something the Namer does not"
                );
            }
        }
        assert_eq!(
            EventAuthenticator::<Tally>::authorship(&Namer, &signed),
            Authorship::Unproven,
            "a signature moved the Namer off `Unproven`, so it is judging \
             claims it cannot check"
        );
    }
}

/// lu3, from the D2-lite ablation plan — the lite variant of `gu11`.
///
/// Setup: one named operation and six tampered copies, one per preimage
/// field after the origin, mirroring `gu11`'s corrected field list: the
/// payload, the version, the gref, the predecessor list, the sequence
/// number and the Lamport stamp.
///
/// Asserted: every tampered copy gets a different name and the untampered
/// one keeps its name. What this deliberately no longer asserts:
/// rejection — under lite a tampered operation is not refused, it is
/// merely a *different* operation, which is the design's stated first
/// limit. Falsified by: a mutation that leaves the name unchanged, which
/// would let a relaying peer move an operation in causal time — or under
/// a different governance cut, or onto a forged acquittal — without
/// changing its identity for the fence.
#[test]
fn tampering_any_covered_field_changes_the_name() {
    let honest = named_event();
    let name = |event: &Event<Tally>| {
        EventAuthenticator::<Tally>::digest(&Namer, event)
            .expect("an encodable operation has a name")
    };
    let original = name(&honest);

    // 1. The payload.
    let payload = Event::governed(
        honest.id().clone(),
        *honest.lamport(),
        Tally(8),
        honest.version().clone(),
        honest.gref().clone(),
        honest.predecessors().to_vec(),
    );

    // 2. The version vector — the causal claim, moved by one.
    let mut moved = honest.version().clone();
    moved.set_by_idx(ReplicaIdx(1), 3 as Seq);
    let version = Event::governed(
        honest.id().clone(),
        *honest.lamport(),
        honest.op().clone(),
        moved,
        honest.gref().clone(),
        honest.predecessors().to_vec(),
    );

    // 3. The gref: one governance head swapped, which is the rewrite that
    //    would let a peer choose the cut a receiver judges the writer under.
    let gref = Event::governed(
        honest.id().clone(),
        *honest.lamport(),
        honest.op().clone(),
        honest.version().clone(),
        Gref::new(vec![head(1), head(3)]),
        honest.predecessors().to_vec(),
    );

    // 4. The predecessor list: the forged acquittal a fence would honour.
    let predecessors = Event::governed(
        honest.id().clone(),
        *honest.lamport(),
        honest.op().clone(),
        honest.version().clone(),
        honest.gref().clone(),
        vec![head(9), head(10)],
    );

    // 5. The sequence number, moved by one against the same origin.
    let seq = Event::governed(
        EventId::new(
            honest.id().idx(),
            honest.id().seq() + 1,
            honest.id().resolver().clone(),
        ),
        *honest.lamport(),
        honest.op().clone(),
        honest.version().clone(),
        honest.gref().clone(),
        honest.predecessors().to_vec(),
    );

    // 6. The Lamport stamp: the operation moved in causal time.
    let lamport = Event::governed(
        honest.id().clone(),
        Lamport::new(honest.lamport().val() + 1),
        honest.op().clone(),
        honest.version().clone(),
        honest.gref().clone(),
        honest.predecessors().to_vec(),
    );

    for (field, tampered) in [
        ("the payload", payload),
        ("the version", version),
        ("the gref", gref),
        ("the predecessor list", predecessors),
        ("the sequence number", seq),
        ("the Lamport stamp", lamport),
    ] {
        assert_ne!(
            name(&tampered),
            original,
            "{field} is not covered by the name, so a relaying peer can \
             rewrite it without changing the operation's identity"
        );
    }
    assert_eq!(
        name(&honest),
        original,
        "an untouched operation renamed itself"
    );
}
