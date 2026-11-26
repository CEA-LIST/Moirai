use super::*;
use crate::{
    key::{ReplicaKeypair, SEED_LENGTH},
    op::GovOp,
    policy::{Credential, Policy, Role},
};
use moirai_protocol::{
    clock::version_vector::Seq, event::id::EventId, replica::ReplicaIdx,
    broadcast::internalizer::Interner,
};

fn keypair(seed: u8) -> ReplicaKeypair {
    ReplicaKeypair::from_seed(&[seed; SEED_LENGTH])
}

fn origin() -> EventId {
    let mut interner = Interner::new();
    let (idx, _) = interner.intern(&moirai_protocol::replica::ReplicaId::from("replica-a"));
    debug_assert_eq!(idx, ReplicaIdx(0));
    EventId::new(idx, 1 as Seq, interner.resolver().clone())
}

/// A request from a founder, so that the *gref* is the only thing these
/// tests vary.
///
/// The bootstrap flag is what the receiver's delivery path supplies about
/// its own static member list; without it every request below would be
/// refused on authorship and the resolution half — which is what these tests
/// are about — would never be reached. `writer_verdict`'s own tests are
/// where authorship varies.
fn request<'a>(id: &'a EventId, gref: &'a Gref) -> AdmissionRequest<'a> {
    AdmissionRequest::new(id, gref, &[]).from_bootstrap(true)
}

fn plane() -> (SharedPlane, ReplicaKeypair) {
    let founder = keypair(1);
    let genesis = GenesisCertificate::create(&founder, "cea-crdt", Policy::default());
    (SharedPlane::from_genesis(genesis), founder)
}

fn approve(principal: u8) -> GovOp {
    GovOp::Approve {
        principal: keypair(principal).public(),
        role: Role::Member,
        credential: Credential::Human,
    }
}

/// The stability signal crosses the seam and reaches the ledger, and the
/// cheap question in front of it does not swallow the signal.
///
/// `PlaneOracle::note_stable` is called once per advance of the frontier,
/// which is as often as anything on the delivery path, and it declines to
/// take the write lock until enough evidence has accumulated to be worth a
/// walk. That guard is exactly where a signal goes missing: a plane that
/// never prunes and a plane whose guard never opens look identical from the
/// model side, and only the ledger can tell them apart.
///
/// Falsified by: a guard that never opens, a `note_stable` wired to nothing,
/// or a prune that ignores the frontier it is handed.
#[test]
fn the_frontier_crosses_the_seam_and_the_ledger_sheds() {
    let (plane, _) = plane();
    let oracle = plane.oracle();
    let mut interner = Interner::new();
    let (idx, _) = interner.intern(&moirai_protocol::replica::ReplicaId::from("writer-x"));
    let resolver = interner.resolver().clone();
    let gref = Gref::empty();

    // Each operation names one predecessor, so one tie per operation.
    let ties = crate::fence::MAX_TIES.min(2_000);
    for seq in 1..=ties {
        let id = EventId::new(idx, seq as Seq, resolver.clone());
        let subject = Hash::from_bytes([(seq % 251) as u8; 32]);
        let by = Hash::from_bytes([(seq / 251) as u8; 32]);
        let predecessors = [subject];
        let request = AdmissionRequest::new(&id, &gref, &predecessors)
            .with_authorship(Authorship::Proven)
            .with_digest(Some(by));
        oracle.witness(&request);
    }
    let recorded = plane.read().tie_count();
    assert!(recorded > 0, "the seam recorded no evidence at all");

    // A frontier above everything recorded takes all of it.
    oracle.note_stable(&Frontier(Seq::MAX));
    assert_eq!(
        plane.read().tie_count(),
        0,
        "the frontier reached the seam and the ledger kept its evidence"
    );
    assert_eq!(plane.read().evicted_ties(), 0, "a prune is not an eviction");
    assert!(plane.read().pruned_ties() > 0);

    // And once more with a frontier that has passed nothing, so that the
    // shedding above is the frontier's doing rather than the call's. The
    // ledger has to grow past the stride again first, which is the throttle
    // working: a prune is paid for by the evidence recorded since the last
    // one, not by the frontier moving.
    let pruned = plane.read().pruned_ties();
    for seq in ties + 1..=2 * ties {
        let id = EventId::new(idx, seq as Seq, resolver.clone());
        let subject = Hash::from_bytes([(seq % 251) as u8; 32]);
        let by = Hash::from_bytes([(seq / 251) as u8; 32]);
        let predecessors = [subject];
        let request = AdmissionRequest::new(&id, &gref, &predecessors)
            .with_authorship(Authorship::Proven)
            .with_digest(Some(by));
        oracle.witness(&request);
    }
    let regrown = plane.read().tie_count();
    assert!(regrown > 0, "the ledger did not take evidence back");
    oracle.note_stable(&Frontier(0));
    assert_eq!(
        plane.read().tie_count(),
        regrown,
        "a frontier that has passed nothing took evidence anyway"
    );
    assert_eq!(plane.read().pruned_ties(), pruned);
}

/// A frontier that answers the same sequence for every principal.
struct Frontier(Seq);

impl StableFrontier for Frontier {
    fn stable_seq(&self, _id: &str) -> Seq {
        self.0
    }
}

#[test]
fn a_cut_this_replica_holds_is_admitted_without_a_fetch() {
    let (plane, _) = plane();
    let oracle = plane.oracle();
    let gref = plane.gref();
    let id = origin();
    let request = request(&id, &gref);
    assert_eq!(oracle.verdict(&request), Admission::Admit);
}

#[test]
fn a_cut_naming_an_operation_this_replica_lacks_is_held_and_names_it() {
    let (plane, founder) = plane();
    // Signed against this plane's genesis but never applied to it, so the
    // hash is real and absent rather than invented.
    let elsewhere = SignedGovOp::sign(
        GovOp::Approve {
            principal: keypair(2).public(),
            role: Role::Member,
            credential: Credential::Human,
        },
        plane.gref().heads().to_vec(),
        &founder,
    );
    let gref = Gref::new(vec![*elsewhere.hash()]);
    let id = origin();
    let request = request(&id, &gref);
    assert_eq!(plane.oracle().verdict(&request), Admission::Hold);
    assert_eq!(
        plane.read().verdict(&request),
        Verdict::AwaitingGovernance {
            missing: vec![*elsewhere.hash()]
        },
        "the hold has to name what to fetch, or the receiver cannot repair it"
    );

    // And applying exactly that operation lifts the hold, with nothing else
    // happening in between.
    plane.apply(elsewhere).expect("the operation appends");
    assert_eq!(plane.oracle().verdict(&request), Admission::Admit);
}

#[test]
fn every_oracle_on_one_plane_sees_one_apply() {
    let (plane, founder) = plane();
    let oracles: Vec<Box<dyn AdmissionOracle>> = (0..4).map(|_| plane.oracle()).collect();

    let next = SignedGovOp::sign(
        GovOp::Approve {
            principal: keypair(3).public(),
            role: Role::Member,
            credential: Credential::Human,
        },
        plane.gref().heads().to_vec(),
        &founder,
    );
    let gref = Gref::new(vec![*next.hash()]);
    let id = origin();
    let request = request(&id, &gref);
    for oracle in &oracles {
        assert_eq!(oracle.verdict(&request), Admission::Hold);
    }

    plane.apply(next).expect("the operation appends");

    for oracle in &oracles {
        assert_eq!(
            oracle.verdict(&request),
            Admission::Admit,
            "one apply has to reach every gate on the plane, or the amortization claim is false"
        );
    }
    assert_eq!(plane.read().dag().operation_count(), 2);
}

/// A principal id in a request, so the three arms below vary authorship and
/// nothing else.
fn origin_named(id: &str) -> EventId {
    let mut interner = Interner::new();
    let (idx, _) = interner.intern(&moirai_protocol::replica::ReplicaId::from(id));
    EventId::new(idx, 1 as Seq, interner.resolver().clone())
}

/// Defect B1, closed and under test.
///
/// A writer whose id no key spells, and which is not one of the receiver's
/// own bootstrap members, used to be admitted by every governed replica: the
/// gate read "not a principal" as "outside governance". A review turned that
/// into a working exploit with a writer calling itself `"impostor"`. It is
/// now refused, and the exemption that remains is exactly the static
/// bootstrap list.
#[test]
fn an_unauthenticated_stranger_is_refused_and_a_founder_is_not() {
    let (plane, _) = plane();
    let gref = plane.gref();
    let impostor = origin_named("impostor");
    let founder = origin_named("replica-a");

    assert_eq!(
        plane
            .read()
            .verdict(&AdmissionRequest::new(&impostor, &gref, &[])),
        Verdict::Unauthorized,
        "a writer that no key backs and no bootstrap list names was admitted"
    );
    assert_eq!(
        plane
            .read()
            .verdict(&AdmissionRequest::new(&founder, &gref, &[]).from_bootstrap(true)),
        Verdict::Admit,
        "the bootstrap exemption is the one door that stays open, and it \
         closed"
    );
}

/// The exemption is not an amnesty: a founder the cluster revokes stops
/// being admitted like anybody else, which is the half an unconditional
/// founder carve-out gets wrong and `gm10` catches.
#[test]
fn the_bootstrap_exemption_does_not_survive_a_revocation() {
    let (plane, founder_key) = plane();
    // A founder whose id *is* its key, so the cluster can name it at all.
    let principal = keypair(2);
    let id = principal.public().display_id();
    let origin = origin_named(&id);

    let approve = SignedGovOp::sign(approve(2), plane.gref().heads().to_vec(), &founder_key);
    plane.apply(approve).expect("the admission appends");

    let verdict = |authorship, bootstrap| {
        let gref = plane.gref();
        let request = AdmissionRequest::new(&origin, &gref, &[])
            .with_authorship(authorship)
            .from_bootstrap(bootstrap);
        plane.read().verdict(&request)
    };
    // Signed, and a member: admitted on the membership alone.
    assert_eq!(verdict(Authorship::Proven, false), Verdict::Admit);
    // Unsigned, and a founder the cluster has decided *for*: admitted under
    // the exemption.
    assert_eq!(verdict(Authorship::Unproven, true), Verdict::Admit);

    let revoke = SignedGovOp::sign(
        GovOp::Revoke {
            principal: principal.public(),
        },
        plane.gref().heads().to_vec(),
        &founder_key,
    );
    plane.apply(revoke).expect("the revocation appends");

    assert_eq!(verdict(Authorship::Proven, false), Verdict::Unauthorized);
    assert_eq!(
        verdict(Authorship::Unproven, true),
        Verdict::Unauthorized,
        "the bootstrap exemption made a founder unrevocable"
    );
}

/// The gate's one mode split, pinned from both sides of the seam.
///
/// `writer_verdict`'s `Unproven` arm is the single semantic difference
/// between the two builds, and mutation testing found its crypto half
/// unpinned: widening the crypto arm to the lite shape survived the entire
/// default suite, because every existing test asked about strangers or
/// bootstrap founders and never about an *admitted, non-bootstrap* member
/// presenting no signature. This is that missing question. Under crypto
/// the claim is refused — membership admits only what a signature proves —
/// and under lite the same request is admitted, because the widened arm is
/// the lite kernel's one deliberate change and `lm5` bounds it from above.
/// The ablation's "default build unchanged" invariant is exactly this arm
/// staying mode-split, so both expectations live in one test at the seam.
#[test]
fn an_unsigned_claim_to_an_admitted_member_splits_the_two_builds() {
    let (plane, founder_key) = plane();
    let principal = keypair(2);
    let id = principal.public().display_id();
    let origin = origin_named(&id);
    plane
        .apply(SignedGovOp::sign(
            approve(2),
            plane.gref().heads().to_vec(),
            &founder_key,
        ))
        .expect("the admission appends");

    let gref = plane.gref();
    let request = AdmissionRequest::new(&origin, &gref, &[])
        .with_authorship(Authorship::Unproven)
        .from_bootstrap(false);
    #[cfg(feature = "crypto")]
    assert_eq!(
        plane.read().verdict(&request),
        Verdict::Unauthorized,
        "an unsigned claim to an admitted member passed the crypto gate, \
         which is the lite widening leaking into the default build"
    );
    #[cfg(not(feature = "crypto"))]
    assert_eq!(
        plane.read().verdict(&request),
        Verdict::Admit,
        "the lite arm stopped admitting the admitted set, so no governed \
         lite writer could ever be delivered"
    );
}

/// A broken signature is evidence, and no membership makes it admissible.
#[test]
fn a_refuted_signature_is_refused_however_well_placed_its_author() {
    let (plane, founder_key) = plane();
    let principal = keypair(2);
    let id = principal.public().display_id();
    let origin = origin_named(&id);
    let approve = SignedGovOp::sign(approve(2), plane.gref().heads().to_vec(), &founder_key);
    plane.apply(approve).expect("the admission appends");

    let gref = plane.gref();
    assert_eq!(
        plane.read().verdict(
            &AdmissionRequest::new(&origin, &gref, &[])
                .with_authorship(Authorship::Refuted)
                .from_bootstrap(true)
        ),
        Verdict::Unauthorized,
        "a tampered or impersonated frame was admitted on the strength of \
         the membership its author claimed"
    );
}

/// The concurrency test, at the plane rather than on replicas.
///
/// Two operations by the same revoked writer, differing only in the cut they
/// declared: one from before the revocation, one from after it. The first
/// raced and is fenced; the second did not and is refused for good. `gm5`
/// and `gm7` exercise the same rule over a delivery path; this is the rule
/// itself, with nothing else in the way.
#[test]
fn a_revoked_writers_work_is_fenced_only_if_it_raced_the_revocation() {
    let (plane, founder_key) = plane();
    let principal = keypair(2);
    let id = principal.public().display_id();
    let origin = origin_named(&id);
    plane
        .apply(SignedGovOp::sign(
            approve(2),
            plane.gref().heads().to_vec(),
            &founder_key,
        ))
        .expect("the admission appends");

    // The cut the writer had before anybody revoked it.
    let raced = plane.gref();
    plane
        .apply(SignedGovOp::sign(
            GovOp::Revoke {
                principal: principal.public(),
            },
            plane.gref().heads().to_vec(),
            &founder_key,
        ))
        .expect("the revocation appends");
    let told = plane.gref();

    let named = Hash::from_bytes([0xA1; 32]);
    let ask = |gref: &Gref| {
        plane.read().verdict(
            &AdmissionRequest::new(&origin, gref, &[])
                .with_authorship(Authorship::Proven)
                .with_digest(Some(named)),
        )
    };
    assert_eq!(
        ask(&raced),
        Verdict::Fenced,
        "work concurrent with the revocation was decided outright instead \
         of being fenced"
    );
    assert_eq!(
        ask(&told),
        Verdict::Unauthorized,
        "a writer that had applied its own revocation and wrote anyway was \
         offered a fence, which a survivor could then lift"
    );
    assert_eq!(plane.read().evicted_ties(), 0);
}

/// An operation this replica cannot name is refused rather than fenced.
///
/// A fence is a promise that a survivor's tie can lift it, and a tie names
/// its subject. There is nothing to name here, so holding would be a promise
/// nothing can keep.
#[test]
fn a_fence_is_not_offered_to_an_operation_that_cannot_be_named() {
    let (plane, founder_key) = plane();
    let principal = keypair(2);
    let origin = origin_named(&principal.public().display_id());
    plane
        .apply(SignedGovOp::sign(
            approve(2),
            plane.gref().heads().to_vec(),
            &founder_key,
        ))
        .expect("the admission appends");
    let raced = plane.gref();
    plane
        .apply(SignedGovOp::sign(
            GovOp::Revoke {
                principal: principal.public(),
            },
            plane.gref().heads().to_vec(),
            &founder_key,
        ))
        .expect("the revocation appends");

    assert_eq!(
        plane.read().verdict(
            &AdmissionRequest::new(&origin, &raced, &[]).with_authorship(Authorship::Proven)
        ),
        Verdict::Unauthorized
    );
    assert!(plane.read().fence_log().is_empty());
}

#[test]
fn an_early_governance_operation_waits_and_its_predecessor_places_it() {
    let (plane, founder) = plane();
    // A chain of two off the genesis, neither of which this plane holds.
    let first = SignedGovOp::sign(approve(2), plane.gref().heads().to_vec(), &founder);
    let second = SignedGovOp::sign(approve(3), vec![*first.hash()], &founder);

    // Only the suffix is offered, which is what a peer's gossip does.
    let merged = plane.merge([second.clone()]);
    assert!(
        merged.applied().is_empty(),
        "an operation was placed on top of a predecessor this plane does not hold"
    );
    assert_eq!(
        merged.missing(),
        &[*first.hash()],
        "the merge has to name what to fetch, or the heal cannot be repaired"
    );
    assert!(!merged.is_complete());
    assert_eq!(plane.pending(), 1);
    assert_eq!(
        plane.applied(),
        0,
        "a parked operation was counted as applied, which would make the \
         governance-bytes column a statement about the buffer"
    );

    // The ancestor arrives on its own. Nothing re-offers the suffix, so a
    // plane that did not settle its buffer here would wait for ever.
    plane.apply(first).expect("the ancestor appends");
    assert_eq!(plane.pending(), 0);
    assert_eq!(plane.applied(), 2, "the parked suffix was not placed");
    assert!(plane.read().dag().contains(second.hash()));

    // And offering it again moves nothing: a redelivery is not an apply.
    let again = plane.merge([second]);
    assert!(again.applied().is_empty() && again.is_complete());
    assert_eq!(plane.applied(), 2);
}

/// The fold memo is a cache and never an answer.
///
/// A plane folds against a memo it keeps between applies, so every fold it
/// takes after the first is partly read out of entries written under an
/// earlier, smaller governance log. The claim that makes that sound is that
/// a complete cut's fold cannot go stale in an append-only DAG; this is that
/// claim as an executable statement, and it is checked *at every apply*
/// rather than at the end, because a memo that went stale would do it at the
/// apply that invalidated it and the next one would paper over it.
///
/// The workload is the generator's, so it carries real concurrency and real
/// arbitration, and a deliberate equivocation is appended at the end: the
/// void rule reads the same ancestry the supersession rule does, and the
/// bitmap that replaced the ancestor-set map has to answer both alike.
#[test]
fn a_memoized_plane_folds_what_a_cold_fold_folds() {
    use crate::testkit::{generate, keypair as generated_keypair};

    let seed = 0x5EED_0000_0000_0003;
    let generated = generate(seed, 6, 5, 2);
    let plane = SharedPlane::from_genesis(generated.genesis.clone());

    let cold_matches = |plane: &SharedPlane, at: usize| {
        let held = plane.read();
        let cold = held
            .dag()
            .fold(held.gref().heads())
            .expect("a local cut folds");
        assert_eq!(
            held.view(),
            &cold,
            "seed {seed:#x}: the memoized fold and a cold fold disagreed \
             after {at} applies, so the memo is answering rather than caching"
        );
    };

    for (at, op) in generated.ops.iter().enumerate() {
        plane
            .apply(op.clone())
            .expect("a generated operation appends");
        cold_matches(&plane, at + 1);
    }
    assert!(
        plane.read().memoized_folds() > 1,
        "nothing was memoized, so the comparison above compared two cold folds"
    );

    // And a fork by the founder, which is the one input that makes the void
    // rule fire and the pairwise scan run.
    let founder = generated_keypair(1);
    let heads = plane.gref().heads().to_vec();
    for principal in [20u8, 21] {
        plane
            .apply(SignedGovOp::sign(
                approve(principal),
                heads.clone(),
                &founder,
            ))
            .expect("an arm of the fork appends");
    }
    #[cfg(feature = "crypto")]
    assert!(
        !plane.read().view().equivocators().is_empty(),
        "the appended fork was not detected, so the assertion below does \
         not reach the void rule"
    );
    // The lite build strips the detector, so the same fork folds as
    // ordinary concurrency with no alarm — the design's stated second
    // limit, asserted here so the strip cannot silently grow one back.
    // The memo-versus-cold comparison below still runs over the forked
    // history in both modes.
    #[cfg(not(feature = "crypto"))]
    assert!(
        plane.read().view().equivocators().is_empty(),
        "the lite build claimed an equivocation detection it does not have"
    );
    cold_matches(&plane, generated.ops.len() + 2);
}

#[test]
fn an_operation_that_could_never_be_placed_is_refused_rather_than_parked() {
    let (plane, founder) = plane();
    // Both spellings of a second root. Neither becomes valid with time, so
    // parking either would be a leak that reads as lag from outside.
    let foreign = GenesisCertificate::create(&keypair(9), "another-cluster", Policy::default());
    let rootless = SignedGovOp::sign(approve(2), Vec::new(), &founder);
    let refused = [*foreign.signed().hash(), *rootless.hash()];

    let merged = plane.merge([foreign.signed().clone(), rootless]);

    assert_eq!(merged.refused(), refused);
    assert!(merged.applied().is_empty());
    assert!(
        merged.is_complete(),
        "a refusal was reported as something to fetch"
    );
    assert_eq!(plane.pending(), 0);
    assert_eq!(plane.read().dag().operation_count(), 1);
}
