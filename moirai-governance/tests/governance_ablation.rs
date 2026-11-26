//! The D2-lite ablation's level-2 tests: the `lm*` family of the ablation
//! plan, exercised on real replicas with a real governance plane behind each
//! one's admission gate — no sockets, no containers, no clock.
//!
//! # How this file relates to `governance_plane.rs`
//!
//! That file is the shipped `gm*` suite and builds only in the default
//! (`crypto`) arm, because every fixture in it is an Ed25519 keypair. This
//! file builds in *both* arms: identities, minting and authenticators sit
//! behind a handful of `#[cfg]`'d helpers, and each test states which arms it
//! runs in and why. The lite arm is built with
//! `cargo test -p moirai-governance --no-default-features --test governance_ablation`
//! (at `eab1c73`: `cargo test -p moirai-crdt --no-default-features --features fuzz`).
//!
//! # What the lite arm must and must not claim
//!
//! The lite kernel keeps the safety floor — membership fold, denominator
//! mask, tentative fence — and forfeits authentication, equivocation defence
//! and versioned policy. The tests here are of both kinds: `lm1`/`lm5` assert
//! kept behaviour, `lm2`/`lm3` assert the *forfeits* succeeding, so that the
//! limits stay priced and executable rather than prose, and `lm4` diffs the
//! two arms' verdicts over one seeded workload to catch subtraction drift no
//! per-property test would see.
//!
//! # Ported to the v0.7 model plane (DT.12b, vault `spec/items/DT.12b.md`)
//!
//! This is `moirai-crdt/tests/governance_ablation.rs` at `eab1c73` (7 tests),
//! read through git and ported by the validator to the v0.7 API of
//! `akira/detune-component`, as an oracle file of the governance crate, where
//! the arm switch is the crate's own `crypto` feature (at `eab1c73`, the crdt
//! crate's `gov-crypto`). The registered changes, and no others: P-API as in
//! `governance_plane.rs` (one shared log id, `ReplicatedDataType`,
//! `query(&Read)`, `lock_interner`, authorship and names through
//! `attest_for` with the log id), and P-EXEMPTION in `lm5`: its second clause
//! asserted that a static founder G never approved "still counts in the
//! denominator, exactly as in gm4b"; under the governed bootstrap rule (note 28
//! section 4.1, Cam, 2026-10-10), which the protocol crate applies to every
//! governed log in both builds, that founder is masked, and the clause asserts
//! it.

use std::convert::Infallible;

#[path = "dt164/side.rs"]
mod side;
use side::{Bootstrap, Kept, LogId, Stability};
use moirai_protocol::{
    crdt::{
        eval::Eval,
        query::QueryOperation,
        replicated_data_type::CausalCompaction,
    },
    state::unstable_state::IsUnstableCore,
};
use serde::{Deserialize, Serialize};

#[cfg(feature = "crypto")]
use moirai_governance::ModelSigner;
#[cfg(not(feature = "crypto"))]
use moirai_governance::Namer;
#[cfg(feature = "crypto")]
use moirai_governance::key::{ReplicaKeypair, SEED_LENGTH};
use moirai_governance::{
    GovOp, Principal, SharedPlane, SignedGovOp,
    policy::{Credential, Policy, Role},
    session::GenesisCertificate,
    verdict::Verdict,
};
#[cfg(not(feature = "crypto"))]
use moirai_protocol::broadcast::internalizer::lock_interner;
use moirai_protocol::{
    broadcast::{message::EventMessage, tcsb::Tcsb},
    crdt::query::Read,
    governance::{admission::AdmissionRequest, hash::Hash, signature::EventAuthenticator},
    replica::{IsReplica, Replica},
    state::po_log::VecLog,
};

/// The same minimal log type the `gm*` suite uses: a signed integer summed
/// over the whole log, so a missing or duplicated delivery is an arithmetic
/// difference rather than a shape change.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Tally(i64);

crate::kept_data_type!(Tally);

impl<U> CausalCompaction<U> for Tally where U: IsUnstableCore<Self> {}

impl<U> Eval<Kept<Tally>, U, Read<i64>> for Tally
where
    U: IsUnstableCore<Self>,
{
    fn execute_query(
        stable: &Kept<Tally>,
        unstable: &U,
        _q: &Read<i64>,
    ) -> <Read<i64> as QueryOperation>::Response {
        stable.0.iter().map(|t| t.0).sum::<i64>() + unstable.iter().map(|t| t.op().0).sum::<i64>()
    }
}

type Op = Tally;
type Log = VecLog<Op>;
type Node = Replica<Log, Tcsb<Op>>;

/// The one model log every fixture in this file hosts (P-API).
fn log_id() -> LogId {
    LogId::from_bytes_named([0x6C; 16], "governance-ablation")
}

/// The rendered total (P-API).
fn total(replica: &Node) -> i64 {
    replica.query(&Read::<i64>::new())
}

// ---------------------------------------------------------------------------
// The arm seam: everything that differs between full D2 and D2-lite is below
// this line, and every test above it reads one spelling. In the crypto arm a
// principal is `keypair(seed)`'s public key and operations are signed; in the
// lite arm a principal is a fixed string and operations are shape-checked
// claims — which is the subtraction under test.
// ---------------------------------------------------------------------------

#[cfg(feature = "crypto")]
fn keypair(seed: u8) -> ReplicaKeypair {
    ReplicaKeypair::from_seed(&[seed; SEED_LENGTH])
}

/// The principal a seed names in this arm.
#[cfg(feature = "crypto")]
fn principal(seed: u8) -> Principal {
    keypair(seed).public()
}

#[cfg(not(feature = "crypto"))]
fn principal(seed: u8) -> Principal {
    Principal::from_display_id(&member_id(seed)).expect("a fixture id is non-empty")
}

/// The replica id a seed names: the principal's display form, which is the
/// string both planes meet at.
#[cfg(feature = "crypto")]
fn member_id(seed: u8) -> String {
    principal(seed).display_id()
}

#[cfg(not(feature = "crypto"))]
fn member_id(seed: u8) -> String {
    format!("replica-{seed:02}")
}

/// Mint one governance operation the way this arm's wire door would build it:
/// signed by the author's key, or an unsigned claim naming the author.
#[cfg(feature = "crypto")]
fn mint(op: GovOp, predecessors: Vec<Hash>, author: u8) -> SignedGovOp {
    SignedGovOp::sign(op, predecessors, &keypair(author))
}

#[cfg(not(feature = "crypto"))]
fn mint(op: GovOp, predecessors: Vec<Hash>, author: u8) -> SignedGovOp {
    SignedGovOp::from_parts_unsigned(op, predecessors, principal(author))
}

/// The cluster's founding certificate, founded by seed 1 in both arms.
#[cfg(feature = "crypto")]
fn founding() -> GenesisCertificate {
    GenesisCertificate::create(&keypair(1), "cea-crdt", Policy::default())
}

#[cfg(not(feature = "crypto"))]
fn founding() -> GenesisCertificate {
    GenesisCertificate::create_unsigned(principal(1), "cea-crdt", Policy::default())
}

/// This arm's model-plane authenticator for a replica: the signer whose key
/// the id names (crypto), or the Namer (lite) — which the design states as a
/// MUST for any lite deployment, and `lm1b` below is the executable form of
/// that sentence.
#[cfg(feature = "crypto")]
fn authenticator_for(id: &str) -> Box<dyn EventAuthenticator<Op>> {
    let identity = (0u8..=16)
        .map(keypair)
        .find(|key| key.public().display_id() == id);
    Box::new(identity.map_or_else(ModelSigner::verifier, ModelSigner::new))
}

#[cfg(not(feature = "crypto"))]
fn authenticator_for(_id: &str) -> Box<dyn EventAuthenticator<Op>> {
    Box::new(Namer)
}

/// Ask a plane directly what it makes of one operation, recomputing authorship
/// and digest exactly as this arm's delivery path recomputes them.
fn ask(plane: &SharedPlane, message: &EventMessage<Op>, bootstrap: bool) -> Verdict {
    let event = message.event();
    #[cfg(feature = "crypto")]
    let authenticator = ModelSigner::verifier();
    #[cfg(not(feature = "crypto"))]
    let authenticator = Namer;
    // P-API: the receiving log's id, through the entry point every governed
    // `Tcsb` attests with.
    let attestation = EventAuthenticator::<Op>::attest_for(&authenticator, log_id().as_str(), event);
    let request = AdmissionRequest::new(event.id(), event.gref(), event.predecessors())
        .with_authorship(attestation.authorship)
        .with_lamport(*event.lamport())
        .with_digest(attestation.digest)
        .from_bootstrap(bootstrap);
    plane.read().verdict(&request)
}

// ---------------------------------------------------------------------------
// Arm-independent scaffolding, in the `gm*` suite's own shapes.
// ---------------------------------------------------------------------------

/// Bootstrap a replica into a static member list with this arm's
/// authenticator installed.
fn bootstrap(id: &str, members: &[&str]) -> Node {
    let mut replica = Node::bootstrap_with_log_id(id.to_string(), members, log_id());
    replica.set_authenticator(authenticator_for(id), log_id().as_str());
    replica
}

/// A replica behind its own governance plane.
fn governed(id: &str, members: &[&str], genesis: &GenesisCertificate) -> (Node, SharedPlane) {
    let plane = SharedPlane::from_genesis(genesis.clone());
    let mut replica = bootstrap(id, members);
    replica.set_oracle(plane.oracle());
    (replica, plane)
}

/// A governed replica that has already applied a governance history.
fn governed_with(
    id: &str,
    members: &[&str],
    genesis: &GenesisCertificate,
    history: &[SignedGovOp],
) -> (Node, SharedPlane) {
    let (mut replica, plane) = governed(id, members, genesis);
    for op in history {
        plane.apply(op.clone()).expect("the operation appends");
    }
    replica.drain_ready();
    (replica, plane)
}

/// Sign (or claim) an admission against a plane's current heads without
/// applying it.
fn approval_of(plane: &SharedPlane, author: u8, subject: u8, role: Role) -> SignedGovOp {
    mint(
        GovOp::Approve {
            principal: principal(subject),
            role,
            credential: Credential::Human,
        },
        plane.gref().heads().to_vec(),
        author,
    )
}

/// The same, for a revocation.
fn revocation_of(plane: &SharedPlane, author: u8, subject: u8) -> SignedGovOp {
    mint(
        GovOp::Revoke {
            principal: principal(subject),
        },
        plane.gref().heads().to_vec(),
        author,
    )
}

/// The admissions-then-revocations chain every fence test hands its replicas,
/// minted once off a scratch plane so every replica sees byte-identical
/// operations.
fn admissions_then_revocations(
    genesis: &GenesisCertificate,
    approve: &[u8],
    revoke: &[u8],
) -> (Vec<SignedGovOp>, Vec<SignedGovOp>) {
    let scratch = SharedPlane::from_genesis(genesis.clone());
    let admissions: Vec<SignedGovOp> = approve
        .iter()
        .map(|subject| {
            let op = approval_of(&scratch, 1, *subject, Role::Member);
            scratch.apply(op.clone()).expect("the admission appends");
            op
        })
        .collect();
    let revocations: Vec<SignedGovOp> = revoke
        .iter()
        .map(|subject| {
            let op = revocation_of(&scratch, 1, *subject);
            scratch.apply(op.clone()).expect("the revocation appends");
            op
        })
        .collect();
    (admissions, revocations)
}

/// The name another operation would use to tie this one.
#[cfg(not(feature = "crypto"))]
fn name_of(message: &EventMessage<Op>) -> Hash {
    message
        .event()
        .digest()
        .expect("a naming replica names what it writes")
}

/// Where a replica id sits in this replica's index space.
#[cfg(not(feature = "crypto"))]
fn index_of(replica: &Node, id: &str) -> moirai_protocol::replica::ReplicaIdx {
    replica.tcsb().interner()
        .get(&moirai_protocol::replica::ReplicaId::from(id.to_string()))
        .unwrap_or_else(|| panic!("{id} was never interned here"))
}

// ---------------------------------------------------------------------------
// lm1 / lm1b — the fence needs a name.
// ---------------------------------------------------------------------------

/// The `gm5` shape, shared by `lm1` and `lm1b`: three members, a revocation of
/// the writer applied at the receiver first, the writer's concurrent
/// operation, and a survivor's tie. The two tests differ in exactly one line —
/// which authenticator the fixtures run — and that one line is the design's
/// sharpest buildability finding.
#[cfg(not(feature = "crypto"))]
struct FenceShape {
    survivor: Node,
    receiver: Node,
    receiver_plane: SharedPlane,
    concurrent: EventMessage<Op>,
}

#[cfg(not(feature = "crypto"))]
fn fence_shape(with_namer: bool) -> FenceShape {
    let genesis = founding();
    let writer_id = member_id(2);
    let survivor_id = member_id(3);
    let receiver_id = member_id(4);
    let members = [
        writer_id.as_str(),
        survivor_id.as_str(),
        receiver_id.as_str(),
    ];
    let (admissions, revocations) = admissions_then_revocations(&genesis, &[2, 3, 4], &[2]);

    let attach = |id: &str| {
        let plane = SharedPlane::from_genesis(genesis.clone());
        let mut node = if with_namer {
            bootstrap(id, &members)
        } else {
            // The configuration under test in `lm1b`: no authenticator was
            // ever installed, so the replica runs the protocol crate's
            // default `Unauthenticated` — no digests, no names, no ties.
            Node::bootstrap_with_log_id(id.to_string(), &members, log_id())
        };
        node.set_oracle(plane.oracle());
        for op in &admissions {
            plane.apply(op.clone()).expect("the admission appends");
        }
        node.drain_ready();
        (node, plane)
    };

    let (mut survivor, _survivor_plane) = attach(&survivor_id);
    let (mut receiver, receiver_plane) = attach(&receiver_id);
    let (mut scribe, writer_plane) = attach(&writer_id);

    // The writer's operation, issued under a cut in which it was still a
    // member — all a writer racing a revocation can ever know.
    let concurrent = scribe
        .send_in_context(Tally(5), writer_plane.gref(), Vec::new())
        .expect("a tally is always enabled");

    // The survivor hears it before any revocation and delivers it.
    survivor.receive(concurrent.clone());
    survivor.drain_ready();

    // The receiver applies the revocation first, then is offered the same
    // operation.
    receiver_plane
        .apply(revocations[0].clone())
        .expect("the revocation appends");
    receiver.drain_ready();
    receiver.receive(concurrent.clone());
    receiver.drain_ready();

    FenceShape {
        survivor,
        receiver,
        receiver_plane,
        concurrent,
    }
}

/// lm1, from the D2-lite ablation plan.
///
/// Setup: the `gm5` shape with the lite Namer installed — which is this file's
/// default authenticator in the lite arm, and the reason the helper above
/// takes `with_namer: true` here.
///
/// Asserted: the writer's concurrent operation is fenced on the revocation,
/// accepted once the survivor's operation ties it in by predecessor digest,
/// and never withdrawn afterwards — exactly the full arm's `gm5` behaviour,
/// which is the fence-parity half of the ablation's returning-member scenario.
/// Falsified by: permanent refusal, which is what shipping lite without the
/// Namer looks like from outside, and the silent drop this design family
/// exists to prevent. Discharges L-A3.
///
/// Lite arm only: the crypto arm's twin is the carried-over `gm5`
/// (`a_concurrent_operation_survives_if_a_survivor_ties_it`), and the pair
/// running green together *is* the parity claim.
#[cfg(not(feature = "crypto"))]
#[test]
fn a_survivor_tie_lifts_the_fence_under_the_lite_namer() {
    let FenceShape {
        mut survivor,
        mut receiver,
        receiver_plane,
        concurrent,
    } = fence_shape(true);

    assert_eq!(
        ask(&receiver_plane, &concurrent, true),
        Verdict::Fenced,
        "an operation concurrent with its author's revocation was decided \
         outright instead of being fenced"
    );
    assert_eq!(
        receiver.stability().held,
        1,
        "the fenced operation was dropped"
    );
    assert_eq!(
        total(&receiver),
        0,
        "a revoked writer's work was delivered with nobody vouching for it"
    );

    // The survivor's next operation names the fenced one as a predecessor —
    // the Namer gave it a name, which is the whole point.
    let tie = survivor.send(Tally(1)).expect("a tally is always enabled");
    assert!(
        tie.event().predecessors().contains(&name_of(&concurrent)),
        "the survivor's operation does not name what it is meant to tie"
    );

    receiver.receive(tie);
    receiver.drain_ready();

    assert_eq!(
        total(&receiver),
        6,
        "the survivor's tie did not lift the fence, so two honest members \
         have stopped converging"
    );
    assert_eq!(receiver.stability().held, 0, "the fence was not lifted");
    assert_eq!(
        ask(&receiver_plane, &concurrent, true),
        Verdict::Survived,
        "the operation was delivered without the plane recording why"
    );

    // Monotone survival: revoking the tying survivor afterwards must not
    // withdraw an acquittal already given.
    let withdraw_the_witness = revocation_of(&receiver_plane, 1, 3);
    receiver_plane
        .apply(withdraw_the_witness)
        .expect("the revocation appends");
    receiver.drain_ready();
    assert_eq!(
        total(&receiver),
        6,
        "delivered work was withdrawn, which the design forbids outright"
    );
    assert_eq!(
        ask(&receiver_plane, &concurrent, true),
        Verdict::Survived,
        "revoking the witness withdrew an acquittal, so survival is not monotone"
    );
}

/// lm1b, from the D2-lite ablation plan — the guard on the design's MUST.
///
/// Setup: the same shape with the protocol crate's default `Unauthenticated`
/// authenticator in place of the Namer — no digests anywhere.
///
/// Asserted: the fence never lifts. The receiver cannot name the operation, a
/// digest-less fence verdict is `Unauthorized` — a hold, permanently — and the
/// survivor's tie cannot name it either, so everything causally behind the
/// held operation jams with it. **This configuration is therefore forbidden
/// for any lite deployment**: the design states the Namer as a MUST, and this
/// test is the executable form of that sentence. Falsified by: acceptance,
/// which would mean the fence found a name nobody supplied.
///
/// Lite arm only, because the sentence it enforces is the lite design's; the
/// crypto arm's replicas ship signers and cannot be misconfigured this way by
/// this file's own helpers.
#[cfg(not(feature = "crypto"))]
#[test]
fn the_unauthenticated_default_never_lifts_the_fence() {
    let FenceShape {
        mut survivor,
        mut receiver,
        receiver_plane,
        concurrent,
    } = fence_shape(false);

    // No name, so not even *fenced*: the plane answers `Unauthorized` — "a
    // replica that cannot name the operation cannot fence it" — which maps to
    // a hold nothing can ever lift. The probe recomputes the request exactly
    // as this misconfigured deployment's own delivery path does: authorship
    // unproven, digest absent — probing with the Namer instead would answer
    // `Fenced` and test a configuration nobody here is running.
    assert_eq!(
        ask_nameless(&receiver_plane, &concurrent, true),
        Verdict::Unauthorized,
        "a digest-less operation got a liftable verdict from a replica that \
         cannot name it"
    );
    assert_eq!(
        receiver.stability().held,
        1,
        "the operation was dropped, not held"
    );
    assert_eq!(total(&receiver), 0);

    // The survivor writes; without a Namer its operation names nothing, so it
    // is no tie — and it is itself causally behind the held operation at the
    // receiver, so the jam spreads to honest work.
    let no_tie = survivor.send(Tally(1)).expect("a tally is always enabled");
    assert_eq!(
        no_tie.event().digest(),
        None,
        "the default authenticator produced a name, so this fixture is not \
         testing the configuration it claims to"
    );
    receiver.receive(no_tie);
    receiver.drain_ready();

    assert_eq!(
        total(&receiver),
        0,
        "the fence lifted with no name supplied — acceptance is this test's \
         falsifier"
    );
    assert!(
        receiver.stability().held >= 1,
        "the held operation vanished rather than staying held"
    );
    assert_eq!(
        ask_nameless(&receiver_plane, &concurrent, true),
        Verdict::Unauthorized,
        "the verdict softened without any evidence arriving"
    );
}

/// The verdict as `lm1b`'s misconfigured deployment computes it: no digest,
/// authorship unproven — the `Unauthenticated` default's whole answer.
#[cfg(not(feature = "crypto"))]
fn ask_nameless(plane: &SharedPlane, message: &EventMessage<Op>, bootstrap: bool) -> Verdict {
    let event = message.event();
    let request = AdmissionRequest::new(event.id(), event.gref(), event.predecessors())
        .with_authorship(moirai_protocol::governance::signature::Authorship::Unproven)
        .with_lamport(*event.lamport())
        .from_bootstrap(bootstrap);
    plane.read().verdict(&request)
}

// ---------------------------------------------------------------------------
// lm2 — the accident-tolerance forfeit, asserted honestly.
// ---------------------------------------------------------------------------

/// lm2, from the D2-lite ablation plan — a known limit, asserted.
///
/// Setup: replica B is "restored from backup" — a second instance built from
/// the same governance prefix under the same string id, with B's post-backup
/// governance and model history still live at its peers. Both instances then
/// write: contradictory governance decisions about one subject, and model
/// operations reusing `(origin, seq)` pairs the cluster has already seen.
///
/// Asserted, honestly: *nothing detects it*. The contradictory governance
/// branches — one author on both sides of a concurrency, the exact shape the
/// full plane's void rule exists for — fold as ordinary concurrency and
/// resolve by deny-precedence, with the equivocator and void sets empty. The
/// duplicate model events are silently treated as replays where a peer
/// already holds the original (silent loss), and delivered where it does not
/// (divergence between peers that each believe they hold B's full history).
/// No observable anywhere flags any of it. Falsified by: any detection, which
/// this build does not have and must not claim. Discharges the executable
/// half of the design's accident-tolerance limit (G-A8 forfeited).
///
/// Lite arm only: under crypto the same input is *the* equivocation scenario
/// (`gm15`), detected and contained, which is precisely the guarantee whose
/// absence is priced here.
#[cfg(not(feature = "crypto"))]
#[test]
fn two_replicas_configured_with_one_identity_diverge_undetected() {
    let genesis = founding();
    let b_id = member_id(2);
    let a_id = member_id(3);
    let c_id = member_id(4);
    let members = [b_id.as_str(), a_id.as_str(), c_id.as_str()];
    // The backup point: B admitted as an administrator, so both of its
    // instances can write governance.
    let (prefix, _) = {
        let scratch = SharedPlane::from_genesis(genesis.clone());
        let op = approval_of(&scratch, 1, 2, Role::Admin);
        scratch.apply(op.clone()).expect("the admission appends");
        (vec![op], scratch)
    };

    let (mut a, plane_a) = governed_with(&a_id, &members, &genesis, &prefix);
    let (mut c, plane_c) = governed_with(&c_id, &members, &genesis, &prefix);
    let (mut b_live, plane_b_live) = governed_with(&b_id, &members, &genesis, &prefix);
    // The restored instance: same id, same prefix, no knowledge of anything
    // B wrote after the backup was taken.
    let (mut b_restored, plane_b_restored) = governed_with(&b_id, &members, &genesis, &prefix);

    // --- The governance half: one author, two branches. ---
    // Live B decides *for* a subject; restored B, holding the same heads,
    // decides *against* it. Same claimed author, causally concurrent:
    // under the full plane this is equivocation evidence, here it is just
    // two operations.
    let decide_for = approval_of(&plane_b_live, 2, 5, Role::Member);
    plane_b_live.apply(decide_for.clone()).expect("appends");
    let decide_against = revocation_of(&plane_b_restored, 2, 5);
    plane_b_restored
        .apply(decide_against.clone())
        .expect("appends");

    for plane in [&plane_a, &plane_c] {
        plane
            .apply(decide_for.clone())
            .expect("the live branch appends");
        plane
            .apply(decide_against.clone())
            .expect("the restored branch appends");
    }

    for (name, plane) in [("a", &plane_a), ("c", &plane_c)] {
        let plane = plane.read();
        let view = plane.view();
        assert!(
            !view.is_member(&principal(5)),
            "{name}: the fork resolved grant-first; deny-precedence is the one \
             arbitration lite still owes"
        );
        // The honest core of this test: the machinery that would have caught
        // one author on both sides of a concurrency answers *empty*, because
        // it is not there. History was decided by an author no one instance
        // of B ever was, and nothing flagged it.
        assert!(
            view.equivocators().is_empty(),
            "{name}: an equivocator was detected — this build must not claim \
             the detection it stripped"
        );
        assert!(
            view.voids().is_empty(),
            "{name}: a void set exists — the stripped rule fired"
        );
    }

    // --- The model half: the reissued (origin, seq) pairs. ---
    // Live B writes two operations; A delivers both.
    let live_first = b_live.send(Tally(5)).expect("a tally is always enabled");
    let live_second = b_live.send(Tally(6)).expect("a tally is always enabled");
    a.receive(live_first.clone());
    a.receive(live_second.clone());
    a.drain_ready();
    assert_eq!(total(&a), 11, "the live history delivered at a");

    // Restored B — which never saw those — reissues (B, seq 1) with different
    // content. At A, which holds the original, the duplicate is silently
    // treated as a replay: no error, no alarm, and the restored payload is
    // simply gone. That is the "silent loss where the payloads collide" the
    // design's limit names.
    let reissued = b_restored
        .send(Tally(9))
        .expect("a tally is always enabled");
    assert_eq!(
        reissued.event().id().seq(),
        live_first.event().id().seq(),
        "the fixture must reissue a sequence number the cluster has seen"
    );
    a.receive(reissued.clone());
    a.drain_ready();
    assert_eq!(
        total(&a),
        11,
        "a's total moved on a replayed (origin, seq): the duplicate was \
         delivered twice rather than silently dropped"
    );

    // C never heard live B: it delivers the restored instance's stream and
    // believes, as honestly as A does, that it holds B's history. The two
    // logs have diverged — same origin, same sequence number, different
    // operations — and neither replica has any observable that says so.
    c.receive(reissued);
    c.drain_ready();
    assert_eq!(
        total(&c),
        9,
        "c did not deliver the restored branch, so nothing below tests the \
         divergence"
    );
    assert_ne!(
        total(&a),
        total(&c),
        "the two peers agree after all — the divergence this limit prices \
         did not occur"
    );
    for (name, replica) in [("a", &a), ("c", &c)] {
        assert_eq!(
            replica.stability().held,
            0,
            "{name}: something was held — an observable flagged the accident, \
             which this build cannot honestly claim"
        );
    }
}

// ---------------------------------------------------------------------------
// lm3 — the arm separator: one forged frame, two builds, opposite fates.
// ---------------------------------------------------------------------------

/// lm3, from the D2-lite ablation plan.
///
/// Setup: an unauthorized peer mints `revoke(honest-writer)` claiming the
/// founder as its author, and injects the frame at a governed replica. The
/// same logical frame is built in both arms — the lite spelling simply has no
/// signature field, and the crypto spelling carries sixty-four bytes the
/// claimed author never produced, which is the best any forger without the
/// founder's key can do.
///
/// Asserted, per arm: the crypto build refuses the frame at the codec — the
/// one door into `SignedGovOp`, where `from_parts` recomputes the preimage
/// and finds no signature by the claimed author — and the honest writer is
/// untouched. The lite build parses it, applies it, and fences the honest
/// writer's in-flight work: the forgery *succeeds by design*, which is the
/// stated first limit priced as a test. Falsified by: the arms behaving alike
/// in either direction.
#[test]
fn a_forged_revoke_is_refused_with_crypto_and_fences_without_it() {
    let genesis = founding();
    let writer_id = member_id(2);
    let receiver_id = member_id(3);
    let members = [writer_id.as_str(), receiver_id.as_str()];
    let (admissions, _) = admissions_then_revocations(&genesis, &[2, 3], &[]);

    let (mut receiver, receiver_plane) =
        governed_with(&receiver_id, &members, &genesis, &admissions);
    #[cfg_attr(
        feature = "crypto",
        expect(
            unused_variables,
            reason = "only the lite arm reaches the writer's own gref: the \
                      crypto arm refuses the forged frame before any racing \
                      write exists"
        )
    )]
    let (mut writer, writer_plane) = governed_with(&writer_id, &members, &genesis, &admissions);

    // The honest writer is at work before the forgery arrives.
    let before = writer.send(Tally(2)).expect("a tally is always enabled");
    receiver.receive(before);
    receiver.drain_ready();
    assert_eq!(total(&receiver), 2);

    // The forged frame: everything in it is public knowledge — the victim's
    // and the claimed author's display forms travel in every frame they ever
    // sent, and the plane's heads travel in every gref.
    let author_json = serde_json::to_string(&principal(1)).expect("a principal encodes");
    let victim_json = serde_json::to_string(&principal(2)).expect("a principal encodes");
    let heads_json =
        serde_json::to_string(&receiver_plane.gref().heads().to_vec()).expect("hashes encode");
    // Sixty-four zero bytes in base64: a well-formed signature by shape that
    // the claimed author never made, which is the best a forger without the
    // founder's key can produce.
    #[cfg(feature = "crypto")]
    let forged_frame = {
        let fake_signature = format!("{}==", "A".repeat(86));
        format!(
            r#"{{"op":{{"Revoke":{{"principal":{victim_json}}}}},"predecessors":{heads_json},"author":{author_json},"signature":"{fake_signature}"}}"#,
        )
    };
    #[cfg(not(feature = "crypto"))]
    let forged_frame = format!(
        r#"{{"op":{{"Revoke":{{"principal":{victim_json}}}}},"predecessors":{heads_json},"author":{author_json}}}"#,
    );

    let parsed = serde_json::from_str::<SignedGovOp>(&forged_frame);

    #[cfg(feature = "crypto")]
    {
        // Refused at `from_parts`: the signature is not the claimed author's
        // over these bytes, so the value never exists and there is nothing to
        // apply.
        assert!(
            parsed.is_err(),
            "a forged revocation parsed under the crypto build — the receive-\
             side verify is gone"
        );
        // And the honest writer is untouched: still admitted, still delivering.
        assert!(
            receiver_plane.read().admits_principal(&writer_id),
            "the writer lost authority to a frame that never became a value"
        );
        let after = writer.send(Tally(3)).expect("a tally is always enabled");
        receiver.receive(after);
        receiver.drain_ready();
        assert_eq!(
            total(&receiver),
            5,
            "the honest writer's later work stopped delivering"
        );
    }

    #[cfg(not(feature = "crypto"))]
    {
        // The lite codec checks shape and nothing else, so the forgery is a
        // value, and the fold applies it as if an administrator wrote it.
        let forged = parsed.expect("the lite codec has no evidence to refuse on");
        receiver_plane
            .apply(forged)
            .expect("the forged revocation applies — by design, and priced");
        receiver.drain_ready();
        assert!(
            !receiver_plane.read().admits_principal(&writer_id),
            "the forged revocation did not bite, so this build is claiming an \
             authentication it does not have"
        );

        // The writer, unaware, keeps writing under its old cut: concurrent
        // with the forged revocation, so fenced — everywhere this frame
        // reaches — until a survivor ties it, exactly as for a legitimate
        // revocation. The forger has silenced an honest member with two
        // strings of public knowledge.
        let concurrent = writer
            .send_in_context(Tally(7), writer_plane.gref(), Vec::new())
            .expect("a tally is always enabled");
        receiver.receive(concurrent.clone());
        receiver.drain_ready();
        assert_eq!(
            ask(&receiver_plane, &concurrent, true),
            Verdict::Fenced,
            "the honest writer's racing work was not fenced by the forgery"
        );
        assert_eq!(receiver.stability().held, 1);
        assert_eq!(
            total(&receiver),
            2,
            "the fenced operation was delivered regardless"
        );
    }
}

// ---------------------------------------------------------------------------
// lm5 — the widened arm, bounded.
// ---------------------------------------------------------------------------

/// lm5, from the D2-lite ablation plan — the lite variant of `gm4b`.
///
/// Setup: the `gm4b` shape under the lite gate, where the `Unproven` arm is
/// deliberately widened from bootstrap-only to
/// `admitted || (is_bootstrap && !withdrawn)` — because with signing stripped,
/// `Unproven` is the only claim any operation can carry.
///
/// Asserted, clause by clause: an admitted principal *outside* the bootstrap
/// list is admitted on an unproven claim (the widening, and the line the
/// crypto arm's `gm4b` draws tighter); a bootstrap founder never approved in
/// G still counts (the exemption carries over); a revoked bootstrap founder
/// does not (the `!withdrawn` clause carries over); and a principal that is
/// neither admitted nor bootstrapped is held and masked exactly as before —
/// the widening reaches the folded admitted set and *nothing wider*.
/// Falsified by: an unadmitted principal slipping the arm, which is what "we
/// widened it and stopped looking" looks like from outside.
///
/// Lite arm only: its crypto twin is the carried-over `gm4b`, whose tighter
/// exemption this test's first clause deliberately crosses.
///
/// Port (DT.12b): the second clause asserts the opposite of its `eab1c73`
/// form, by the governed bootstrap rule; see P-EXEMPTION in the module header.
#[cfg(not(feature = "crypto"))]
#[test]
fn the_widened_bootstrap_arm_admits_the_admitted_set_and_nothing_wider() {
    let genesis = founding();
    // Three bootstrap founders; only 1 (the genesis founder) and 2 have any
    // approval in G. Founder 3 is in the static list and nowhere else.
    let approved_id = member_id(2);
    let unapproved_id = member_id(3);
    let own_id = member_id(1);
    let members = [
        own_id.as_str(),
        approved_id.as_str(),
        unapproved_id.as_str(),
    ];

    let (admissions, _) = admissions_then_revocations(&genesis, &[2], &[]);
    let (mut a, plane_a) = governed_with(&own_id, &members, &genesis, &admissions);

    // Clause 1 — the widening. A principal admitted in G but *not* in the
    // bootstrap list writes; its claim is unproven like every lite claim, and
    // the widened arm admits it on the membership alone. Under the crypto
    // arm's `gm4b` this exact operation is held, which is the one behavioural
    // difference the arm change makes.
    let outsider = approval_of(&plane_a, 1, 7, Role::Member);
    plane_a.apply(outsider).expect("the admission appends");
    a.drain_ready();
    let outsider_id = member_id(7);
    let mut admitted_outsider = bootstrap(&outsider_id, &[outsider_id.as_str()]);
    let from_outsider = admitted_outsider
        .send(Tally(11))
        .expect("a tally is always enabled");
    assert_eq!(
        ask(&plane_a, &from_outsider, false),
        Verdict::Admit,
        "an admitted principal's unproven claim was refused: the widened arm \
         did not widen, and no governed lite writer could ever be admitted"
    );
    a.receive(from_outsider);
    a.drain_ready();
    assert_eq!(
        total(&a),
        11,
        "the admitted outsider's work did not deliver"
    );
    assert!(
        a.tcsb()
            .matrix_clock()
            .is_admitted(index_of(&a, &outsider_id)),
        "an admitted principal stayed masked"
    );

    // Clause 2 — P-EXEMPTION (DT.12b). At `eab1c73`: "the exemption carries:
    // the bootstrap founder G never approved still counts in the denominator,
    // exactly as in `gm4b`". Under the governed bootstrap rule (note 28
    // section 4.1) a governed log's exemption is its own id alone, in both
    // builds, so that founder is masked, as in the ported `gm4b`.
    assert!(
        !a.tcsb()
            .matrix_clock()
            .is_admitted(index_of(&a, &unapproved_id)),
        "a static founder G never approved counts: the bootstrap list is still an \
         exemption, against the governed bootstrap rule"
    );

    // Clause 3 — and nothing wider. A stranger with no approval and no
    // bootstrap entry is exactly as inert as it ever was.
    let stranger_id = member_id(8);
    let mut stranger = bootstrap(&stranger_id, &[stranger_id.as_str()]);
    let from_stranger = stranger
        .send(Tally(100))
        .expect("a tally is always enabled");
    assert_eq!(
        ask(&plane_a, &from_stranger, false),
        Verdict::Unauthorized,
        "the widened exemption reached past the folded admitted set"
    );
    a.receive(from_stranger);
    a.drain_ready();
    assert_eq!(total(&a), 11, "the stranger's operation was delivered");
    assert!(
        !a.tcsb()
            .matrix_clock()
            .is_admitted(index_of(&a, &stranger_id)),
        "an unadmitted principal entered the denominator"
    );

    // Clause 4 — the `!withdrawn` guard: a *revoked* bootstrap founder is out
    // of the exemption, so the widening cannot resurrect it. The founder
    // writes under a cut that already contains its own revocation — the
    // not-a-race case, which nothing may ever lift; an operation issued under
    // a *pre*-revocation cut would be `Fenced` instead, which is the racing
    // writer's due in both arms and is `lm1`'s subject, not this clause's.
    let withdraw = revocation_of(&plane_a, 1, 3);
    plane_a.apply(withdraw).expect("the revocation appends");
    a.drain_ready();
    let mut withdrawn = bootstrap(&unapproved_id, &members);
    let from_withdrawn = withdrawn
        .send_in_context(Tally(50), plane_a.gref(), Vec::new())
        .expect("a tally is always enabled");
    assert_eq!(
        ask(&plane_a, &from_withdrawn, true),
        Verdict::Unauthorized,
        "a withdrawn bootstrap founder slipped back in through the exemption"
    );
    assert!(
        !a.tcsb()
            .matrix_clock()
            .is_admitted(index_of(&a, &unapproved_id)),
        "a revoked founder still constrains the frontier"
    );
}

// ---------------------------------------------------------------------------
// lm4 — the differential: one seeded workload, both arms, zero drift.
// ---------------------------------------------------------------------------

/// SplitMix64 — the suites' own reproducible generator, copied here for the
/// same reason `moirai-governance/src/testkit.rs` copied it from the network
/// crate: reproducibility without a dependency.
struct Rng {
    state: u64,
}

impl Rng {
    const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next_u64() % n as u64) as usize
    }
}

/// lm4, from the D2-lite ablation plan.
///
/// Setup: a seeded workload — admissions, revocations, delayed governance
/// propagation, model traffic, and a scripted fence-and-tie epilogue — driven
/// over three governed replicas, with every observable renamed into
/// seed-space (writer *n*, not this arm's spelling of writer *n*'s identity)
/// and appended to a transcript. The workload contains, by construction, no
/// forgery and no duplicated identity: those are the two input classes where
/// the arms differ *on purpose*, and they have their own tests (`lm3`,
/// `lm2`).
///
/// Asserted: the transcript equals the same pinned literal in **both** arms.
/// The pin was harvested from the crypto arm — the shipped, already-validated
/// plane — so the lite arm passing against it is L-A1's drift half: at
/// structurally corresponding heads (heads are matched by workload position;
/// their values differ across arms by the encoding domain, which is `lu1`),
/// the lite gate computes exactly the verdicts, admitted sets, hold counts
/// and delivery totals the full gate computes. Falsified by: one transcript
/// character differing between the arms — a cfg that cut too deep or too
/// shallow, a retype that changed an ordering, a widened arm that widened
/// something else.
#[test]
fn the_lite_and_full_gates_agree_on_every_verdict_at_equal_heads() {
    for (seed, pinned) in TRANSCRIPTS {
        let transcript = differential_transcript(*seed);
        assert_eq!(
            &transcript, pinned,
            "seed {seed:#x}: the two arms' verdicts have drifted apart \
             (this arm's transcript on the left, the pinned crypto-arm \
             transcript on the right)"
        );
    }
}

/// The pinned transcripts, one per seed, harvested from the crypto arm.
const TRANSCRIPTS: &[(u64, &str)] = &[
    (0x11D2_11FE_0000_0001, TRANSCRIPT_1),
    (0x11D2_11FE_0000_0002, TRANSCRIPT_2),
];

const TRANSCRIPT_1: &str = "r0 g5 | p0 adm=100 held=0 pend=0 q=1 | p1 adm=100 held=0 pend=0 q=1 | p2 adm=100 held=0 pend=0 q=1\n\
     r1 g6 | p0 adm=110 held=0 pend=0 q=3 | p1 adm=110 held=0 pend=0 q=3 | p2 adm=100 held=2 pend=0 q=1\n\
     r2 d6 | p0 adm=100 held=0 pend=0 q=4 | p1 adm=100 held=0 pend=0 q=4 | p2 adm=100 held=0 pend=0 q=4\n\
     r3 g5 | p0 adm=100 held=0 pend=0 q=6 | p1 adm=100 held=0 pend=0 q=6 | p2 adm=100 held=0 pend=0 q=6\n\
     r4 g6 | p0 adm=100 held=0 pend=0 q=9 | p1 adm=100 held=1 pend=0 q=8 | p2 adm=100 held=1 pend=0 q=8\n\
     r5 d7 | p0 adm=100 held=0 pend=0 q=11 | p1 adm=100 held=0 pend=0 q=11 | p2 adm=100 held=0 pend=0 q=11\n\
     r6 -- | p0 adm=100 held=0 pend=0 q=14 | p1 adm=100 held=0 pend=0 q=14 | p2 adm=100 held=0 pend=0 q=14\n\
     r7 -- | p0 adm=100 held=0 pend=0 q=17 | p1 adm=100 held=0 pend=0 q=17 | p2 adm=100 held=0 pend=0 q=17\n\
     fence pre=Fenced post=Survived | p0 held=0 pend=0 q=23\n";
const TRANSCRIPT_2: &str = "r0 -- | p0 adm=000 held=0 pend=0 q=1 | p1 adm=000 held=0 pend=0 q=1 | p2 adm=000 held=0 pend=0 q=1\n\
     r1 g5 | p0 adm=100 held=0 pend=0 q=4 | p1 adm=100 held=0 pend=0 q=4 | p2 adm=000 held=2 pend=0 q=2\n\
     r2 -- | p0 adm=100 held=0 pend=0 q=6 | p1 adm=100 held=0 pend=0 q=6 | p2 adm=000 held=4 pend=0 q=2\n\
     r3 d7 | p0 adm=100 held=0 pend=0 q=8 | p1 adm=100 held=0 pend=0 q=8 | p2 adm=000 held=5 pend=0 q=3\n\
     r4 d5 | p0 adm=000 held=0 pend=0 q=10 | p1 adm=100 held=2 pend=0 q=8 | p2 adm=000 held=0 pend=0 q=10\n\
     r5 -- | p0 adm=000 held=0 pend=0 q=11 | p1 adm=000 held=0 pend=0 q=11 | p2 adm=000 held=0 pend=0 q=11\n\
     r6 -- | p0 adm=000 held=0 pend=0 q=12 | p1 adm=000 held=0 pend=0 q=12 | p2 adm=000 held=0 pend=0 q=12\n\
     r7 d6 | p0 adm=000 held=0 pend=0 q=14 | p1 adm=000 held=0 pend=0 q=14 | p2 adm=000 held=1 pend=0 q=13\n\
     fence pre=Fenced post=Survived | p0 held=0 pend=0 q=20\n";

fn differential_transcript(seed: u64) -> String {
    let mut rng = Rng::new(seed);
    let mut out = String::new();
    let genesis = founding();

    // Three governed replicas, all bootstrap founders, all admitted in G as
    // administrators so the fold has quorums to count.
    let ids = [member_id(1), member_id(2), member_id(3)];
    let members: Vec<&str> = ids.iter().map(String::as_str).collect();
    let (admissions, _) = {
        let scratch = SharedPlane::from_genesis(genesis.clone());
        let ops: Vec<SignedGovOp> = [2u8, 3]
            .iter()
            .map(|subject| {
                let op = approval_of(&scratch, 1, *subject, Role::Admin);
                scratch.apply(op.clone()).expect("the admission appends");
                op
            })
            .collect();
        (ops, scratch)
    };

    let mut nodes = Vec::new();
    let mut planes = Vec::new();
    for id in &ids {
        let (node, plane) = governed_with(id, &members, &genesis, &admissions);
        nodes.push(node);
        planes.push(plane);
    }

    // Governance ops are minted as one chain off plane 0 — the founder's —
    // and reach planes 1 and 2 with seeded delay, so the replicas genuinely
    // disagree about the governance frontier mid-workload.
    let mut queues: [Vec<SignedGovOp>; 2] = [Vec::new(), Vec::new()];
    let subjects: [u8; 3] = [5, 6, 7];

    for round in 0..8 {
        out.push_str(&format!("r{round}"));

        // One governance act per round, about a subject that is never one of
        // the three writers, so model traffic keeps flowing whatever happens.
        let subject = subjects[rng.below(subjects.len())];
        let act = match rng.below(3) {
            0 => Some((
                'g',
                subject,
                approval_of(&planes[0], 1, subject, Role::Member),
            )),
            1 => Some(('d', subject, revocation_of(&planes[0], 1, subject))),
            _ => None,
        };
        match act {
            Some((tag, subject, op)) => {
                out.push_str(&format!(" {tag}{subject}"));
                planes[0].apply(op.clone()).expect("the chain appends");
                queues[0].push(op.clone());
                queues[1].push(op);
            }
            None => out.push_str(" --"),
        }

        // Seeded propagation: each lagging plane flushes its queue or not.
        for (lag, queue) in queues.iter_mut().enumerate() {
            if rng.below(2) == 1 {
                for op in queue.drain(..) {
                    planes[lag + 1].apply(op).expect("a delayed op appends");
                }
            }
        }

        // Model traffic: a seeded subset of writers write under their own
        // plane's current cut — so a receiver whose plane lags a writer's
        // holds the operation until the governance arrives, and the
        // transcript exercises the buffer as well as the mask.
        let mut messages = Vec::new();
        for (at, node) in nodes.iter_mut().enumerate() {
            if rng.below(3) > 0 {
                messages.push(
                    node.send_in_context(Tally(1), planes[at].gref(), Vec::new())
                        .expect("a tally is always enabled"),
                );
            }
        }
        for message in &messages {
            for node in nodes.iter_mut() {
                if node.id() != message.event().id().origin_id() {
                    node.receive(message.clone());
                }
            }
        }
        for node in nodes.iter_mut() {
            node.drain_ready();
        }

        // The record, in seed-space: per replica, the subjects its plane
        // admits, and what its delivery path shows.
        for (at, (node, plane)) in nodes.iter().zip(&planes).enumerate() {
            let admitted: String = subjects
                .iter()
                .map(|s| {
                    if plane.read().admits_principal(&member_id(*s)) {
                        '1'
                    } else {
                        '0'
                    }
                })
                .collect();
            let stability = node.stability();
            out.push_str(&format!(
                " | p{at} adm={admitted} held={} pend={} q={}",
                stability.held,
                stability.pending,
                total(&node)
            ));
        }
        out.push('\n');
    }

    // The epilogue: every plane catches up, then the fence path runs once,
    // scripted — writer 3 is revoked, its racing operation is fenced at
    // writer 1's replica and tied back in by writer 2 — so the differential
    // covers the fence verdicts as well as the mask and the buffer.
    for (lag, queue) in queues.iter_mut().enumerate() {
        for op in queue.drain(..) {
            planes[lag + 1].apply(op).expect("a delayed op appends");
        }
    }

    let revoke = revocation_of(&planes[0], 1, 3);
    planes[0]
        .apply(revoke.clone())
        .expect("the revocation appends");
    let racing = nodes[2]
        .send_in_context(Tally(5), planes[2].gref(), Vec::new())
        .expect("a tally is always enabled");
    // Writer 2 hears the racing operation before its plane hears the
    // revocation, and delivers it.
    let racing_clone = racing.clone();
    nodes[1].receive(racing_clone);
    nodes[1].drain_ready();
    // Writer 1 applies the revocation first, then is offered the operation.
    nodes[0].drain_ready();
    nodes[0].receive(racing.clone());
    nodes[0].drain_ready();
    out.push_str(&format!("fence pre={:?}", ask(&planes[0], &racing, true)));
    let tie = nodes[1].send(Tally(1)).expect("a tally is always enabled");
    nodes[0].receive(tie);
    nodes[0].drain_ready();
    out.push_str(&format!(" post={:?}", ask(&planes[0], &racing, true)));
    let s0 = nodes[0].stability();
    out.push_str(&format!(
        " | p0 held={} pend={} q={}\n",
        s0.held,
        s0.pending,
        total(&nodes[0])
    ));
    out
}

// ---------------------------------------------------------------------------
// lm6 — the seam the master merge owes.
// ---------------------------------------------------------------------------

/// lm6, from the D2-lite ablation plan — an executable statement of the
/// composition seam, in the `gu3b` convention of ignoring a test as a bug
/// report.
///
/// The lite plane's whole contribution to liveness is the denominator:
/// `CommitmentProtocol::members()` on `master` counts every replica the
/// Resolver has ever heard of (`protocol.rs:68+`), so a revoked or dead
/// replica inflates `quorum()` forever — the minority-fold hole of note 27.
/// The composition the design commits to feeds the folded admitted set into
/// the commitment protocol's member source at the `CommitFrontier::new`
/// seam (`commit_log.rs:70-73`), so that `quorum()`'s denominator shrinks
/// when the plane revokes and a frontier blocked by the revoked replica's
/// silence advances.
///
/// The commitment module exists only on `master` and this plane only on
/// `akira/governance-plane`, so the assertion below stops where the seam
/// does: it proves the plane's half — the folded admitted set shrinks and is
/// available as the strings the Resolver interns — and then fails, loudly,
/// where the merge's half should begin. Un-ignore it after the merge and
/// finish it against `CommitmentProtocol`.
#[test]
#[ignore = "the commitment module lives on master and the plane on the branch; this test targets their merge"]
fn the_commitment_denominator_shrinks_when_the_plane_revokes() {
    let genesis = founding();
    let (admissions, revocations) = admissions_then_revocations(&genesis, &[2, 3, 4], &[4]);
    let plane = SharedPlane::from_genesis(genesis);
    for op in &admissions {
        plane.apply(op.clone()).expect("the admission appends");
    }

    let admitted_before: Vec<String> = [1u8, 2, 3, 4]
        .iter()
        .map(|s| member_id(*s))
        .filter(|id| plane.read().admits_principal(id))
        .collect();
    assert_eq!(admitted_before.len(), 4, "the fold admitted the cluster");

    plane
        .apply(revocations[0].clone())
        .expect("the revocation appends");
    let admitted_after: Vec<String> = [1u8, 2, 3, 4]
        .iter()
        .map(|s| member_id(*s))
        .filter(|id| plane.read().admits_principal(id))
        .collect();
    assert_eq!(
        admitted_after.len(),
        3,
        "the plane's half of the seam: the folded admitted set shrinks with \
         the revocation, and these strings are what the merge must intern \
         into the commitment protocol's member source"
    );

    panic!(
        "the merge's half is unbuildable on this branch: feed the folded \
         admitted set into CommitmentProtocol::members() at the \
         CommitFrontier::new seam (commit_log.rs:70-73) and assert that \
         quorum()'s denominator is {} rather than {}, and that a commit \
         frontier previously blocked by the revoked replica's silence \
         advances",
        admitted_after.len(),
        admitted_before.len()
    );
}
