//! The plane boundary, exercised on replicas rather than on constructed types.
//!
//! Level 2 of the D2 validation plan: real `Replica` values, a real governance
//! plane behind each one's admission gate, and no sockets, no containers and no
//! clock. Every test here runs in process and none of them can print
//! `E2E-SKIP`, which is the property M2's gate was split out to have.
//!
//! # Ported to the v0.7 model plane (DT.12b, vault `spec/items/DT.12b.md`)
//!
//! This is `moirai-crdt/tests/governance_plane.rs` at `eab1c73` (27 tests),
//! read through git and ported by the validator to the v0.7 API of
//! `akira/detune-component`, as an oracle file of the governance crate. Every
//! test keeps its name, its scenario and its assertions, with these registered
//! changes and no others (the spec, section "Port ledger", lists them test by
//! test):
//!
//! - P-API, the v0.7 API: `ReplicatedDataType` in place of `PureCRDT`; every
//!   replica bootstraps into one shared log id (`LOG`), since a v0.7 replica
//!   that mints its own refuses every other log's frames; `query(&Read)`;
//!   `Event::governed` and a log id on `EventMessage::new`; the member table is
//!   a `SharedInterner`, read through `lock_interner`; a receiver's authorship
//!   and name are recomputed through `attest_for` with the log id, the entry
//!   point every governed `Tcsb` uses (note 28 section 2.2); `Node::new(id)`,
//!   which v0.7 does not have, is a bootstrap with the id alone.
//! - P-FOUNDERS, the governed bootstrap rule (note 28 section 4.1, decided by
//!   Cam on 2026-10-10): every governed log's unsigned exemption covers its own
//!   id alone, so an unsigned static founder ("a", "b") is no admitted writer
//!   on a governed v0.7 log. Where such founders were the writers of a test
//!   (gm1, gm2, gm2b, gm3, gm3b, gm4, gm8, gm9 and the hold-naming test), they
//!   are key-named principals (seeds 10, 11, 12) approved by the founder in a
//!   chain that every plane of the test applies before it starts
//!   (`founding_roster`): every static founder `eab1c73` counted, so "c" too
//!   where the list was {a, b, c}; everything after that line is unchanged.
//! - P-JOINER, one fixture: gm4's state-transfer clause adopts into a joiner
//!   governed by its own plane holding the founders' roster, since a v0.7
//!   joiner takes every row's denominator from its own view at installation
//!   (note 28 section 3.6, step 14) and an always-admit joiner counts every
//!   row; the clause's assertions are unchanged.
//! - P-EXEMPTION, one assertion the same decision supersedes: gm4b
//!   (`the_bootstrap_door_is_the_stated_exemption_and_nothing_wider`) asserted
//!   that every static founder counts, approved in G or not. Under the own-id
//!   rule an unapproved static founder is masked; the test now asserts that,
//!   with the approved founders counted and the stranger still masked.
//! - The gate's observables are those of `eab1c73`, which the port of the gate
//!   brings to v0.7 with it: `StabilitySnapshot::held` and `dropped_holds`,
//!   `known_replicas` and `stable_version` over the counted rows, the test
//!   accessors `held()` and `held_len()`, `MatrixClock::min_over`, and
//!   `Replica::adopt` returning `Result<(), AdoptRefused>`.
//!
//! # Amended by DT.18 (vault `spec/items/DT.18.md`, section "Amendment")
//!
//! - P-O8, two assertions Cam's decision O8 supersedes (vault `6eb91a3`; note
//!   28 section 2.5; note 30 section 7): a permanently refuted model signature
//!   is refused before it occupies a hold slot. `a_gref_rewritten_in_flight_is_refused`
//!   asserted `held == 1` ("and it was kept, not dropped") and
//!   `a_signature_under_another_principals_id_is_refused` asserted `held == 1`
//!   for a frame whose signature is refuted; both now assert `held == 0`. The
//!   non-delivery assertions and the controls are unchanged; keeping a correctly
//!   signed operation the gate cannot admit yet is still asserted elsewhere in
//!   this file (gm1, gm2, the refused-transfer test) and by DT.12a and DT.12b.
//!
//! # What the gate is, restated so a reader can check the tests against it
//!
//! A model operation carries a *gref*: the list of governance heads its writer
//! had applied when it issued the operation. A receiver whose governance plane
//! holds every named head can judge the operation and deliver it. A receiver
//! that is missing one holds the operation — it does not drop it, because a
//! drop would destroy honest work over transient lag, and it does not admit it,
//! because that is precisely the replica a revoked writer's work would slip
//! past. Held operations live in a third map beside the inbox and the outbox,
//! so `pull` and `snapshot` cannot relay them, and holding one operation from
//! an origin holds that origin's whole later sequence, so nobody syncing
//! through the holder is handed a gap.
//!
//! # Why the fixture operation is defined here
//!
//! The gate never reads a model operation's content — it cannot, the request it
//! is handed carries no payload — so the log type is arbitrary and the smallest
//! one keeps the assertions about delivery rather than about convergence. It is
//! declared in this file rather than borrowed from the crate because `gm3b`
//! puts a snapshot through `serde_json`.

// Crypto arm only: every fixture in this file is built from an Ed25519
// keypair, and the lite governance build strips that module. The lite arm's
// level-2 tests are the `lm*` family in `tests/governance_ablation.rs`, which
// shares the scenarios that carry over and states the ones that change.
#![cfg(feature = "crypto")]

use std::{collections::BTreeSet, convert::Infallible};

use serde::{Deserialize, Serialize};

use moirai_governance::{
    FenceEntry, GovOp, ModelSigner, PlaneHost, SharedPlane, SignedGovOp, Subject,
    key::{PublicKey, ReplicaKeypair, SEED_LENGTH},
    policy::{Credential, Policy, Role, TieBreak},
    resolve::Resolution,
    session::GenesisCertificate,
    verdict::Verdict,
    view::GovView,
};
#[path = "dt164/side.rs"]
mod side;
use side::{Bootstrap, Kept, LogId, Stability};
use moirai_protocol::{
    broadcast::{
        internalizer::{Interner, lock_interner},
        message::EventMessage,
        tcsb::Tcsb,
    },
    clock::{
        matrix_clock::MatrixClock,
        version_vector::{Seq, Version},
    },
    crdt::{
        eval::Eval,
        query::{QueryOperation, Read},
        replicated_data_type::CausalCompaction,
    },
    event::{Event, id::EventId},
    governance::{
        admission::{Admission, AdmissionRequest},
        gref::Gref,
        hash::{HASH_LEN, Hash},
        signature::{Authorship, EventAuthenticator},
    },
    replica::{IsReplica, Replica, ReplicaIdx},
    state::{po_log::VecLog, unstable_state::IsUnstableCore},
};

/// A signed integer contributed to a running total.
///
/// Nothing about it is governance-aware, which is the point: no CRDT operation
/// type in this workspace gains a governance variant, and the gate reads the
/// envelope rather than the payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Tally(i64);

/// Every contribution survives: nothing here is ever redundant, so the
/// rendered value is the sum of the whole log and a missing delivery is
/// visible as an arithmetic difference rather than as a shape change.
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
    LogId::from_bytes_named([0x6D; 16], "governance-plane")
}

/// The rendered total (P-API: `query` takes the query by reference).
fn total(replica: &Node) -> i64 {
    replica.query(&Read::<i64>::new())
}

/// A replica with no history and no member but itself, which is what
/// `Replica::new` built at `eab1c73` (P-API).
fn fresh_node(id: &str) -> Node {
    Node::bootstrap_with_log_id(id.to_string(), &[id], log_id())
}

fn keypair(seed: u8) -> ReplicaKeypair {
    ReplicaKeypair::from_seed(&[seed; SEED_LENGTH])
}

/// A cluster's founding certificate. Deterministic in the founder's key, so
/// every replica below opens the same session without one having to be handed
/// the other's copy.
fn genesis(founder: &ReplicaKeypair) -> GenesisCertificate {
    GenesisCertificate::create(founder, "cea-crdt", Policy::default())
}

/// A replica bootstrapped into the static member list and put behind its own
/// governance plane.
///
/// One plane per replica, not one shared by all of them: the whole question
/// these tests ask is what a replica does when its governance state is *behind*
/// somebody else's, and a shared plane would make that unobservable. Sharing
/// one plane between several logs on one replica is the amortization claim and
/// belongs to its own milestone.
fn governed(id: &str, members: &[&str], genesis: &GenesisCertificate) -> (Node, SharedPlane) {
    let plane = SharedPlane::from_genesis(genesis.clone());
    let mut replica = bootstrap(id, members);
    replica.set_oracle(plane.oracle());
    (replica, plane)
}

/// An ungoverned replica: the always-admit default, which is every replica in
/// the workspace that has not been handed a plane.
///
/// It still signs, when its id names a key. Holding a signing identity and
/// judging other replicas are separate capabilities — see
/// [`Replica::set_authenticator`] — and a principal that did not sign what it
/// sent would be refused by every governed peer it wrote to, which would make
/// these fixtures fail for a reason that has nothing to do with what they test.
fn ungoverned(id: &str, members: &[&str]) -> Node {
    bootstrap(id, members)
}

/// Bootstrap a replica and give it the signing identity its id names.
///
/// The one place every fixture in this file is built, so that the rule cannot be
/// applied to half of them. Under D2 a replica id *is* an Ed25519 public key's
/// display form, so a replica named by key has to sign as that key — a claimed
/// id with no key behind it is exactly what the gate now refuses. A replica
/// named `"a"` signs nothing, deliberately: no key spells `"a"`.
fn bootstrap(id: &str, members: &[&str]) -> Node {
    let mut replica = Node::bootstrap_with_log_id(id.to_string(), members, log_id());
    // Every fixture gets an authenticator, and only some of them get a key.
    // Checking a signature needs no secret, so a replica whose id no key spells
    // still holds its peers to the same standard.
    let signer = identity_of(id).map_or_else(ModelSigner::verifier, ModelSigner::new);
    replica.set_authenticator(Box::new(signer), log_id().as_str());
    replica
}

/// The keypair behind a fixture's replica id, when the id names one.
///
/// A search over the seed range this file uses rather than a parameter threaded
/// through every helper, so that no call site can be the one that forgot. A miss
/// is the ordinary answer for a bootstrap name and is not a failure.
fn identity_of(id: &str) -> Option<ReplicaKeypair> {
    (0u8..=32)
        .map(keypair)
        .find(|key| key.public().display_id() == id)
}

/// Sign an admission against a plane's current heads *without* applying it, so
/// that the same operation can be given to one replica and withheld from
/// another.
fn admission(plane: &SharedPlane, admin: &ReplicaKeypair, principal: u8) -> SignedGovOp {
    approval(plane, admin, principal, Role::Member)
}

/// The same, for a role other than `Member`.
///
/// Split out rather than folded into [`admission`] because the audit replica
/// needs `Role::Observer` and nothing else does: a principal admitted under
/// that role holds the governance stream and occupies no model log, which is
/// the distinction `gm11` rests on.
fn approval(plane: &SharedPlane, admin: &ReplicaKeypair, principal: u8, role: Role) -> SignedGovOp {
    SignedGovOp::sign(
        GovOp::Approve {
            principal: keypair(principal).public(),
            role,
            credential: Credential::Human,
        },
        plane.gref().heads().to_vec(),
        admin,
    )
}

/// Sign a revocation against a plane's current heads without applying it.
fn revocation(plane: &SharedPlane, admin: &ReplicaKeypair, principal: u8) -> SignedGovOp {
    SignedGovOp::sign(
        GovOp::Revoke {
            principal: keypair(principal).public(),
        },
        plane.gref().heads().to_vec(),
        admin,
    )
}

// -----------------------------------------------------------------------------
// P-FOUNDERS: the static founders of eab1c73's fixtures, as approved principals
// -----------------------------------------------------------------------------

/// The seeds standing for eab1c73's unsigned static founders "a", "b" and "c".
const FA: u8 = 10;
const FB: u8 = 11;
const FC: u8 = 12;

/// The founder's approvals of `seeds` as Members, signed in a chain off a
/// scratch plane, so that every plane given them holds byte-identical
/// operations and the same heads.
fn founding_roster(
    certificate: &GenesisCertificate,
    founder: &ReplicaKeypair,
    seeds: &[u8],
) -> Vec<SignedGovOp> {
    let scratch = SharedPlane::from_genesis(certificate.clone());
    seeds
        .iter()
        .map(|seed| {
            let op = admission(&scratch, founder, *seed);
            scratch
                .apply(op.clone())
                .expect("a founding approval appends");
            op
        })
        .collect()
}

/// The display ids of `seeds`.
fn ids(seeds: &[u8]) -> Vec<String> {
    seeds.iter().map(|seed| member_id(*seed)).collect()
}

fn refs(ids: &[String]) -> Vec<&str> {
    ids.iter().map(String::as_str).collect()
}

/// [`governed`] for a founder of `members`, with the founding roster applied
/// to its plane and its gate drained, before the test's own first line.
fn founded(
    seed: u8,
    members: &[u8],
    certificate: &GenesisCertificate,
    roster: &[SignedGovOp],
) -> (Node, SharedPlane) {
    let members = ids(members);
    let (mut replica, plane) = governed(&member_id(seed), &refs(&members), certificate);
    for op in roster {
        plane
            .apply(op.clone())
            .expect("the founding roster appends");
    }
    replica.drain_ready();
    (replica, plane)
}

/// Every event a replica is holding or relaying, which is where the two
/// governance fields have to still be found.
fn stored(replica: &Node, wanted: i64) -> Option<&Event<Op>> {
    replica
        .tcsb()
        .outbox()
        .chain(replica.tcsb().held())
        .find(|event| event.op().0 == wanted)
}

/// A principal's replica id under D2, which is its public key's display form.
///
/// The two planes meet at this string: the model plane interns it as a
/// matrix-clock column, the governance plane folds the key it spells. A test
/// that names a replica `"j"` and then approves a keypair has approved somebody
/// else, and the column would stay masked for a reason that looks like a bug.
fn member_id(seed: u8) -> String {
    keypair(seed).public().display_id()
}

/// One round of honest work between two replicas: each writes, each delivers
/// the other's write.
///
/// A round is what moves a frontier at all. A single one-way send cannot: a
/// column is stable only once every admitted row acknowledges it, so somebody
/// has to write *back*.
fn exchange(one: &mut Node, other: &mut Node) {
    let from_one = one.send(Tally(1)).expect("a tally is always enabled");
    other.receive(from_one);
    let from_other = other.send(Tally(1)).expect("a tally is always enabled");
    one.receive(from_other);
}

/// One round of honest work across a whole cluster: everyone writes, everyone
/// delivers everyone else's write.
fn mesh_round(nodes: &mut [Node]) {
    let messages: Vec<_> = nodes
        .iter_mut()
        .map(|node| node.send(Tally(1)).expect("a tally is always enabled"))
        .collect();
    for (from, message) in messages.iter().enumerate() {
        for (to, node) in nodes.iter_mut().enumerate() {
            if from != to {
                node.receive(message.clone());
            }
        }
    }
}

/// The rows this replica counts, in index order.
fn admitted_indices(replica: &Node) -> Vec<ReplicaIdx> {
    let clock = replica.tcsb().matrix_clock();
    let len = replica.tcsb().interner().resolver().len();
    (0..len)
        .map(ReplicaIdx)
        .filter(|idx| clock.is_admitted(*idx))
        .collect()
}

/// Where a replica id sits in this replica's index space.
fn index_of(replica: &Node, id: &str) -> ReplicaIdx {
    replica.tcsb().interner()
        .get(&moirai_protocol::replica::ReplicaId::from(id.to_string()))
        .unwrap_or_else(|| panic!("{id} was never interned here"))
}

/// The frontier the admitted rows imply, computed without touching the mask.
///
/// This is `gm8`'s reference: a clock containing *only* the admitted rows, and
/// the deprecated [`MatrixClock::column_wise_min`] over it — a full
/// unconditional scan with no floor, no incremental shortcut and no opinion
/// about admission. Answered as `(replica id, seq)` pairs, because the
/// reference clock's index space contains only the admitted members and the
/// replica's contains everybody; the ids are the common language.
#[expect(
    deprecated,
    reason = "the unmasked full scan is exactly what makes this an independent \
              reference, in the same discipline as the in-crate tests"
)]
fn reference_frontier(replica: &Node) -> Vec<(String, Seq)> {
    let clock = replica.tcsb().matrix_clock();
    let resolver = replica.tcsb().interner().resolver().clone();
    let admitted = admitted_indices(replica);

    let mut interner = Interner::new();
    for idx in &admitted {
        interner.intern(
            resolver
                .resolve(*idx)
                .expect("an admitted index resolves in its own resolver"),
        );
    }
    let reference_resolver = interner.resolver().clone();

    let mut reference = MatrixClock::new(ReplicaIdx(0), reference_resolver.clone());
    for (row, source_row) in admitted.iter().enumerate() {
        let mut version = Version::new(ReplicaIdx(row), reference_resolver.clone());
        for (col, source_col) in admitted.iter().enumerate() {
            let seq = clock
                .version_by_idx(*source_row)
                .map_or(0, |entries| entries.seq_by_idx(*source_col));
            version.set_by_idx(ReplicaIdx(col), seq);
        }
        reference.set_by_idx(ReplicaIdx(row), version);
    }

    let min = reference.column_wise_min();
    admitted
        .iter()
        .enumerate()
        .map(|(col, idx)| {
            let id = resolver
                .resolve(*idx)
                .expect("an admitted index resolves in its own resolver")
                .to_string();
            (id, min.seq_by_idx(ReplicaIdx(col)))
        })
        .collect()
}

/// `gm8`'s equality, at one replica: the frontier the delivery path computed
/// against the frontier the admitted rows imply.
fn assert_frontier_is_the_admitted_minimum(replica: &Node) {
    assert_eq!(
        replica.stability().stable_version,
        reference_frontier(replica),
        "the frontier is not the minimum over the admitted rows"
    );
}

/// The four ways a replica index arrives from the wire, which are the four
/// doors `gm4` walks.
#[derive(Clone, Copy, Debug)]
enum Door {
    /// An event from the stranger itself.
    Event,
    /// A bare sync request from the stranger, carrying no operation at all.
    SyncRequest,
    /// A batch from the stranger.
    Batch,
    /// The stranger is merely *named* in a third party's resolver, and the
    /// receiver's translation interns every id it finds there.
    ThirdPartyResolver,
}

/// Let `receiver` hear of `stranger` through one door, and no other.
fn hear_the_stranger(door: Door, receiver: &mut Node, relay: &mut Node, stranger: &mut Node) {
    match door {
        Door::Event => {
            let message = stranger.send(Tally(1)).expect("a tally is always enabled");
            receiver.receive(message);
        }
        Door::SyncRequest => {
            receiver.pull(stranger.since());
        }
        Door::Batch => {
            let batch = stranger.pull(receiver.since());
            receiver.receive_batch(batch);
        }
        Door::ThirdPartyResolver => {
            // The relay hears the stranger directly; the receiver hears only
            // the relay, whose resolver now names the stranger. Introduced
            // through a sync request, so that the stranger contributes no
            // causal dependency to what the relay says next.
            relay.pull(stranger.since());
            let onward = relay.send(Tally(1)).expect("a tally is always enabled");
            receiver.receive(onward);
        }
    }
}

/// gm4, from the D2 validation plan.
///
/// Setup: a stranger is heard through each of the four wire doors in turn, with
/// no `approve` for it anywhere in G.
///
/// Asserted, in the terms a mask can satisfy and an unmasked implementation
/// cannot: the stranger contributes no constraint to the stable version,
/// `known_replicas` does not grow, and the frontier keeps advancing while the
/// founders write.
///
/// # Why not "it has no column"
///
/// Because that is an assertion the implementation cannot meet.
/// `MatrixClock::add_replica` asserts that an index is a position, the matrix is
/// dense, and there is no `remove_replica` anywhere in the workspace.
/// Redesigning `ReplicaIdx` is out of scope on a branch that has to stay
/// rebasable, so an unapproved principal *does* occupy a column and the claim
/// is that the column is inert. The test asserts the column exists and is
/// masked, which is a stronger and more honest statement than pretending it is
/// absent.
///
/// Falsified by: `known_replicas` growing, or the frontier stalling on the
/// stranger's silence — the silent-member phenomenon arriving through the
/// ungoverned door. The stall is what an unmasked build produces at every one
/// of these four doors:  the stranger's row breaks the column scan with
/// `min_value = previous`, permanently.
#[test]
fn an_unapproved_principal_constrains_nothing() {
    for door in [
        Door::Event,
        Door::SyncRequest,
        Door::Batch,
        Door::ThirdPartyResolver,
    ] {
        let founder = keypair(1);
        let certificate = genesis(&founder);
        // P-FOUNDERS: the founders of this test, approved before its first line.
        let roster = founding_roster(&certificate, &founder, &[FA, FB]);
        let (mut a, _plane_a) = founded(FA, &[FA, FB], &certificate, &roster);
        let (mut b, _plane_b) = founded(FB, &[FA, FB], &certificate, &roster);
        // Named by its key, so that this test fails for the reason it is about:
        // an id that could never be approved would be masked whatever the
        // governance plane said.
        let stranger_id = member_id(7);
        let mut stranger = ungoverned(&stranger_id, &[&stranger_id]);

        // The frontier is already moving before the stranger appears, so a
        // stall afterwards is a stall and not a session that never started.
        exchange(&mut a, &mut b);
        let before = a.stability();
        assert!(before.stable_prefix > 0, "the founders are not writing");

        hear_the_stranger(door, &mut a, &mut b, &mut stranger);

        // Heard, interned, given a column — and inert.
        let idx = index_of(&a, &stranger_id);
        assert!(
            !a.tcsb().matrix_clock().is_admitted(idx),
            "{door:?}: an unapproved principal entered the denominator"
        );
        assert!(
            a.tcsb().matrix_clock().is_valid(),
            "{door:?}: a mask must keep the matrix dense and square"
        );

        for _ in 0..2 {
            exchange(&mut a, &mut b);
        }
        let after = a.stability();

        assert!(
            after.stable_prefix > before.stable_prefix,
            "{door:?}: the frontier stalled on a principal nobody admitted \
             ({} -> {})",
            before.stable_prefix,
            after.stable_prefix
        );
        assert_eq!(
            after.known_replicas, before.known_replicas,
            "{door:?}: `known_replicas` grew on a principal with no approval \
             behind it"
        );
        assert_eq!(after.known_replicas, 2, "{door:?}: the two founders");
        assert!(
            after
                .stable_version
                .iter()
                .all(|(id, _)| id.as_str() != stranger_id),
            "{door:?}: the stranger constrains a column of the reported frontier"
        );

        // And the carve-out survives a state transfer. `Tcsb::adopt` rebuilds
        // interner, clock and stable version from a donor wholesale, and
        // `StateSnapshot`'s codec is hand-written so that the member-id list
        // travels once — which means it does not pick a new field up by derive.
        // A mask that stayed behind would be undone at every join, and the
        // transfer family would keep passing while `gm4` quietly stopped
        // meaning anything.
        //
        // P-JOINER (DT.12b): the joiner is governed by a plane of its own that
        // holds the founders' roster. At `eab1c73` it ran no plane and kept the
        // donor's mask, which the hand-written snapshot carried; on v0.7 the
        // mask is a replica's local bookkeeping and a joiner sets every row's
        // denominator from its own view at installation (note 28 section 3.6,
        // step 14), so an always-admit joiner counts every row, as an
        // ungoverned replica always has. The carve-out survives the join at a
        // governed joiner, which is the case the clause is about.
        let mut fresh = fresh_node("fresh");
        let fresh_plane = SharedPlane::from_genesis(certificate.clone());
        for op in &roster {
            fresh_plane
                .apply(op.clone())
                .expect("the founding roster appends");
        }
        fresh.set_oracle(fresh_plane.oracle());
        fresh
            .try_adopt(a.snapshot(), a.log().clone())
            .expect("a fresh replica adopts");
        assert!(
            !fresh
                .tcsb()
                .matrix_clock()
                .is_admitted(index_of(&fresh, &stranger_id)),
            "{door:?}: the mask did not survive the state transfer"
        );
        assert_eq!(
            fresh.stability().known_replicas,
            3,
            "{door:?}: the two founders and the joiner itself, and not the \
             stranger the donor was masking"
        );
    }
}

/// gm4b, from the D2 validation plan.
///
/// Setup: a replica bootstrapped with a four-name static member list, of which
/// two have an `approve` in G and two do not. Then a fifth principal, equally
/// unapproved, heard on the wire.
///
/// Asserted: whichever answer the branch picks, the test states it. This branch
/// picks the trusted-founders answer, so all four bootstrapped members
/// constrain the frontier — including the two G has never heard of — and the
/// test records that as the exemption rather than discovering it. The fifth
/// principal is masked, which is the "and nothing wider" half: the exemption is
/// the bootstrap list and not a general amnesty for anyone unapproved.
///
/// Falsified by: behaviour that matches neither answer, which is what "we never
/// thought about bootstrap" looks like from outside.
///
/// # Why this door needs its own test
///
/// `Replica::bootstrap` interns the whole static member list and `Tcsb::new`
/// builds the clock from the resulting resolver, so the founders are in the
/// denominator before any governance operation exists and without any
/// `add_replica` call for a mask to intercept. A test that walks the six
/// `add_replica` sites never sees this door. Closing it means making genesis the
/// only bootstrap, which is a change to the join path rather than to governance
/// and belongs to a later branch.
///
/// # Port (DT.12b): P-EXEMPTION
///
/// That later branch is this one. Cam decided the governed bootstrap rule on
/// 2026-10-10 (note 28 section 4.1): every governed log's unsigned exemption
/// covers its own id alone, fixed at construction, and a row inherited from
/// the member table takes its denominator from the plane. At `eab1c73` this
/// test asserted "the bootstrap list is the stated exemption: every founder
/// counts, approved in G or not" and `known_replicas == 4`. Under the decided
/// rule the two founders G approved count, the two it never heard of are
/// masked, and `known_replicas == 2`; the "nothing wider" half is unchanged.
#[test]
fn the_bootstrap_door_is_the_stated_exemption_and_nothing_wider() {
    let founder = keypair(1);
    let certificate = genesis(&founder);

    // Four founders, all named by key so that G *could* have an opinion about
    // any of them. Two are approved; two are in the list and nowhere else.
    let approved = [member_id(2), member_id(3)];
    let unapproved = [member_id(4), member_id(5)];
    let members: Vec<&str> = approved
        .iter()
        .chain(unapproved.iter())
        .map(String::as_str)
        .collect();

    let (mut a, plane_a) = governed(&approved[0], &members, &certificate);
    for principal in [2, 3] {
        let approve = admission(&plane_a, &founder, principal);
        plane_a.apply(approve).expect("the admission appends");
    }
    a.drain_ready();

    for id in &approved {
        assert!(
            a.tcsb().matrix_clock().is_admitted(index_of(&a, id)),
            "a founder G approved does not count"
        );
    }
    // P-EXEMPTION: the static list is no exemption under a plane.
    for id in &unapproved {
        assert!(
            !a.tcsb().matrix_clock().is_admitted(index_of(&a, id)),
            "a static founder G never approved counts: the bootstrap list is still \
             an exemption, against the governed bootstrap rule"
        );
    }
    assert_eq!(
        a.stability().known_replicas,
        2,
        "the two approved founders are the denominator, and the two G never \
         heard of are not"
    );

    // And nothing wider. A fifth principal, no more approved than the two
    // founders G has never heard of, arriving through a wire door instead of
    // through the bootstrap list.
    let stranger_id = member_id(6);
    let mut stranger = ungoverned(&stranger_id, &[&stranger_id]);
    let message = stranger.send(Tally(1)).expect("a tally is always enabled");
    a.receive(message);

    assert!(
        !a.tcsb()
            .matrix_clock()
            .is_admitted(index_of(&a, &stranger_id)),
        "the exemption widened past the bootstrap list, which would make the \
         gate a formality"
    );
    assert_eq!(
        a.stability().known_replicas,
        2,
        "the denominator grew through a door the exemption does not cover"
    );
}

/// gm8, from the D2 validation plan.
///
/// Setup: a joiner admitted at different times at different replicas, with the
/// founders writing throughout, and the frontier sampled at every step.
///
/// Asserted: at each sample the frontier equals an independently computed
/// reference — a clock containing only the admitted rows, with the deprecated
/// unmasked [`MatrixClock::column_wise_min`] over it. That equality is what
/// discharges G-A7's folding half.
///
/// # The monotonicity half is a guard rail and discharges nothing
///
/// Stated plainly because it would otherwise look like a second assertion doing
/// second work. `column_wise_min_incremental` clones `last_svv` and breaks a
/// column scan with `min_value = previous` the moment it meets a row at or
/// below the baseline, so its result is monotone *by construction*, whatever
/// the mask does and whatever the governance plane says. The monotonicity
/// assertion below cannot fail against any implementation of the mask. Its
/// value is that it would catch someone replacing the incremental function with
/// a full rescan; it is not a test of M5.
///
/// # Where the equality legitimately does not hold, and why that is the point
///
/// Between the instant a replica admits the joiner and the instant the joiner
/// has caught up, the reference lies strictly *below* the frontier. That is not
/// a defect and the test asserts the inequality rather than papering over it:
/// the folding rule is floored at the last stable version and never retreats,
/// because `prune_outbox` has already deleted the events below it. Quantifying
/// over the enlarged set retroactively is exactly a retreat, and the function
/// that is allowed to express it is `min_over` — which is `gm9`, and which is
/// wired to nothing.
///
/// Falsified by: a frontier that differs from the reference at any sample where
/// the two are comparable, which is what a mask consulted in the wrong place or
/// at the wrong time produces.
#[test]
fn the_folding_frontier_is_exactly_the_minimum_over_the_admitted_rows() {
    let founder = keypair(1);
    let certificate = genesis(&founder);
    // P-FOUNDERS: the founders of this test, approved before its first line.
    let roster = founding_roster(&certificate, &founder, &[FA, FB]);
    let (mut a, plane_a) = founded(FA, &[FA, FB], &certificate, &roster);
    let (mut b, _plane_b) = founded(FB, &[FA, FB], &certificate, &roster);
    let joiner_id = member_id(9);
    let mut joiner = ungoverned(&joiner_id, &[&joiner_id]);

    let mut samples: Vec<usize> = Vec::new();

    // Phase one: two founders, nobody else, the ordinary case the mask must not
    // disturb.
    for _ in 0..2 {
        exchange(&mut a, &mut b);
        assert_frontier_is_the_admitted_minimum(&a);
        assert_frontier_is_the_admitted_minimum(&b);
        samples.push(a.stability().stable_prefix);
    }

    // Phase two: the joiner is heard on the wire with no approval behind it. Its
    // column exists at both founders and is inert at both, and the founders'
    // frontiers go on climbing — which is the observation an unmasked build
    // fails, because the joiner's row would stop every column scan dead.
    //
    // Heard through a sync request rather than through an operation, so that the
    // joiner keeps no history of its own: `adopt` in phase four is only sound
    // for a replica that has none, and a joiner that writes before it adopts is
    // a known separate defect this test must not be entangled with.
    a.pull(joiner.since());
    b.pull(joiner.since());
    assert!(
        !a.tcsb()
            .matrix_clock()
            .is_admitted(index_of(&a, &joiner_id))
    );
    assert!(
        !b.tcsb()
            .matrix_clock()
            .is_admitted(index_of(&b, &joiner_id))
    );

    for _ in 0..2 {
        exchange(&mut a, &mut b);
        assert_frontier_is_the_admitted_minimum(&a);
        assert_frontier_is_the_admitted_minimum(&b);
        samples.push(a.stability().stable_prefix);
    }
    assert!(
        samples.windows(2).all(|pair| pair[1] > pair[0]),
        "the frontier stopped advancing while both founders were writing: {samples:?}"
    );

    // Phase three: A applies the admission and B does not, which is the
    // "different times at different replicas" the plan asks for. A's denominator
    // gains a row that is behind; B's does not.
    let approve = admission(&plane_a, &founder, 9);
    plane_a
        .apply(approve.clone())
        .expect("the admission appends");
    a.drain_ready();
    assert!(
        a.tcsb()
            .matrix_clock()
            .is_admitted(index_of(&a, &joiner_id)),
        "applying the admission is the only route into the denominator, and it \
         did not take it"
    );
    assert!(
        !b.tcsb()
            .matrix_clock()
            .is_admitted(index_of(&b, &joiner_id)),
        "B admitted a principal it never heard an approval for"
    );

    // The reference at A now quantifies over the enlarged set and answers below
    // A's frontier, which the folding rule structurally cannot do. Asserted as
    // an inequality, in the direction the no-retreat contract fixes.
    let behind = reference_frontier(&a);
    let frontier = a.stability().stable_version;
    assert_ne!(
        behind, frontier,
        "the enlarged denominator changed nothing, so this sample proves nothing"
    );
    assert!(
        behind
            .iter()
            .zip(frontier.iter())
            .all(|((_, reference), (_, folded))| reference <= folded),
        "the folding frontier retreated below a version it had already reported \
         stable"
    );
    // B admitted nobody, so at B the equality still holds exactly.
    assert_frontier_is_the_admitted_minimum(&b);
    samples.push(a.stability().stable_prefix);

    // The joiner catches up: it takes A's state wholesale and then writes once,
    // so its row is no longer behind. A state transfer and not a delta sync,
    // because the founders' outbox has been pruned to the events above the
    // stable frontier and there is nothing left in it to replay — which is
    // exactly the condition compaction creates and the reason `adopt` exists.
    //
    // The equality is restored at A, over the enlarged member set, which is what
    // "the enlarged set governs operations delivered after the approval" looks
    // like from outside.
    joiner
        .try_adopt(a.snapshot(), a.log().clone())
        .expect("a fresh replica adopts");
    let from_joiner = joiner.send(Tally(1)).expect("a tally is always enabled");
    a.receive(from_joiner);
    exchange(&mut a, &mut b);
    assert_frontier_is_the_admitted_minimum(&a);
    assert_frontier_is_the_admitted_minimum(&b);
    samples.push(a.stability().stable_prefix);

    assert!(
        samples.windows(2).all(|pair| pair[1] >= pair[0]),
        "the frontier retreated, which the incremental scan cannot express and \
         which therefore means it is no longer the incremental scan: {samples:?}"
    );
}

/// gm9, from the D2 validation plan.
///
/// Setup: a constructed matrix clock with a known answer, plus a joiner
/// admitted concurrently with an epoch-closing event at a replica that has
/// merged both.
///
/// Asserted, in descending order of what each assertion is worth. First,
/// `min_over` returns the exact expected frontier for the constructed clock,
/// component by component rather than as an inequality. Second — and this is
/// the case that separates the two rules — when the merged set is strictly
/// larger than the admitted set the answer is strictly lower than the last
/// stable version, which is the retreat `column_wise_min_incremental`
/// structurally cannot express and therefore the proof that the deletion rule
/// is not the folding rule wearing a different name. Third, the query answers
/// "not stable" for an epoch close the folding rule has already called stable,
/// while the merged-set member has not acknowledged it. Fourth and cheapest,
/// nothing changed by asking.
///
/// # The byte-identity check is a regression guard and not the gate
///
/// `min_over` takes `&self`, so mutation is already a compile error and a test
/// that cannot fail is not a gate. The check below is worth keeping because a
/// later signature change would silently make it meaningful again; it is not
/// what the handover to Proposal E rests on. What that rests on is the second
/// and third assertions.
#[test]
fn the_deletion_query_answers_over_the_merged_set_and_can_answer_lower_than_the_folding_frontier() {
    // First: the exact answer, on a clock whose expected minimum can be written
    // down. Three members, three rows, and a member set supplied by the caller
    // rather than read from any mask.
    let mut interner = Interner::new();
    for id in ["a", "b", "c"] {
        interner.intern(&moirai_protocol::replica::ReplicaId::from(id.to_string()));
    }
    let resolver = interner.resolver().clone();
    let mut constructed = MatrixClock::new(ReplicaIdx(0), resolver.clone());
    for (row, values) in [[7, 5, 4], [6, 5, 2], [7, 3, 0]].iter().enumerate() {
        let mut version = Version::new(ReplicaIdx(row), resolver.clone());
        for (col, seq) in values.iter().enumerate() {
            version.set_by_idx(ReplicaIdx(col), *seq);
        }
        constructed.set_by_idx(ReplicaIdx(row), version);
    }
    let over_two = constructed.min_over(&[ReplicaIdx(0), ReplicaIdx(1)]);
    let over_three = constructed.min_over(&[ReplicaIdx(0), ReplicaIdx(1), ReplicaIdx(2)]);
    for (col, (expected_two, expected_three)) in [(6, 6), (5, 3), (2, 0)].iter().enumerate() {
        let idx = ReplicaIdx(col);
        assert_eq!(over_two.seq_by_idx(idx), *expected_two, "column {col}");
        assert_eq!(over_three.seq_by_idx(idx), *expected_three, "column {col}");
    }

    // Second and third: on replicas, with a joiner admitted concurrently with
    // an epoch-closing event.
    let founder = keypair(1);
    let certificate = genesis(&founder);
    // P-FOUNDERS: the founders of this test, approved before its first line.
    let roster = founding_roster(&certificate, &founder, &[FA, FB]);
    let (mut a, plane_a) = founded(FA, &[FA, FB], &certificate, &roster);
    let (mut b, _plane_b) = founded(FB, &[FA, FB], &certificate, &roster);
    let joiner_id = member_id(9);
    let mut joiner = ungoverned(&joiner_id, &[&joiner_id]);

    for _ in 0..2 {
        exchange(&mut a, &mut b);
    }
    // The epoch close: the last operation the founders agreed on before the
    // joiner existed. It is at or below A's folding frontier, which is to say
    // the folding rule already calls it stable.
    let epoch_close = a.tcsb().last_stable_version().clone();
    assert!(epoch_close.sum() > 0, "there is no epoch to close");

    // The set the frontier was folded over: the two founders, and nobody else,
    // because that is who was admitted when the epoch closed.
    let folded_over = admitted_indices(&a);
    let folded = a.tcsb().last_stable_version().clone();

    // The joiner arrives and is admitted, concurrently with the close: A has
    // merged the admission but the joiner has acknowledged nothing.
    let hello = joiner.send(Tally(1)).expect("a tally is always enabled");
    a.receive(hello);
    let approve = admission(&plane_a, &founder, 9);
    plane_a.apply(approve).expect("the admission appends");
    a.drain_ready();

    let joiner_idx = index_of(&a, &joiner_id);
    assert!(
        a.tcsb().matrix_clock().is_admitted(joiner_idx),
        "the joiner was not admitted at A, so there is no merged set here"
    );
    let mut merged_set = folded_over.clone();
    merged_set.push(joiner_idx);
    assert!(
        merged_set.len() > folded_over.len(),
        "the merged set must be strictly larger than the set the frontier was \
         folded over, or this proves nothing"
    );
    let merged = a.tcsb().matrix_clock().min_over(&merged_set);

    assert!(
        (0..folded.len()).any(|col| {
            let idx = ReplicaIdx(col);
            merged.seq_by_idx(idx) < folded.seq_by_idx(idx)
        }),
        "the deletion query could not answer below the folding frontier, which \
         would make it the folding rule under a different name"
    );

    // Third: the epoch close is stable under the folding rule and not stable
    // under the deletion rule, because a merged-set member has not acknowledged
    // it.
    let stable_under_folding = (0..epoch_close.len())
        .all(|col| folded.seq_by_idx(ReplicaIdx(col)) >= epoch_close.seq_by_idx(ReplicaIdx(col)));
    let stable_under_deletion = (0..epoch_close.len())
        .all(|col| merged.seq_by_idx(ReplicaIdx(col)) >= epoch_close.seq_by_idx(ReplicaIdx(col)));
    assert!(
        stable_under_folding,
        "the epoch close was not stable under the rule that already reported it"
    );
    assert!(
        !stable_under_deletion,
        "the deletion query called an epoch close stable while a merged-set \
         member had not acknowledged it"
    );

    // Fourth: asking changed nothing. Bytes, through the same hand-written
    // codec a state transfer uses, plus the rendered value.
    let before = serde_json::to_string(&a.snapshot()).expect("a snapshot serializes");
    let value_before = total(&a);
    let asked_again = a.tcsb().matrix_clock().min_over(&merged_set);
    assert_eq!(asked_again, merged, "the query is not a pure function");
    let after = serde_json::to_string(&a.snapshot()).expect("a snapshot serializes");
    assert_eq!(before, after, "asking about deletion changed the outbox");
    assert_eq!(total(&a), value_before);
}

/// gm1, from the D2 validation plan.
///
/// Setup: B is missing exactly one head that A's operation names. Asserted in
/// three parts — B's rendered state is unchanged, the `held` counter has risen
/// by one while `pending` has not, and then, *with no further model traffic of
/// any kind*, the governance operation alone delivers the model operation.
///
/// The third part is the only assertion on this branch that fails when the held
/// map has no drain: `next_causally_ready` searches the inbox and the held map
/// is not the inbox, so an implementation that buffers and never re-examines
/// compiles, holds exactly as designed, and loses the operation for ever.
///
/// Falsified by: immediate delivery, which is admitting blind; non-delivery
/// after the governance plane catches up, which is the stale-event drop
/// relocated to the plane boundary; or delivery that only happens once some
/// later model frame incidentally retries the buffer.
#[test]
fn an_operation_with_an_unresolved_gref_is_held_and_then_delivered_by_the_governance_arrival_alone()
{
    let founder = keypair(1);
    let certificate = genesis(&founder);
    // P-FOUNDERS: the founders of this test, approved before its first line.
    let roster = founding_roster(&certificate, &founder, &[FA, FB]);
    let (mut a, plane_a) = founded(FA, &[FA, FB], &certificate, &roster);
    let (mut b, plane_b) = founded(FB, &[FA, FB], &certificate, &roster);

    // A hears about an admission. B does not.
    let approve = admission(&plane_a, &founder, 2);
    plane_a
        .apply(approve.clone())
        .expect("the admission appends");

    let message = a
        .send_in_context(Tally(5), plane_a.gref(), Vec::new())
        .expect("a tally is always enabled");
    assert_eq!(message.event().gref(), &plane_a.gref());

    let before = total(&b);
    b.receive(message);

    assert_eq!(
        total(&b),
        before,
        "B rendered an operation whose governance context it does not hold"
    );
    assert_eq!(
        b.stability().held,
        1,
        "the operation was neither delivered nor held, which leaves dropped"
    );
    assert_eq!(
        b.stability().pending,
        0,
        "a held operation must not be counted as causal lag: `pending` is the \
         inbox length and an experiment baseline already records that meaning"
    );

    // Nothing below is a model frame. The governance operation arrives, the
    // plane applies it, and the delivery path is asked to look again.
    plane_b.apply(approve).expect("the admission appends");
    b.drain_ready();

    assert_eq!(
        total(&b),
        5,
        "the governance arrival did not release the operation it authorised"
    );
    assert_eq!(b.stability().held, 0);
    assert_eq!(b.stability().pending, 0);
}

/// gm2, from the D2 validation plan.
///
/// Setup: B holds A's operation; C then issues a delta sync against B and
/// separately requests a state transfer from B. Asserted: neither `pull` nor
/// `snapshot` carries the held operation.
///
/// Falsified by: B relaying an operation it refused to apply. That was the
/// behaviour before this milestone, because `receive` inserted into the outbox
/// before any readiness test and both `pull` and `snapshot` answer out of the
/// outbox.
#[test]
fn a_held_operation_does_not_leave_this_replica() {
    let founder = keypair(1);
    let certificate = genesis(&founder);
    // P-FOUNDERS: the founders of this test, approved before its first line.
    let roster = founding_roster(&certificate, &founder, &[FA, FB, FC]);
    let (mut a, plane_a) = founded(FA, &[FA, FB, FC], &certificate, &roster);
    let (mut b, plane_b) = founded(FB, &[FA, FB, FC], &certificate, &roster);
    let c = ungoverned(&member_id(FC), &refs(&ids(&[FA, FB, FC])));

    let approve = admission(&plane_a, &founder, 2);
    plane_a
        .apply(approve.clone())
        .expect("the admission appends");
    let message = a
        .send_in_context(Tally(5), plane_a.gref(), Vec::new())
        .expect("a tally is always enabled");
    b.receive(message);
    assert_eq!(b.stability().held, 1, "the setup did not produce a hold");

    let batch = b.pull(c.since());
    assert!(
        batch.batch().events().is_empty(),
        "a delta sync relayed an operation the holder refused to apply"
    );
    assert!(
        b.snapshot().outbox().is_empty(),
        "a state transfer handed a joiner an operation the donor refused to apply"
    );

    // The two assertions above are worth nothing unless the same two calls do
    // carry the operation once the hold is lifted, so the emptiness is about
    // the hold and not about the topology.
    plane_b.apply(approve).expect("the admission appends");
    b.drain_ready();
    assert_eq!(b.stability().held, 0);
    assert_eq!(b.pull(c.since()).batch().events().len(), 1);
    assert_eq!(b.snapshot().outbox().len(), 1);
}

/// gm2b, from the D2 validation plan.
///
/// Setup: B holds one operation from A and then meets a *later* one from A that
/// it would otherwise admit. C syncs only from B and never reaches A.
///
/// Asserted: C receives either nothing from A's origin or everything up to a
/// contiguous point, and C converges with B on the state B has actually
/// delivered.
///
/// Falsified by: C holding the later sequence with the earlier one absent and
/// never converging. `is_causally_ready` demands the exact successor from an
/// operation's own origin, so a gap in what B serves is permanent at C —
/// nothing re-sends a sequence that has already been handed over.
///
/// # Why C runs the always-admit default
///
/// Deliberately, and it is what makes this test discriminate. If C ran the gate
/// too it would hold the orphaned successor for its own reasons and converge
/// later anyway, so the naive single-operation hold would pass. The suffix hold
/// exists precisely because the alternative — serve the gap, rely on the next
/// replica's gate — is correct only if every replica on the path is governed,
/// which is a property of a deployment and not of a replica.
#[test]
fn a_third_replica_syncing_only_from_the_holder_is_never_stalled_by_the_hold() {
    let founder = keypair(1);
    let certificate = genesis(&founder);
    // P-FOUNDERS: the founders of this test, approved before its first line.
    let roster = founding_roster(&certificate, &founder, &[FA, FB, FC]);
    let (mut a, plane_a) = founded(FA, &[FA, FB, FC], &certificate, &roster);
    let (mut b, plane_b) = founded(FB, &[FA, FB, FC], &certificate, &roster);
    let mut c = ungoverned(&member_id(FC), &refs(&ids(&[FA, FB, FC])));

    let approve = admission(&plane_a, &founder, 2);
    plane_a
        .apply(approve.clone())
        .expect("the admission appends");

    // The first operation names a governance head B does not hold.
    let held = a
        .send_in_context(Tally(5), plane_a.gref(), Vec::new())
        .expect("a tally is always enabled");
    // The second declares no governance context at all, so B's gate would admit
    // it on its own terms. It is only held because it is above a hold.
    let successor = a
        .send_in_context(Tally(7), Gref::empty(), Vec::new())
        .expect("a tally is always enabled");
    b.receive(held);
    b.receive(successor);

    assert_eq!(
        b.stability().held,
        2,
        "the suffix of a held origin was left in the delivery path, which is \
         the hole a third replica falls into"
    );
    assert_eq!(total(&b), 0);

    // C syncs only from B, and B is all it will ever reach.
    let batch = b.pull(c.since());
    c.receive_batch(batch);
    assert_eq!(
        c.stability().pending,
        0,
        "C was handed a successor whose predecessor it can never obtain, and \
         is stranded on it for ever"
    );
    assert_eq!(total(&c), total(&b));

    // B's governance plane catches up. Both operations are released, in order.
    plane_b.apply(approve).expect("the admission appends");
    b.drain_ready();
    assert_eq!(b.stability().held, 0);
    assert_eq!(total(&b), 12);

    let batch = b.pull(c.since());
    c.receive_batch(batch);
    assert_eq!(
        total(&c),
        12,
        "C did not converge with the holder once the hold was lifted"
    );
    assert_eq!(c.stability().pending, 0);
}

/// gm3, from the D2 validation plan.
///
/// Setup: B has applied an admission that A has not, and A's operation names
/// only heads that already lie in B's past. Asserted: immediate admission,
/// authorization checked under the fold at exactly the named cut, and no fetch
/// issued.
///
/// Falsified by: a fetch, or buffering. Both are what an opaque digest would
/// produce — a receiver *ahead* of the writer computes a different digest over
/// its own heads and cannot tell that the writer's cut lies in its own past.
/// The gref is an explicit list of hashes so that this case costs nothing, and
/// it is the common case, because a receiver is far more often ahead than
/// behind.
#[test]
fn a_receiver_ahead_of_the_writer_resolves_without_a_round_trip() {
    let founder = keypair(1);
    let certificate = genesis(&founder);
    // P-FOUNDERS: the founders of this test, approved before its first line.
    let roster = founding_roster(&certificate, &founder, &[FA, FB]);
    let (mut a, plane_a) = founded(FA, &[FA, FB], &certificate, &roster);
    let (mut b, plane_b) = founded(FB, &[FA, FB], &certificate, &roster);

    // B moves ahead. A stays where the cluster started.
    let approve = admission(&plane_b, &founder, 4);
    plane_b.apply(approve).expect("the admission appends");
    let writers_cut = plane_a.gref();
    assert_ne!(
        writers_cut,
        plane_b.gref(),
        "the receiver is not actually ahead, so this proves nothing"
    );

    let message = a
        .send_in_context(Tally(3), writers_cut.clone(), Vec::new())
        .expect("a tally is always enabled");
    b.receive(message);

    assert_eq!(
        total(&b),
        3,
        "a receiver ahead of the writer buffered a cut already in its own past"
    );
    assert_eq!(b.stability().held, 0);

    // No fetch: the resolution names the writer's own heads and nothing to
    // fetch, which is the answer that makes the round trip unnecessary rather
    // than merely fast.
    let plane = plane_b.read();
    let resolution = plane.dag().resolve(&writers_cut);
    assert_eq!(
        resolution,
        Resolution::Resolved {
            cut: writers_cut.heads().to_vec()
        }
    );
    assert!(resolution.missing().is_empty());

    // And the cut folded at is the writer's, not the receiver's: the principal
    // B admitted while A was not looking is not a member under it.
    let Resolution::Resolved { cut } = resolution else {
        panic!("the writer's cut resolves");
    };
    let at_the_writers_cut = plane.dag().fold(&cut).expect("a resolved cut folds");
    assert!(!at_the_writers_cut.is_member(&keypair(4).public()));
    let at_the_receivers_cut = plane
        .dag()
        .fold(plane_b.gref().heads())
        .expect("the local heads fold");
    assert!(
        at_the_receivers_cut.is_member(&keypair(4).public()),
        "the two cuts are indistinguishable, so folding at the named one is \
         not what was shown"
    );
}

/// gm3b, from the D2 validation plan.
///
/// Setup: A sends an operation with a two-head gref and a predecessor list; B
/// receives it; C pulls from B; D adopts a snapshot from B. Asserted: the gref
/// and the predecessor list are byte-identical at all three.
///
/// Falsified by: a field silently dropped on any of the three paths. That is
/// not a hypothetical failure mode here — `StateSnapshot`'s codec is written by
/// hand, so that the member-id list travels once instead of once per event, and
/// a hand-written codec does not pick a new field up by derive. A derive-based
/// format would make this test unnecessary; this one makes it load-bearing.
///
/// # Why C and D are ungoverned
///
/// Because the fields have to survive a replica that is not governing at all.
/// A mixed deployment is the normal case during a rollout, and a relay that
/// dropped the gref would leave every downstream replica judging governed work
/// under the genesis cut without anything looking wrong locally.
#[test]
fn a_gref_survives_receive_pull_and_snapshot_unchanged() {
    let founder = keypair(1);
    let certificate = genesis(&founder);
    // P-FOUNDERS: the founders of this test, approved before its first line.
    let roster = founding_roster(&certificate, &founder, &[FA, FB, FC]);
    let (mut a, plane_a) = founded(FA, &[FA, FB, FC], &certificate, &roster);
    let (mut b, plane_b) = founded(FB, &[FA, FB, FC], &certificate, &roster);
    let mut c = ungoverned(&member_id(FC), &refs(&ids(&[FA, FB, FC])));
    // A joiner, with no history of its own, which is the only replica `adopt`
    // is sound for.
    let mut d = fresh_node("d");

    // Two governance operations off the same predecessor, so the head set has
    // two entries and the gref is genuinely a list. Both replicas apply both:
    // this test is about the fields travelling, not about the gate.
    let one = admission(&plane_a, &founder, 2);
    let other = admission(&plane_a, &founder, 3);
    for op in [&one, &other] {
        plane_a.apply(op.clone()).expect("the admission appends");
        plane_b.apply(op.clone()).expect("the admission appends");
    }
    let gref = plane_a.gref();
    assert_eq!(gref.len(), 2, "the setup did not produce a two-head cut");

    // Predecessor hashes are populated by the fence milestone; what M2 owes is
    // that a non-empty list crosses every boundary unchanged, and two entries
    // rather than one so that a codec writing only the first would fail here.
    let predecessors = vec![
        Hash::from_bytes([0x11; HASH_LEN]),
        Hash::from_bytes([0x22; HASH_LEN]),
    ];

    let message = a
        .send_in_context(Tally(9), gref.clone(), predecessors.clone())
        .expect("a tally is always enabled");
    b.receive(message);

    let at_b = stored(&b, 9).expect("B holds or relays the operation");
    assert_eq!(at_b.gref(), &gref, "the gref did not survive `receive`");
    assert_eq!(at_b.predecessors(), predecessors.as_slice());

    let batch = b.pull(c.since());
    c.receive_batch(batch);
    let at_c = stored(&c, 9).expect("C received the operation");
    assert_eq!(at_c.gref(), &gref, "the gref did not survive `pull`");
    assert_eq!(at_c.predecessors(), predecessors.as_slice());

    // Through the hand-written codec, bytes and all, rather than by handing the
    // structure over in memory.
    let json = serde_json::to_string(&b.snapshot()).expect("a snapshot serializes");
    let restored = serde_json::from_str(&json).expect("a snapshot deserializes");
    d.try_adopt(restored, b.log().clone())
        .expect("a fresh replica adopts");
    let at_d = stored(&d, 9).expect("D adopted the suffix");
    assert_eq!(at_d.gref(), &gref, "the gref did not survive `snapshot`");
    assert_eq!(at_d.predecessors(), predecessors.as_slice());
}

/// The default is the whole reason the existing suite is still a regression
/// gate on the delivery path, so it is asserted rather than assumed.
///
/// A replica nobody handed a plane to behaves exactly as it did before the gate
/// existed: it delivers, it holds nothing, and it declares no governance
/// context on what it issues.
#[test]
fn a_replica_with_no_governance_plane_delivers_exactly_as_it_did_before() {
    let mut a = ungoverned("a", &["a", "b"]);
    let mut b = ungoverned("b", &["a", "b"]);

    let message = a.send(Tally(4)).expect("a tally is always enabled");
    assert!(message.event().gref().is_empty());
    assert!(message.event().predecessors().is_empty());

    b.receive(message);
    assert_eq!(total(&b), 4);
    assert_eq!(b.stability().held, 0);
    assert_eq!(b.stability().pending, 0);
}

/// The governance-side verdict, at the boundary, on the one distinction the
/// delivery path deliberately cannot see.
///
/// The plane knows *why* it is not admitting; `Admission` carries two values
/// and the plane's own `Verdict` carries three, because a missing governance
/// prefix is repaired by fetching named operations and a fence is not. This
/// checks that the reason is available where it is needed — the fetch request
/// is the list of hashes the verdict names — without leaking into the type the
/// delivery path holds.
#[test]
fn a_hold_names_the_governance_operations_that_would_lift_it() {
    let founder = keypair(1);
    let certificate = genesis(&founder);
    // P-FOUNDERS: the founders of this test, approved before its first line.
    let roster = founding_roster(&certificate, &founder, &[FA, FB]);
    let (_, plane_a) = founded(FA, &[FA, FB], &certificate, &roster);
    let (_, plane_b) = founded(FB, &[FA, FB], &certificate, &roster);

    let approve = admission(&plane_a, &founder, 2);
    let missing = *approve.hash();
    plane_a.apply(approve).expect("the admission appends");

    let cut = plane_a.gref();
    let plane = plane_b.read();
    assert_eq!(
        plane.dag().resolve(&cut),
        Resolution::Missing {
            missing: vec![missing]
        }
    );

    let mut interner = Interner::new();
    let (idx, _) = interner.intern(&moirai_protocol::replica::ReplicaId::from("a"));
    let origin = EventId::new(idx, 1, interner.resolver().clone());
    let request = AdmissionRequest::new(&origin, &cut, &[]);
    assert_eq!(
        plane.verdict(&request),
        Verdict::AwaitingGovernance {
            missing: vec![missing]
        },
        "the plane must say what to fetch; the boundary only hears that it waits"
    );
    assert_eq!(plane.verdict(&request).admission(), Admission::Hold);
}

// =============================================================================
// M6 — one governance plane, N model logs on one replica
// =============================================================================

/// One replica's model logs, all reading one governance plane.
///
/// The type the amortization claim is made of: `PlaneHost::apply` puts one
/// governance operation into one DAG, refolds one membership, and then tells
/// every subscribed log to look again. Nothing between the plane and a gate is
/// a channel or a hop — every gate is a clone of the same `Arc` — which is why
/// the fence takes effect in all of them at the instant of the apply rather
/// than N notifications later.
type Host = PlaneHost<Node>;

/// A model log on `host`, bootstrapped as `id` among `members` and wired to the
/// host's plane in the same step.
///
/// The oracle comes from `subscribe` rather than being fetched afterwards, so a
/// session that is drained on every apply but judges nothing is not a shape
/// this file can accidentally build.
fn host_session(host: &mut Host, id: &str, members: &[&str]) -> usize {
    let id = id.to_owned();
    let members: Vec<String> = members.iter().map(|m| (*m).to_owned()).collect();
    host.subscribe(move |oracle| {
        let refs: Vec<&str> = members.iter().map(String::as_str).collect();
        let mut replica = bootstrap(&id, &refs);
        replica.set_oracle(oracle);
        replica
    })
}

/// A replica that writes into one of a host's logs, under a declared cut.
///
/// Its own plane, not the host's: the whole question these tests ask is what a
/// *receiver* does when its governance state moves and the writer's has not, so
/// a writer sharing the receiver's plane would make the interesting case
/// unreachable.
fn writer(id: &str, members: &[&str], plane: &SharedPlane) -> Node {
    let mut replica = bootstrap(id, members);
    replica.set_oracle(plane.oracle());
    replica
}

/// gm10, from the D2 validation plan.
///
/// Setup: one governance log, four model logs, in one process.
///
/// Asserted, in three phases and in this order, because each is worthless
/// without the one before it. That the gate admits an approved writer in all
/// four logs, so the refusal later is a refusal and not a session that never
/// worked. That one governance apply — one call, no model traffic of any kind —
/// releases what all four logs were holding. And that one `revoke` applied once
/// stops all four from admitting that writer's next operation, with the
/// governance apply count rising by exactly one.
///
/// Falsified by: a per-log governance cost, which would show as the apply count
/// rising with the number of logs; or a log that keeps admitting after the
/// receiver has applied the revocation.
///
/// # What "in the same delivery" is, observably
///
/// It is the pair of numbers either side of one call: `applied()` goes up by
/// one, and four logs change what they answer. The alternative shape — the one
/// D1 has and D2 exists to avoid — is four subscriptions, four applies and four
/// copies of the governance state, and it is indistinguishable from this one by
/// looking at any single log. It is only distinguishable by counting, which is
/// why the count is asserted here and again across N in `gm16`.
///
/// # Why the writer keeps declaring a pre-revocation cut
///
/// Because that is what a revoked writer would actually do. The gref is chosen
/// by the writer, so a fence that folded at the declared cut would be lifted by
/// the writer simply naming an older one. The plane judges the writer at the
/// *receiver's* heads for exactly that reason, and this test writes under the
/// stale cut on purpose so that a fence folding at the declared cut fails here.
#[test]
fn one_revocation_fences_every_subscribed_log() {
    const LOGS: usize = 4;

    let founder = keypair(1);
    let certificate = genesis(&founder);
    let writer_id = member_id(2);
    let survivor_id = member_id(3);
    let receiver_id = member_id(4);
    let members = [
        writer_id.as_str(),
        survivor_id.as_str(),
        receiver_id.as_str(),
    ];

    // The receiver: one plane, four model logs.
    let mut host = Host::open(certificate.clone());
    for _ in 0..LOGS {
        host_session(&mut host, &receiver_id, &members);
    }
    assert_eq!(host.len(), LOGS);

    // The writers' side of the cluster, on its own plane so that the two can
    // hold different governance states.
    let writers_plane = SharedPlane::from_genesis(certificate);
    let approve_writer = admission(&writers_plane, &founder, 2);
    writers_plane
        .apply(approve_writer.clone())
        .expect("the admission appends");
    host.apply(approve_writer)
        .expect("the admission appends at the receiver too");
    assert_eq!(host.plane().applied(), 1);

    // Phase one: an approved writer is admitted in every log. Without this the
    // refusal in phase three would prove nothing.
    let cut = writers_plane.gref();
    for log in 0..LOGS {
        let mut scribe = writer(&writer_id, &members, &writers_plane);
        let message = scribe
            .send_in_context(Tally(1), cut.clone(), Vec::new())
            .expect("a tally is always enabled");
        host[log].receive(message);
        assert_eq!(
            total(&host[log]),
            1,
            "log {log} refused an approved writer, so nothing below discriminates"
        );
    }

    // Phase two: the writers' plane moves ahead, the receiver's does not, and
    // all four logs hold. Then *one* governance apply — and no model frame —
    // releases all four.
    let approve_survivor = admission(&writers_plane, &founder, 3);
    writers_plane
        .apply(approve_survivor.clone())
        .expect("the admission appends");
    let ahead = writers_plane.gref();
    let mut ahead_writers: Vec<Node> = Vec::new();
    for log in 0..LOGS {
        let mut scribe = writer(&writer_id, &members, &writers_plane);
        // Sequence two from this origin: the phase-one writer for this log was
        // a separate value, so the sequence has to be advanced by hand or the
        // receiver would see a duplicate.
        scribe
            .send_in_context(Tally(1), cut.clone(), Vec::new())
            .expect("a tally is always enabled");
        let message = scribe
            .send_in_context(Tally(4), ahead.clone(), Vec::new())
            .expect("a tally is always enabled");
        host[log].receive(message);
        assert_eq!(
            host[log].stability().held,
            1,
            "log {log} judged an operation under a governance cut it does not hold"
        );
        ahead_writers.push(scribe);
    }

    let before = host.plane().applied();
    host.apply(approve_survivor)
        .expect("the admission appends at the receiver");
    assert_eq!(
        host.plane().applied(),
        before + 1,
        "one governance operation, one apply, whatever the number of logs"
    );
    for log in 0..LOGS {
        assert_eq!(
            host[log].stability().held,
            0,
            "log {log} was still holding after the one apply that authorised it"
        );
        assert_eq!(
            total(&host[log]),
            5,
            "one governance apply did not release log {log} in the same call"
        );
    }

    // Phase three: one revocation, applied once, at the receiver alone.
    let revoke = revocation(&host.plane().clone(), &founder, 2);
    let before = host.plane().applied();
    host.apply(revoke).expect("the revocation appends");
    assert_eq!(
        host.plane().applied(),
        before + 1,
        "the revocation cost more than one apply"
    );

    // The writer has not applied it and goes on declaring the cut it was last a
    // member under. Every log refuses it.
    for log in 0..LOGS {
        let message = ahead_writers[log]
            .send_in_context(Tally(100), ahead.clone(), Vec::new())
            .expect("a tally is always enabled");
        host[log].receive(message);
        assert_eq!(
            total(&host[log]),
            5,
            "log {log} admitted an operation by a writer the receiver revoked"
        );
        assert_eq!(
            host[log].stability().held,
            1,
            "log {log} neither delivered nor held the revoked writer's work, \
             which leaves dropped"
        );
    }

    // And the fence is about the writer rather than about the plane having
    // stopped working: a member nobody revoked still gets in, in every log.
    for log in 0..LOGS {
        let mut survivor = writer(&survivor_id, &members, &writers_plane);
        let message = survivor
            .send_in_context(Tally(2), ahead.clone(), Vec::new())
            .expect("a tally is always enabled");
        host[log].receive(message);
        assert_eq!(
            total(&host[log]),
            7,
            "log {log} fenced a member the cluster never revoked"
        );
    }
}

/// The governance workload `gm16` drives every host with, and the cut a writer
/// declares once it has applied all of it.
///
/// Built once, off a scratch plane, and cloned into each host, so that the four
/// runs ingest byte-identical operations. Four operations of three different
/// kinds, because a workload of one `Approve` would let a plane that counted
/// operations by a fixed size pass a byte comparison it should fail.
fn governance_workload(
    certificate: &GenesisCertificate,
    admin: &ReplicaKeypair,
    writer_seed: u8,
) -> (Vec<SignedGovOp>, Gref) {
    let scratch = SharedPlane::from_genesis(certificate.clone());
    let mut workload = Vec::new();
    let record = |op: SignedGovOp, into: &mut Vec<SignedGovOp>| {
        scratch.apply(op.clone()).expect("the operation appends");
        into.push(op);
    };

    // The writer first: this is the operation every model log is waiting on.
    record(
        approval(&scratch, admin, writer_seed, Role::Member),
        &mut workload,
    );
    record(approval(&scratch, admin, 20, Role::Member), &mut workload);
    record(approval(&scratch, admin, 21, Role::Observer), &mut workload);
    record(revocation(&scratch, admin, 20), &mut workload);

    let cut = scratch.gref();
    (workload, cut)
}

/// gm16, from the D2 validation plan.
///
/// Setup: one governance plane and N in-process model logs on one replica, for
/// N in {1, 2, 4, 8}, driven by the same governance workload.
///
/// Asserted: the count of governance operations applied and the count of
/// governance bytes are equal across all four values of N, exactly and not
/// approximately, because in process the counts are exact.
///
/// Falsified by: either count scaling with N, which is D1's shape and the thing
/// D2 exists to avoid.
///
/// # The equality is worth nothing on its own
///
/// A host that ignored its sessions entirely would satisfy it, and so would a
/// host with no sessions at all. So each run first puts every log into a hold
/// that only the workload can lift — an operation declaring the cut that exists
/// only after the last governance operation — and asserts afterwards that every
/// one of the N logs delivered it. The counts are then a statement about N logs
/// genuinely served by one plane, rather than about N logs nothing reached.
#[test]
fn one_governance_apply_serves_every_model_log_on_this_replica() {
    let founder = keypair(1);
    let certificate = genesis(&founder);
    let writer_id = member_id(2);
    let receiver_id = member_id(4);
    let members = [writer_id.as_str(), receiver_id.as_str()];
    let (workload, cut) = governance_workload(&certificate, &founder, 2);

    let mut counts: Vec<(usize, u64, u64)> = Vec::new();
    for logs in [1usize, 2, 4, 8] {
        let mut host = Host::open(certificate.clone());
        for _ in 0..logs {
            host_session(&mut host, &receiver_id, &members);
        }

        // Every log is holding one operation, and only the whole workload can
        // release it: the cut it declares exists nowhere until the last
        // governance operation has been applied.
        let writers_plane = SharedPlane::from_genesis(certificate.clone());
        for log in 0..logs {
            let mut scribe = writer(&writer_id, &members, &writers_plane);
            let message = scribe
                .send_in_context(Tally(1), cut.clone(), Vec::new())
                .expect("a tally is always enabled");
            host[log].receive(message);
            assert_eq!(
                host[log].stability().held,
                1,
                "N={logs}: log {log} did not hold, so the workload has nothing to lift"
            );
        }

        for op in &workload {
            host.apply(op.clone()).expect("the operation appends");
        }

        for log in 0..logs {
            assert_eq!(
                total(&host[log]),
                1,
                "N={logs}: log {log} was not served by the plane every other log reads"
            );
        }

        counts.push((logs, host.plane().applied(), host.plane().applied_bytes()));
    }

    let (_, applied, bytes) = counts[0];
    assert_eq!(
        applied,
        workload.len() as u64,
        "the applies do not even match the workload, so the comparison below is \
         between two wrong numbers"
    );
    assert!(
        bytes > 0,
        "a workload of four signed operations weighs nothing"
    );
    for &(logs, applies_at_n, bytes_at_n) in &counts {
        assert_eq!(
            applies_at_n, applied,
            "governance applies scaled with the number of model logs \
             ({applies_at_n} at N={logs} against {applied} at N=1), which is D1's \
             shape and the thing D2 exists to avoid: {counts:?}"
        );
        assert_eq!(
            bytes_at_n, bytes,
            "governance bytes scaled with the number of model logs \
             ({bytes_at_n} at N={logs} against {bytes} at N=1): {counts:?}"
        );
    }
}

/// One sample of a three-replica session: what every founder reported, when.
///
/// The trajectory is the whole point. `gm11` is not a claim that an audit
/// replica is harmless in the end — a session that stalls for a while and
/// catches up ends in the same place — it is a claim that the curve is
/// *identical*, which only a comparison against a control run can see.
#[derive(Debug, PartialEq, Eq)]
struct Trajectory {
    /// `stable_prefix` at each of the three founders, after every single send
    /// and its deliveries.
    samples: Vec<[usize; 3]>,
    /// `known_replicas` at each founder at the end.
    known: [usize; 3],
    /// The reported frontier at each founder at the end, ids included.
    frontiers: Vec<Vec<(String, Seq)>>,
}

/// Run the three-replica session `gm11` compares, with or without the observer.
///
/// Deterministic by construction: a fixed round order, a fixed operation, no
/// clock and no concurrency. Two runs of this function with the same argument
/// produce equal [`Trajectory`] values, which is what makes a difference
/// between the two arms attributable to the observer and to nothing else.
///
/// Returns the trajectory, and — in the observer arm — whether the observer's
/// column exists at the founders and is masked.
fn three_replica_session(with_observer: bool) -> (Trajectory, Option<(bool, bool)>) {
    let founder = keypair(1);
    let certificate = genesis(&founder);
    let ids = [member_id(2), member_id(3), member_id(4)];
    let observer_id = member_id(5);
    let members: Vec<&str> = ids.iter().map(String::as_str).collect();

    let mut nodes: Vec<Node> = Vec::new();
    let mut planes: Vec<SharedPlane> = Vec::new();
    for id in &ids {
        let (node, plane) = governed(id, &members, &certificate);
        nodes.push(node);
        planes.push(plane);
    }

    // The governance the whole cluster agrees on: three members and one
    // observer. The observer's approval is applied in *both* arms, so the two
    // runs differ in the observer's presence on the wire and in nothing else.
    let reference = SharedPlane::from_genesis(certificate.clone());
    let mut ops = Vec::new();
    for seed in [2u8, 3, 4] {
        let op = approval(&reference, &founder, seed, Role::Member);
        reference.apply(op.clone()).expect("the admission appends");
        ops.push(op);
    }
    let watch = approval(&reference, &founder, 5, Role::Observer);
    reference
        .apply(watch.clone())
        .expect("the admission appends");
    ops.push(watch);
    for plane in &planes {
        for op in &ops {
            plane.apply(op.clone()).expect("the admission appends");
        }
    }
    for node in &mut nodes {
        node.drain_ready();
    }

    // The audit replica: a plane it applies every governance operation to, and
    // no model log at all. `PlaneHost::is_empty` is the shape, not a shortfall.
    let mut audit: Host = Host::on(SharedPlane::from_genesis(certificate));
    for op in &ops {
        audit.apply(op.clone()).expect("the admission appends");
    }
    assert!(audit.is_empty(), "the audit replica hosts a model log");
    assert_eq!(
        audit.plane().applied(),
        ops.len() as u64,
        "the audit replica is not holding the governance stream, so `constrains \
         nothing` would be true of a replica that is simply absent"
    );

    let sample = |nodes: &[Node]| -> [usize; 3] {
        [
            nodes[0].stability().stable_prefix,
            nodes[1].stability().stable_prefix,
            nodes[2].stability().stable_prefix,
        ]
    };

    let round = |nodes: &mut Vec<Node>, samples: &mut Vec<[usize; 3]>| {
        for writer in 0..3 {
            let message = nodes[writer]
                .send(Tally(1))
                .expect("a tally is always enabled");
            for (receiver, node) in nodes.iter_mut().enumerate() {
                if receiver != writer {
                    node.receive(message.clone());
                }
            }
            samples.push(sample(nodes));
        }
    };

    let mut samples = Vec::new();
    round(&mut nodes, &mut samples);

    // The observer takes its seat, after the session is already moving, so that
    // a stall afterwards is a stall and not a session that never started.
    //
    // What it takes is the smallest footprint a peer has: an id the founders
    // have interned, arriving through the bare sync-request door — the one an
    // audit replica walks through in a real deployment when it opens a
    // connection and asks what it has missed. It writes no model operation and
    // holds no model state; `audit` above is the whole of what it is.
    let mut observed = None;
    if with_observer {
        let seat = ungoverned(&observer_id, &[observer_id.as_str()]);
        for node in &mut nodes {
            node.pull(seat.since());
        }
        // P-API: the member table's guard is released before `index_of` takes
        // it again (a `SharedInterner` is a mutex).
        let seated = nodes[0].tcsb().interner()
            .get(&moirai_protocol::replica::ReplicaId::from(observer_id.as_str()))
            .is_some();
        observed = Some((
            seated,
            !nodes[0]
                .tcsb()
                .matrix_clock()
                .is_admitted(index_of(&nodes[0], &observer_id)),
        ));
    }

    for _ in 0..2 {
        round(&mut nodes, &mut samples);
    }

    let known = [
        nodes[0].stability().known_replicas,
        nodes[1].stability().known_replicas,
        nodes[2].stability().known_replicas,
    ];
    let frontiers = nodes
        .iter()
        .map(|node| node.stability().stable_version)
        .collect();

    (
        Trajectory {
            samples,
            known,
            frontiers,
        },
        observed,
    )
}

/// gm11, from the D2 validation plan.
///
/// Setup: an observer subscribed to G only, alongside a three-replica session,
/// against a control run without it.
///
/// Asserted: `known_replicas` is unchanged in every model log, and the
/// `stable_prefix` trajectory matches the control sample for sample.
///
/// Falsified by: `known_replicas` growing, or any divergence in the trajectory.
///
/// # The control run is the test
///
/// An observer that constrains nothing and an observer that merely looks quiet
/// are indistinguishable from inside one run: both end with the founders
/// converged, and a frontier that stalled for two rounds and then caught up
/// reports the same final number as one that never stalled. The only
/// observation that separates them is the curve, sample for sample, against a
/// run that is identical in every other respect. So the two arms are produced
/// by one function with one argument, and the argument is the observer.
///
/// # As in gm4, the column exists and must be inert
///
/// `MatrixClock::add_replica` asserts that an index is a position and there is
/// no removal anywhere in the workspace, so an assertion that the observer
/// occupies no column would be an assertion the implementation cannot meet.
/// The test asserts the stronger and more honest pair: the column is there, and
/// it changes nothing.
///
/// # Why the observer is not simply an unapproved principal
///
/// Because that case is `gm4` and it discriminates against a different
/// implementation. An audit replica *is* a member of the cluster: it is
/// approved, it holds the whole governance stream, and a mask that keyed on
/// membership would count it and pin every frontier to its lag. What the mask
/// keys on is the role, and `Role::Observer` is the one role that writes no
/// model operations. Swapping `Role::Observer` for `Role::Member` in
/// `three_replica_session` freezes the observer arm's curve at the sample where
/// the observer takes its seat while the control arm goes on climbing, which is
/// the check that this test is about the role and not about the approval.
#[test]
fn an_audit_replica_holds_governance_and_constrains_nothing() {
    let (control, absent) = three_replica_session(false);
    let (observed, present) = three_replica_session(true);

    assert_eq!(absent, None, "the control run built an observer");
    assert_eq!(
        present,
        Some((true, true)),
        "the observer either never took a seat at the founders — in which case \
         this test is about a replica that is absent rather than inert — or it \
         took one that is counted"
    );

    assert!(
        control.samples.iter().any(|sample| sample[0] > 0),
        "the founders are not writing, so an identical pair of flat curves \
         would prove nothing"
    );
    assert_eq!(
        observed.samples, control.samples,
        "the stable_prefix trajectory diverged from the control run: the \
         observer is constraining a denominator somewhere"
    );
    assert_eq!(
        observed.known, control.known,
        "`known_replicas` grew on a principal that writes no model operation"
    );
    assert_eq!(
        observed.known, [3usize; 3],
        "the three founders, and nobody else"
    );
    assert_eq!(
        observed.frontiers, control.frontiers,
        "the reported frontier gained or lost a column against the control run"
    );
    // Whole-value equality, which is the assertion the three above are the
    // readable failure messages for.
    assert_eq!(observed, control);
}

// =============================================================================
// M7 — equivocation at the merge
// =============================================================================

/// The principals a view calls administrators, as a set.
///
/// [`GovView::admins`] answers with an iterator because the fold has no reason
/// to allocate; the two tests below compare whole sets, and "the attacker is not
/// the sole surviving administrator" is a statement about a set.
fn admins(view: &GovView) -> BTreeSet<PublicKey> {
    view.admins().copied().collect()
}

/// A cluster whose revocation quorum is two.
///
/// This is what makes a double signature load-bearing rather than decorative:
/// neither honest administrator can revoke the other on its own, so each
/// partition's quorum exists only because the attacker seconded it, and voiding
/// the attacker's forked operations drops both quorums back below the bar in one
/// subtraction. Under the shipped default of one, each side would carry on a
/// single honest signature and the merge would prove nothing about equivocation.
fn quorum_of_two(founder: &ReplicaKeypair) -> GenesisCertificate {
    GenesisCertificate::create(
        founder,
        "cea-crdt",
        Policy::new(1, 2, 1, TieBreak::DenyPrecedence),
    )
}

/// gm12, from the D2 validation plan.
///
/// Setup: a governance partition where one side grants and the other revokes the
/// same principal, then heals.
///
/// Asserted: identical member sets everywhere, and the honest concurrent model
/// work of every non-revoked member survives the merge.
///
/// Falsified by: diverged member sets over identical DAGs, or lost honest
/// operations, which is the strong-removal behaviour the design refuses.
///
/// # Why the two decisions are written by two different administrators
///
/// Because one administrator writing both sides of a fork is an equivocation,
/// and the void rule would then throw both operations away and leave the
/// principal exactly as the prefix left it. The test would still be green and it
/// would be green for `gm15`'s reason rather than for its own. Deny precedence
/// is a rule about a conflict between two *honest* decisions, so the setup has
/// to produce one: the founder grants, a second administrator it promoted
/// revokes, and neither has forked anything.
///
/// # What the arbitration record adds over the member set
///
/// A member set that never admitted the principal at all satisfies "not a
/// member" just as well as one that admitted it and then arbitrated it away. The
/// record says which of those happened, names the cut the pair was judged at —
/// the fork, and not either partition's own tip — and names the tie-break that
/// decided it. Without it this test would pass against a fold that had simply
/// dropped the grant on the floor.
///
/// # The residual, asserted rather than avoided
///
/// The revoked principal's own operation was delivered at the granting replica
/// before the revocation arrived there, and the merge does not withdraw it. D2
/// says so in its limits and this test states it, because a test that quietly
/// routed that operation around the merge would be hiding the one thing a reader
/// would want to check. What the merge does change is the *next* operation: at
/// the replica that never admitted the principal, the same operation is held,
/// and it is held on the writer check rather than on lag, which the resolution
/// assertion separates.
#[test]
fn concurrent_grant_and_revoke_merge_deny_first_at_every_replica() {
    let founder = keypair(1);
    let certificate = genesis(&founder);
    let second_admin = keypair(2);
    let contested = keypair(5);

    let left_id = member_id(3);
    let right_id = member_id(4);
    let contested_id = member_id(5);
    let members = [left_id.as_str(), right_id.as_str(), contested_id.as_str()];

    let mut left = Host::open(certificate.clone());
    host_session(&mut left, &left_id, &members);
    let mut right = Host::open(certificate.clone());
    host_session(&mut right, &right_id, &members);

    // The prefix both partitions share: a second administrator, and the two
    // honest members whose work has to survive. Built at one replica and merged
    // into the other backwards, because a heal is where operations arrive in
    // whatever order the peer's gossip produced and a merge that needed them
    // sorted would refuse this batch at its first operation.
    let mut prefix = Vec::new();
    for (seed, role) in [(2u8, Role::Admin), (3, Role::Member), (4, Role::Member)] {
        let op = approval(left.plane(), &founder, seed, role);
        left.apply(op.clone()).expect("the approval appends");
        prefix.push(op);
    }
    let seeded = right.merge(prefix.iter().rev().cloned());
    assert_eq!(seeded.applied().len(), prefix.len());
    assert!(
        seeded.is_complete(),
        "the peer's prefix was offered whole and part of it is still waiting"
    );

    let fork = left.plane().gref();
    assert_eq!(
        fork,
        right.plane().gref(),
        "the two partitions do not start from one governance context, so what \
         they produce is not concurrent"
    );

    // The partition. One administrator grants, the other revokes, and the two
    // operations name the same predecessor, which is what makes them concurrent.
    let grant = admission(left.plane(), &founder, 5);
    let deny = revocation(right.plane(), &second_admin, 5);
    assert_ne!(
        grant.author(),
        deny.author(),
        "one author on both sides is an equivocation, which is gm15's scenario \
         and would make this test pass for the wrong rule"
    );
    left.apply(grant.clone()).expect("the grant appends");
    right.apply(deny.clone()).expect("the revocation appends");

    assert!(
        left.plane().read().view().is_member(&contested.public()),
        "the granting side never admitted the principal, so there is nothing \
         for the merge to take away"
    );
    assert!(
        !right.plane().read().view().is_member(&contested.public()),
        "the revoking side admitted the principal it revoked"
    );

    // Honest concurrent model work, one operation from each non-revoked member,
    // written while the partition stands and therefore delivered nowhere else
    // yet.
    let honest_left = left[0].send(Tally(1)).expect("a tally is always enabled");
    let honest_right = right[0].send(Tally(2)).expect("a tally is always enabled");

    // And the contested principal's own work, admitted at the side that granted
    // it because that side's governance state says it may write.
    let left_cut = left.plane().gref();
    let mut contested_node = writer(&contested_id, &members, left.plane());
    let from_contested = contested_node
        .send_in_context(Tally(100), left_cut.clone(), Vec::new())
        .expect("a tally is always enabled");
    left[0].receive(from_contested.clone());
    assert_eq!(
        total(&left[0]),
        101,
        "the granting side refused the principal its own governance state admits"
    );

    // The heal: each side takes the other's governance operation, and then the
    // model traffic each was holding for the other.
    let into_left = left.merge([deny.clone()]);
    let into_right = right.merge([grant.clone()]);
    assert_eq!(into_left.applied(), &[*deny.hash()]);
    assert_eq!(into_right.applied(), &[*grant.hash()]);
    left[0].receive(honest_right);
    right[0].receive(honest_left);
    right[0].receive(from_contested);

    let left_view = left.plane().read().view().clone();
    let right_view = right.plane().read().view().clone();

    assert_eq!(
        left_view.members(),
        right_view.members(),
        "two replicas over identical governance DAGs derived different member \
         sets, which is a convergence failure and not a policy disagreement"
    );
    assert!(
        !left_view.is_member(&contested.public()),
        "the grant beat the revoke it raced under a policy that says deny first"
    );
    assert!(!right_view.is_member(&contested.public()));

    // The evidence that this was arbitrated rather than never carried.
    let record = left_view
        .arbitrations()
        .get(&Subject::Principal(contested.public()))
        .expect("the grant and the revoke were never treated as a conflict");
    assert_eq!(record.tie_break(), TieBreak::DenyPrecedence);
    assert_eq!(
        record.cut(),
        fork.heads(),
        "the pair was judged somewhere other than its own greatest common \
         causal prefix"
    );
    assert_eq!(
        left_view.arbitrations(),
        right_view.arbitrations(),
        "the two replicas resolved the same conflict at different cuts"
    );

    // The honest work of every non-revoked member survived the merge, at both
    // replicas. Strong removal would have taken one of these two numbers down.
    assert_eq!(
        total(&right[0]),
        3,
        "an honest member's concurrent work was lost when the partition healed"
    );
    assert_eq!(
        total(&left[0]),
        103,
        "an honest member's concurrent work was lost when the partition healed, \
         or an operation delivered before the revocation arrived was withdrawn"
    );

    // The residual, and the distinction that makes it a residual rather than a
    // hole: the same operation arriving *after* the revocation is held.
    assert_eq!(
        right[0].stability().held,
        1,
        "the revoked principal's operation was neither delivered nor held at \
         the replica that never admitted it, which leaves dropped"
    );
    assert!(
        right.plane().read().dag().resolve(&left_cut).is_resolved(),
        "the hold is governance lag rather than the writer check, so it says \
         nothing about the merged member set"
    );
}

/// gm15, from the D2 validation plan.
///
/// Setup: the capture scenario built on replicas rather than on a constructed
/// DAG. Two partitions, one Byzantine admin signing contradictory revocations on
/// both sides, each side's quorum certifying because the double signature
/// supplies the intersection, then a heal.
///
/// Asserted: both replicas derive an identical void set, both fold to the
/// governance state at the fork's common context, and the equivocator is not the
/// sole surviving admin at either.
///
/// Falsified by: two replicas with the same evidence deriving different void
/// sets, or the attacker standing as sole surviving admin after the merge.
///
/// # What this has that gu5 does not
///
/// `gu5` is the same capture and it is a single-replica computation: one DAG,
/// built by one function, folded at three cuts chosen by the test. It discharges
/// the outcome half of G-A8 and it cannot touch the other half, because
/// "identical at every replica holding both signatures" is not a statement one
/// replica can make. Here there are two governance planes that never saw each
/// other's operations until the heal, and the evidence reaches them in opposite
/// orders — one side is handed the peer's suffix before the ancestor it names.
/// A merge that depended on arrival order fails at the first assertion after the
/// heal; a merge that refused a batch offered backwards fails before it.
///
/// # The gate assertion is what makes this a replica test rather than a fold
///
/// The three governance assertions could in principle be made against two
/// `GovDag` values. What could not is the consequence: each side has been
/// holding a model operation by the writer its own partition revoked, and the
/// heal alone — one merge call, no model traffic — releases it, because the void
/// rule put that writer's authority back. That is the whole claim "the capture
/// does not survive the merge" expressed where a deployment would notice it.
///
/// # Why the attacker is the founder
///
/// It is the one principal whose authority survives having every operation it
/// wrote thrown away. If the void rule discarded an equivocator's whole history
/// rather than the forked part of it, the two honest administrators would lose
/// the admissions that made them administrators, and the attacker would end up
/// holding the cluster alone — which is the capture, arrived at by the rule that
/// was supposed to prevent it.
#[test]
fn a_single_equivocator_capture_does_not_survive_the_merge() {
    let attacker = keypair(1);
    let alice = keypair(2);
    let bob = keypair(3);
    let certificate = quorum_of_two(&attacker);

    let alice_id = member_id(2);
    let bob_id = member_id(3);
    let left_id = member_id(6);
    let right_id = member_id(7);
    let members = [
        alice_id.as_str(),
        bob_id.as_str(),
        left_id.as_str(),
        right_id.as_str(),
    ];

    let mut left = Host::open(certificate.clone());
    host_session(&mut left, &left_id, &members);
    let mut right = Host::open(certificate.clone());
    host_session(&mut right, &right_id, &members);

    // The shared prefix: two administrators, admitted by the founder in a chain
    // so that the founder has forked nothing yet. Offered to the second replica
    // backwards, for the reason gm12 gives.
    let mut prefix = Vec::new();
    for seed in [2u8, 3] {
        let op = approval(left.plane(), &attacker, seed, Role::Admin);
        left.apply(op.clone()).expect("the promotion appends");
        prefix.push(op);
    }
    let seeded = right.merge(prefix.iter().rev().cloned());
    assert!(seeded.is_complete() && seeded.applied().len() == 2);

    let fork = left.plane().gref();
    assert_eq!(
        fork,
        right.plane().gref(),
        "the two partitions do not start from one governance context"
    );
    let at_fork = left
        .plane()
        .read()
        .dag()
        .fold(fork.heads())
        .expect("the fork's common context folds");
    assert_eq!(
        admins(&at_fork),
        BTreeSet::from([attacker.public(), alice.public(), bob.public()]),
        "the fork's common context has three administrators"
    );

    // Partition one, at the left replica: Alice moves against Bob, and the
    // attacker seconds her. Two distinct administrators is the revocation
    // quorum, so it carries.
    let alice_moves = revocation(left.plane(), &alice, 3);
    left.apply(alice_moves.clone())
        .expect("the revocation appends");
    let left_second = revocation(left.plane(), &attacker, 3);
    left.apply(left_second.clone())
        .expect("the second signature appends");

    // Partition two, at the right replica: Bob moves against Alice, and the
    // attacker seconds him too, from a cut that hides partition one.
    let bob_moves = revocation(right.plane(), &bob, 2);
    right
        .apply(bob_moves.clone())
        .expect("the revocation appends");
    let right_second = revocation(right.plane(), &attacker, 2);
    right
        .apply(right_second.clone())
        .expect("the second signature appends");

    // Each side's quorum genuinely certifies while it stands alone, and neither
    // side can see anything wrong. Without this the assertions after the heal
    // would be asserting that nothing ever happened.
    {
        let left_plane = left.plane().read();
        assert!(
            !left_plane.view().is_member(&bob.public()),
            "partition one did not revoke Bob, so its quorum never certified"
        );
        assert!(left_plane.view().equivocators().is_empty());
        let right_plane = right.plane().read();
        assert!(
            !right_plane.view().is_member(&alice.public()),
            "partition two did not revoke Alice"
        );
        assert!(right_plane.view().equivocators().is_empty());
    }

    // The model consequence of each partition's belief: the writer each side has
    // revoked is refused there. Both write under the fork's cut, which both
    // replicas hold, so the hold below can only be the writer check.
    let writers_plane = SharedPlane::from_genesis(certificate);
    assert!(writers_plane.merge(prefix).is_complete());
    let cut = writers_plane.gref();
    let from_bob = writer(&bob_id, &members, &writers_plane)
        .send_in_context(Tally(7), cut.clone(), Vec::new())
        .expect("a tally is always enabled");
    let from_alice = writer(&alice_id, &members, &writers_plane)
        .send_in_context(Tally(9), cut.clone(), Vec::new())
        .expect("a tally is always enabled");
    left[0].receive(from_bob);
    right[0].receive(from_alice);

    assert!(
        left.plane().read().dag().resolve(&cut).is_resolved()
            && right.plane().read().dag().resolve(&cut).is_resolved(),
        "the declared cut is unresolved at a receiver, so a hold below would be \
         lag rather than a fence"
    );
    for (side, host) in [("left", &left), ("right", &right)] {
        assert_eq!(
            host[0].stability().held,
            1,
            "{side}: the revoked writer's operation was neither delivered nor \
             held, which leaves dropped"
        );
        assert_eq!(total(&host[0]), 0, "{side}: it was delivered");
    }

    // The heal. Each replica is handed the other partition's two operations, and
    // the left replica is handed them backwards — the second signature before
    // the revocation it seconds — which is what a peer's gossip does and what a
    // merge that could not park an early operation would refuse outright.
    let into_left = left.merge([right_second.clone(), bob_moves.clone()]);
    let into_right = right.merge([alice_moves.clone(), left_second.clone()]);
    assert_eq!(
        into_left.applied(),
        &[*bob_moves.hash(), *right_second.hash()],
        "a peer's suffix was applied before the ancestor it names, or the batch \
         was refused for being offered backwards"
    );
    assert_eq!(
        into_right.applied(),
        &[*alice_moves.hash(), *left_second.hash()]
    );
    assert!(into_left.is_complete() && into_right.is_complete());

    let left_view = left.plane().read().view().clone();
    let right_view = right.plane().read().view().clone();

    // The first claim: the same evidence, two replicas, one void set. The
    // operations that certified both quorums are exactly the two the double
    // signature proves are a fork.
    assert_eq!(
        left_view.voids(),
        right_view.voids(),
        "two replicas holding the same evidence derived different void sets, \
         which makes convergence a function of arrival order"
    );
    assert_eq!(
        left_view.voids(),
        &BTreeSet::from([*left_second.hash(), *right_second.hash()]),
        "exactly the attacker's two forked operations are void, and nothing it \
         wrote before the fork"
    );
    assert_eq!(
        left_view.equivocators(),
        &BTreeSet::from([attacker.public()]),
        "the double signature is the proof, and it names one author"
    );
    assert_eq!(left_view.equivocators(), right_view.equivocators());

    // The second claim: the fold reverts to the governance state at the fork's
    // common context. Each side's revocation is left standing on one honest
    // signature, which is below a quorum of two.
    assert_eq!(
        left_view.members(),
        at_fork.members(),
        "the fold did not revert to the governance state at the fork's common \
         context"
    );
    assert_eq!(left_view.members(), right_view.members());

    // The third claim, and the one the whole rule exists for.
    assert_ne!(
        admins(&left_view),
        BTreeSet::from([attacker.public()]),
        "the attacker is the sole surviving administrator, which is the capture"
    );
    assert_eq!(
        admins(&left_view),
        BTreeSet::from([attacker.public(), alice.public(), bob.public()])
    );
    assert_eq!(admins(&left_view), admins(&right_view));

    // And the consequence at the gate: the merge alone, with no model traffic of
    // any kind, released the work of the writer each side had fenced.
    assert_eq!(
        total(&left[0]),
        7,
        "the void rule restored Bob's authority and the left replica went on \
         holding his operation"
    );
    assert_eq!(total(&right[0]), 9);
    assert_eq!(left[0].stability().held, 0);
    assert_eq!(right[0].stability().held, 0);
}

// ---------------------------------------------------------------------------
// The four tests below are not in the D2 validation plan's named list. They were
// added when an adversarial review reproduced four defects that no plan test
// reaches, and each one is named for the defect rather than for a `g` label so
// that nobody later mistakes it for a criterion being discharged. Three assert
// fixes; the fourth is `#[ignore]`d and fails, and says why.
// ---------------------------------------------------------------------------

/// The gate and the denominator mask answer about one writer with one voice.
///
/// Setup: a governed two-member session, and a third replica whose id is a plain
/// string rather than a public key's display form — an ungoverned peer during a
/// rollout, or any `REPLICA_ID` predating this branch. It writes once.
///
/// Asserted: whatever the plane decides about it, the two questions decide it
/// alike. If its operation is delivered then its column is counted, and if its
/// column is masked then its operation is held. The assertion is written as the
/// biconditional rather than as the answer, so that closing the door flips both
/// halves and this test keeps holding.
///
/// **M3 closed it, and both halves flipped.** The branch used to answer the
/// first way — delivered and counted — because the gate read an id that is not a
/// key as "outside governance, admit". It now answers the second: the gate
/// admits an unauthenticated writer only if it is one of the receiver's own
/// bootstrap members, `"rollout-node-7"` is not, and the denominator mask agrees
/// with it. So the operation is held and the column is masked. That is defect B1
/// closed, and this test is where the closure is visible as a change of answer
/// rather than as a change of code.
///
/// Falsified by: exactly the state the review found. The gate read a non-key id
/// as "outside governance, admit"; the mask read the same id as "not a
/// principal, do not count". The writer was then a full participant of the model
/// log whose acknowledgement no stability frontier ever waited for — so
/// `prune_outbox` deleted its replay buffer everywhere, and the reported stable
/// prefix under-counted by exactly its own contribution.
#[test]
fn an_ungoverned_writers_operations_and_its_column_are_decided_alike() {
    let founder = keypair(1);
    let certificate = genesis(&founder);
    let member_a = member_id(2);
    let member_b = member_id(3);
    let members = [member_a.as_str(), member_b.as_str()];

    let (mut a, plane_a) = governed(&member_a, &members, &certificate);
    for principal in [2, 3] {
        let approve = admission(&plane_a, &founder, principal);
        plane_a.apply(approve).expect("the admission appends");
    }
    a.drain_ready();

    // A name, not a key. Nothing in G mentions it and nothing in G can.
    let mut stranger = ungoverned("rollout-node-7", &["rollout-node-7"]);
    let message = stranger.send(Tally(42)).expect("a tally is always enabled");
    a.receive(message);
    a.drain_ready();

    let delivered = total(&a) == 42;
    let counted = a
        .tcsb()
        .matrix_clock()
        .is_admitted(index_of(&a, "rollout-node-7"));
    assert_eq!(
        delivered, counted,
        "the gate and the mask disagreed about one writer: delivered={delivered}, \
         counted={counted}. A writer admitted into the log and left out of the \
         denominator is one whose replay buffer every peer prunes and whose \
         operations no frontier waits for"
    );

    // And the consequence the review measured, asserted directly and in both
    // directions, because which of them holds is the branch's answer rather
    // than the invariant. Work this replica *delivered* has to stay relayable —
    // that is the defect the review found, a masked participant whose outbox
    // every peer pruned to nothing within three rounds. Work it *refused* has to
    // stay out of the outbox and inside the hold, which is `gm2`'s rule: a
    // replica may not relay what it would not apply.
    let (mut b, plane_b) = governed(&member_b, &members, &certificate);
    for principal in [2, 3] {
        let approve = admission(&plane_b, &founder, principal);
        plane_b.apply(approve).expect("the admission appends");
    }
    b.drain_ready();
    for _ in 0..3 {
        exchange(&mut a, &mut b);
    }
    let relayable = a.tcsb().outbox().any(|event| event.op().0 == 42);
    let buffered = a.tcsb().held().any(|event| event.op().0 == 42);
    if delivered {
        assert!(
            relayable,
            "an operation this replica delivered was dropped from every buffer \
             that could serve it again"
        );
    } else {
        assert!(
            buffered && !relayable,
            "a refused operation is held and never relayed: held={buffered}, \
             relayable={relayable}"
        );
    }
}

/// A relaying peer cannot choose the governance cut a receiver judges under.
///
/// Setup: two approved members and a governed receiver whose plane holds both
/// admissions, so *either* cut resolves locally and the hold-for-lag answer is
/// out of the way. An approved writer signs an operation under the current cut;
/// a relay rewrites the gref to the earlier one — the only field it changes —
/// and hands the frame on.
///
/// Asserted: the untampered frame is delivered, and the rewritten one is not.
///
/// Falsified by: the rewritten frame being delivered, which is the state this
/// branch was in before model operations were signed. The gref is the whole of
/// the gate's input, so a peer that can rewrite it in flight decides which
/// governance state a receiver judges a writer under — it can hand a receiver a
/// cut in which a since-revoked principal was still a member. `gu11` asserts the
/// same coverage over the bytes; this asserts it where it bites, which is a
/// receiver's delivery path.
#[test]
fn a_gref_rewritten_in_flight_is_refused() {
    let founder = keypair(1);
    let certificate = genesis(&founder);
    let writer_id = member_id(2);
    let receiver_id = member_id(3);
    let members = [writer_id.as_str(), receiver_id.as_str()];

    let (mut receiver, plane) = governed(&receiver_id, &members, &certificate);
    let writers_plane = SharedPlane::from_genesis(certificate.clone());

    // Two governance operations, so that there are two cuts the receiver holds
    // and the tamper is not simply a cut it has never seen.
    let mut cuts = Vec::new();
    for principal in [2u8, 3] {
        let approve = admission(&writers_plane, &founder, principal);
        writers_plane
            .apply(approve.clone())
            .expect("the admission appends");
        plane
            .apply(approve)
            .expect("it appends at the receiver too");
        cuts.push(writers_plane.gref());
    }
    receiver.drain_ready();
    let (earlier, current) = (cuts[0].clone(), cuts[1].clone());
    assert_ne!(earlier, current, "the two cuts have to differ");

    let mut scribe = writer(&writer_id, &members, &writers_plane);
    let honest = scribe
        .send_in_context(Tally(1), current.clone(), Vec::new())
        .expect("a tally is always enabled");
    assert_eq!(
        honest.event().authorship(),
        Authorship::Proven,
        "the writer did not sign, so the tamper below would prove nothing"
    );
    let tampered = rewrite_gref(&honest, earlier);

    receiver.receive(tampered);
    receiver.drain_ready();
    assert_eq!(
        total(&receiver),
        0,
        "a frame whose gref a relay rewrote was delivered, so the gate's own \
         input is chosen by whoever passes the frame on"
    );
    // P-O8 (DT.18): `eab1c73` asserted `held == 1`, "and it was kept, not
    // dropped". The rewritten frame's signature is refuted, and a refuted copy
    // is refused before it occupies a hold slot (Cam's O8).
    assert_eq!(
        receiver.stability().held,
        0,
        "a frame whose signature is refuted was kept in the hold"
    );

    // The control: the same operation, untouched, is delivered. Without this the
    // refusal above could be a session that never worked.
    let mut honest_scribe = writer(&writer_id, &members, &writers_plane);
    let untouched = honest_scribe
        .send_in_context(Tally(5), current, Vec::new())
        .expect("a tally is always enabled");
    let (mut fresh, fresh_plane) = governed(&receiver_id, &members, &certificate);
    for principal in [2u8, 3] {
        let approve = admission(&fresh_plane, &founder, principal);
        fresh_plane.apply(approve).expect("the admission appends");
    }
    fresh.drain_ready();
    fresh.receive(untouched);
    fresh.drain_ready();
    assert_eq!(
        total(&fresh),
        5,
        "the untampered operation was refused, so the assertion above \
         discriminates nothing"
    );
}

/// A signature by the wrong key under somebody else's name is impersonation,
/// and it is refused at the delivery path.
///
/// Setup: an approved member, and an impostor that bootstraps under that
/// member's id — the id is public, it is the member's key in hexadecimal — and
/// signs with a key of its own.
///
/// Asserted: the receiver refuses it. Falsified by: delivery, which is a replica
/// writing into a model log as a principal whose private half it does not hold.
#[test]
fn a_signature_under_another_principals_id_is_refused() {
    let founder = keypair(1);
    let certificate = genesis(&founder);
    let member = member_id(2);
    let receiver_id = member_id(3);
    let members = [member.as_str(), receiver_id.as_str()];

    let (mut receiver, plane) = governed(&receiver_id, &members, &certificate);
    let writers_plane = SharedPlane::from_genesis(certificate);
    for principal in [2u8, 3] {
        let approve = admission(&writers_plane, &founder, principal);
        writers_plane
            .apply(approve.clone())
            .expect("the admission appends");
        plane
            .apply(approve)
            .expect("it appends at the receiver too");
    }
    receiver.drain_ready();

    // The impostor answers to the member's id and holds a different key. The
    // bootstrap exemption does not save it: the frame carries a signature, so
    // the claim is refuted rather than absent.
    let mut impostor = writer(&member, &members, &writers_plane);
    impostor.set_authenticator(Box::new(ModelSigner::new(keypair(7))), log_id().as_str());
    let frame = impostor
        .send_in_context(Tally(42), writers_plane.gref(), Vec::new())
        .expect("a tally is always enabled");

    receiver.receive(frame);
    receiver.drain_ready();
    assert_eq!(
        total(&receiver),
        0,
        "a replica signing with its own key under an approved member's id was \
         delivered"
    );
    // P-O8 (DT.18): `eab1c73` asserted `held == 1`. The impostor's signature
    // is refuted, and a refuted copy is refused before it occupies a hold
    // slot (Cam's O8).
    assert_eq!(
        receiver.stability().held,
        0,
        "an impostor's refuted frame was kept in the hold"
    );
}

/// The same frame with one field replaced, as a peer on the path would produce
/// it: everything else, signature included, copied across verbatim.
fn rewrite_gref(message: &EventMessage<Op>, gref: Gref) -> EventMessage<Op> {
    let event = message.event();
    let rewritten = Event::governed(
        event.id().clone(),
        *event.lamport(),
        *event.op(),
        event.version().clone(),
        gref,
        event.predecessors().to_vec(),
    )
    .with_signature(event.signature().copied());
    EventMessage::new(rewritten, message.resolver().clone())
}

/// A revocation does not freeze causal stability for the rest of the session.
///
/// Setup: three approved members, a session already advancing, then one of them
/// revoked at the two survivors. The survivors go on working.
///
/// Asserted: the stable frontier keeps moving afterwards, and the revoked row
/// leaves the denominator.
///
/// Falsified by: the state the review measured. A revoked replica's row stays in
/// the matrix — revocation is not eviction — and its operations are held from the
/// revocation onwards, so the row is counted *and* frozen at the same instant.
/// The column-wise minimum is then pinned at that row's last-known knowledge and
/// never advances again: measured at `stable_prefix` 4 before the revocation and
/// 4 after eight further honest rounds, with the outbox growing without bound
/// because nothing was ever compacted out of it again. That is the E4
/// silent-member phenomenon reached through the revocation path, and it
/// contradicts G-A4's framing of a revocation as a cheap local act.
#[test]
fn a_revocation_leaves_the_survivors_frontier_advancing() {
    let founder = keypair(1);
    let certificate = genesis(&founder);
    let writer_id = member_id(2);
    let left_id = member_id(3);
    let right_id = member_id(4);
    let members = [writer_id.as_str(), left_id.as_str(), right_id.as_str()];

    let (mut scribe, plane_scribe) = governed(&writer_id, &members, &certificate);
    let (mut left, plane_left) = governed(&left_id, &members, &certificate);
    let (mut right, plane_right) = governed(&right_id, &members, &certificate);
    for principal in [2, 3, 4] {
        let approve = admission(&plane_left, &founder, principal);
        plane_scribe
            .apply(approve.clone())
            .expect("the admission appends");
        plane_left
            .apply(approve.clone())
            .expect("the admission appends");
        plane_right.apply(approve).expect("the admission appends");
    }
    scribe.drain_ready();
    left.drain_ready();
    right.drain_ready();

    // A session that is genuinely advancing, with all three members writing and
    // acknowledging, so that a stall afterwards is a stall and not a session
    // that never started. All three have to move: a frontier is a minimum over
    // the admitted rows, so one silent member pins it at zero and this test
    // would then be measuring the E4 phenomenon rather than the revocation.
    let mut cluster = [scribe, left, right];
    for _ in 0..3 {
        mesh_round(&mut cluster);
    }
    // The revoked writer is dropped here rather than kept: it writes nothing
    // more, which is the point — its row can never advance again, and a counted
    // row that can never advance is what this test is about.
    let [_scribe, mut left, mut right] = cluster;
    let before = left.stability();
    assert!(before.stable_prefix > 0, "the survivors are not writing");

    // Revoked at the two survivors, and at neither the writer's own plane nor
    // its replica: a revoked member is not asked to agree.
    let revoke = revocation(&plane_left, &founder, 2);
    plane_left
        .apply(revoke.clone())
        .expect("the revocation appends");
    plane_right.apply(revoke).expect("the revocation appends");
    left.drain_ready();
    right.drain_ready();

    // Only the survivors from here on: a revoked member is not asked to write.
    for _ in 0..4 {
        exchange(&mut left, &mut right);
    }
    let after = left.stability();

    assert!(
        after.stable_prefix > before.stable_prefix,
        "the frontier stopped at the revocation and never moved again ({} -> \
         {}), which is compaction ending for the whole session",
        before.stable_prefix,
        after.stable_prefix
    );
    assert!(
        !left
            .tcsb()
            .matrix_clock()
            .is_admitted(index_of(&left, &writer_id)),
        "the revoked writer's row is still counted, so it pins every column at \
         the knowledge it had when it was revoked"
    );
}

/// A replica holding refused work is not a fresh joiner, and does not adopt.
///
/// Setup: a receiver whose governance plane is behind a writer's, so the gate
/// holds the writer's operation. A donor that is ahead offers a state transfer.
///
/// Asserted: the transfer is refused, the hold survives, and the operation the
/// gate declined is not applied.
///
/// Falsified by: the path the review reproduced. `Replica::adopt` installed a
/// donor's clock, suffix and compacted log with the gate never consulted, and
/// `Tcsb::adopt` cleared the held map without telling anyone; the network guard
/// that was supposed to confine this to fresh joiners read "no history" as
/// "nothing delivered", which is true of a replica sitting on a whole
/// partition's held work. The joiner then applied exactly what it had refused.
#[test]
fn a_replica_holding_refused_work_refuses_a_state_transfer() {
    let founder = keypair(1);
    let certificate = genesis(&founder);
    let writer_id = member_id(2);
    let donor_id = member_id(3);
    let members = [writer_id.as_str(), donor_id.as_str()];

    // The donor is ahead: it has applied the admission, so it admits the writer.
    let (mut donor, donor_plane) = governed(&donor_id, &members, &certificate);
    let approve = admission(&donor_plane, &founder, 2);
    donor_plane
        .apply(approve.clone())
        .expect("the admission appends");
    donor.drain_ready();

    // The joiner is behind: same genesis, and the admission never applied. Not
    // bootstrapped into the member list, because a state transfer is what a
    // replica that knows nobody asks for.
    let joiner_plane = SharedPlane::from_genesis(certificate.clone());
    let mut joiner = fresh_node("joiner");
    joiner.set_oracle(joiner_plane.oracle());

    let writers_plane = SharedPlane::from_genesis(certificate);
    writers_plane
        .apply(approve)
        .expect("the admission appends at the writer too");
    let mut scribe = writer(&writer_id, &members, &writers_plane);
    let message = scribe
        .send_in_context(Tally(5), writers_plane.gref(), Vec::new())
        .expect("a tally is always enabled");

    donor.receive(message.clone());
    donor.drain_ready();
    assert_eq!(total(&donor), 5, "the donor admits the writer");

    joiner.receive(message);
    joiner.drain_ready();
    assert_eq!(
        joiner.stability().held,
        1,
        "the joiner's plane is behind, so the gate has to be holding this"
    );
    assert_eq!(total(&joiner), 0);

    let refused = joiner
        .try_adopt(donor.snapshot(), donor.log().clone())
        .expect_err("a replica holding refused work is not a fresh joiner");
    assert_eq!(refused.held, 1);
    assert_eq!(refused.delivered, 0, "the hole the old guard read through");

    assert_eq!(
        joiner.stability().held,
        1,
        "the hold was discarded by a transfer the joiner should not have taken"
    );
    assert_eq!(
        total(&joiner),
        0,
        "the joiner applied, through a state transfer, exactly the operation \
         its own gate refused"
    );
}

// ---------------------------------------------------------------------------
// M4 — the tentative fence and monotone survival.
//
// `gm5`, `gm6`, `gm7`, `gm13` and `gm14` from the D2 validation plan. This is
// the semantics D2's central claim is about, so the shared vocabulary is worth
// stating once rather than in each doc.
//
// A revoked writer's *later* work is refused outright and permanently: the
// receiver applied the revocation, the writer's declared cut contains it, and
// there is nothing to race. Its *concurrent* work — issued under a cut that does
// not contain the revocation — is neither refused nor delivered. It is fenced,
// and it becomes deliverable permanently, at that replica and at every other,
// the moment some surviving member's operation names it as a predecessor.
//
// The tie is operational rather than declarative, and that is the whole design
// decision. The declarative version — "a survivor delivered it before delivering
// the revocation" — reads correctly and is unprovable: a survivor that delivers
// and then dies without publishing has made a fact nobody can point at. `gm7` is
// that survivor, and it is the test the easy implementation fails.
// ---------------------------------------------------------------------------

/// The governance history the fence tests hand every replica: admissions for
/// each named principal, then a revocation of each withdrawn one.
///
/// Signed once as a chain off a scratch plane and cloned, so that every plane
/// below can be given byte-identical operations in the same order — which is
/// what makes "the same head set" a fact about these tests rather than a hope.
/// The revocations come back separately because the point of every test here is
/// to give them to some replicas and not others, or in one order rather than
/// another.
fn admissions_then_revocations(
    certificate: &GenesisCertificate,
    admin: &ReplicaKeypair,
    approve: &[u8],
    revoke: &[u8],
) -> (Vec<SignedGovOp>, Vec<SignedGovOp>) {
    let scratch = SharedPlane::from_genesis(certificate.clone());
    let admissions: Vec<SignedGovOp> = approve
        .iter()
        .map(|principal| {
            let op = admission(&scratch, admin, *principal);
            scratch.apply(op.clone()).expect("the admission appends");
            op
        })
        .collect();
    let revocations: Vec<SignedGovOp> = revoke
        .iter()
        .map(|principal| {
            let op = revocation(&scratch, admin, *principal);
            scratch.apply(op.clone()).expect("the revocation appends");
            op
        })
        .collect();
    (admissions, revocations)
}

/// A governed replica that has already applied a governance history.
///
/// The state every replica in a fence test starts from: the cluster exists, the
/// members are admitted, and nothing has been revoked yet at *this* replica.
fn governed_with(
    id: &str,
    members: &[&str],
    certificate: &GenesisCertificate,
    history: &[SignedGovOp],
) -> (Node, SharedPlane) {
    let (mut replica, plane) = governed(id, members, certificate);
    for op in history {
        plane.apply(op.clone()).expect("the operation appends");
    }
    replica.drain_ready();
    (replica, plane)
}

/// Ask a plane directly what it makes of one operation.
///
/// The gate's own answer rather than its effect, which is what `gm6` compares
/// across integration orders and what `gm5` reads to show that an acquittal
/// already given is not withdrawn. The authorship and the digest are recomputed
/// here exactly as a receiver's delivery path recomputes them — from the bytes
/// that arrived, never from the message's own `authorship`, which is the
/// *writer's* conclusion and is not on the wire.
fn ask(plane: &SharedPlane, message: &EventMessage<Op>, bootstrap: bool) -> Verdict {
    let event = message.event();
    let verifier = ModelSigner::verifier();
    // P-API: the receiving log's id, through the entry point every governed
    // `Tcsb` attests with (note 28 section 2.2).
    let attestation = EventAuthenticator::<Op>::attest_for(&verifier, log_id().as_str(), event);
    let request = AdmissionRequest::new(event.id(), event.gref(), event.predecessors())
        .with_authorship(attestation.authorship)
        .with_lamport(*event.lamport())
        .with_digest(attestation.digest)
        .from_bootstrap(bootstrap);
    plane.read().verdict(&request)
}

/// The name another operation would use to tie this one.
fn name_of(message: &EventMessage<Op>) -> Hash {
    message
        .event()
        .digest()
        .expect("a signing replica names what it writes")
}

/// gm5, from the D2 validation plan.
///
/// Setup: three approved members, `revoke(a)` applied at one of them, and `a`'s
/// operation issued concurrently with it.
///
/// Asserted, in order: the receiver that applied the revocation first *fences*
/// `a`'s concurrent operation rather than dropping it or delivering it; once a
/// surviving member's operation names it as a predecessor and reaches that
/// receiver, the receiver accepts it; and it is never withdrawn afterwards, not
/// even when the cluster revokes the very survivor whose operation tied it.
///
/// Falsified by: acceptance without a tie, or an acceptance later withdrawn.
/// Discharges G-A5.
///
/// # What this test used to be, and what changed
///
/// It was written down during M3 as an executable statement of what M4 owed —
/// `#[ignore]`d, failing, and named for what it asserts rather than carrying the
/// plan's prescribed name so that nobody could grep the prescribed name and find
/// something passing. Making it pass exposed a second defect in the test itself,
/// which is recorded here rather than quietly repaired: **the revoking replica
/// was never given the operation it was supposed to fence.** It applied the
/// revocation, received the survivor's tie, and was expected to render a total
/// that included work it had never been sent. No implementation could have
/// satisfied it. The scenario the validation plan describes is the one now
/// written — B applies the revocation, *then* receives `a`'s concurrent
/// operation, then receives the tie — and it is strictly stronger than the old
/// text, because the old text never reached the fence at all.
///
/// Everything else is unchanged, and two assertions were added rather than
/// removed: the fence is asserted as a *verdict* and not only as a held count,
/// and the "never withdrawn" clause is exercised by revoking the tying survivor
/// afterwards, which is the case a re-derived tie predicate would get wrong.
#[test]
fn a_concurrent_operation_survives_if_a_survivor_ties_it() {
    let founder = keypair(1);
    let certificate = genesis(&founder);
    let writer_id = member_id(2);
    let left_id = member_id(3);
    let right_id = member_id(4);
    let members = [writer_id.as_str(), left_id.as_str(), right_id.as_str()];
    let (admissions, revocations) =
        admissions_then_revocations(&certificate, &founder, &[2, 3, 4], &[2]);

    let (mut left, _plane_left) = governed_with(&left_id, &members, &certificate, &admissions);
    let (mut right, plane_right) = governed_with(&right_id, &members, &certificate, &admissions);
    let (mut scribe, writers_plane) =
        governed_with(&writer_id, &members, &certificate, &admissions);

    // The writer's operation, issued under a cut in which it was still a member
    // — which is what "concurrent with the revocation" means from the writer's
    // side, and is all a writer racing a revocation can ever know.
    let concurrent = scribe
        .send_in_context(Tally(5), writers_plane.gref(), Vec::new())
        .expect("a tally is always enabled");

    // `left` hears it before the revocation reaches anybody, and delivers it.
    // That delivery is what the *declarative* tie predicate would have rested
    // on, and `gm7` is where it is shown to be worth nothing.
    left.receive(concurrent.clone());
    left.drain_ready();
    assert_eq!(total(&left), 5, "the writer was still admitted");

    // `right` applies the revocation first, and only then is offered the same
    // operation.
    plane_right
        .apply(revocations[0].clone())
        .expect("the revocation appends");
    right.drain_ready();
    right.receive(concurrent.clone());
    right.drain_ready();

    assert_eq!(
        ask(&plane_right, &concurrent, true),
        Verdict::Fenced,
        "an operation concurrent with the revocation of its author was decided \
         outright instead of being fenced"
    );
    assert_eq!(
        right.stability().held,
        1,
        "the fenced operation was dropped rather than kept"
    );
    assert_eq!(
        total(&right),
        0,
        "a revoked writer's work was delivered with no survivor vouching for it"
    );

    // The survivor's next operation ties the fenced one into the model DAG: it
    // names it as a predecessor, because `left` delivered it and the frontier
    // `left` writes from is exactly what it has delivered.
    let tie = left.send(Tally(1)).expect("a tally is always enabled");
    assert!(
        tie.event().predecessors().contains(&name_of(&concurrent)),
        "the survivor's operation does not name the operation it is meant to \
         tie, so nothing below tests the fence"
    );

    right.receive(tie);
    right.drain_ready();

    assert_eq!(
        total(&right),
        6,
        "the survivor's tie did not lift the fence, so two honest members have \
         stopped converging"
    );
    assert_eq!(right.stability().held, 0, "the fence was not lifted");
    assert_eq!(
        right.stability().pending,
        0,
        "the survivor's own operation is stuck behind a permanently held one"
    );
    assert_eq!(
        ask(&plane_right, &concurrent, true),
        Verdict::Survived,
        "the operation was delivered without the plane recording why"
    );

    // Monotone survival. The cluster now revokes `left` — the very member whose
    // operation supplied the tie. A predicate that re-derived the tie from the
    // current membership would find no surviving witness and withdraw an
    // acquittal it had already given; the record is what makes that impossible.
    let withdraw_the_witness = revocation(&plane_right, &founder, 3);
    plane_right
        .apply(withdraw_the_witness)
        .expect("the revocation appends");
    right.drain_ready();

    assert_eq!(
        total(&right),
        6,
        "delivered work was withdrawn, which D2 forbids outright"
    );
    assert_eq!(
        ask(&plane_right, &concurrent, true),
        Verdict::Survived,
        "revoking the witness withdrew an acquittal it had already given, so \
         survival is not monotone"
    );
}

/// gm7, from the D2 validation plan.
///
/// Setup: a survivor delivers the fenced operation and is then stopped before it
/// broadcasts anything at all. The remaining members go on working.
///
/// Asserted: the operation stays fenced at every replica that applied the
/// revocation before receiving it, through as much honest traffic as you like,
/// because no operation in anybody's log names it.
///
/// Falsified by: any replica accepting on the strength of an unpublished
/// delivery — which is exactly what the declarative predicate would do, since
/// the witness here *did* deliver it before it delivered the revocation.
///
/// # Why this is the test that chooses the predicate
///
/// The declarative rule and the operational rule agree on every execution in
/// which the witness keeps participating; `gm5` cannot tell them apart. They
/// disagree here, and the disagreement is not a matter of taste: under the
/// declarative rule the operation is entitled to survive and *no replica can
/// ever establish that it is*, so two replicas holding identical logs would
/// disagree for ever about an operation neither of them can point at. The
/// operational rule makes the entitlement a thing in the log — one operation
/// naming another — so it either exists and everybody can see it, or it does not
/// exist.
#[test]
fn a_witness_that_dies_without_publishing_does_not_decide() {
    let founder = keypair(1);
    let certificate = genesis(&founder);
    let writer_id = member_id(2);
    let witness_id = member_id(3);
    let right_id = member_id(4);
    let far_id = member_id(5);
    let members = [
        writer_id.as_str(),
        witness_id.as_str(),
        right_id.as_str(),
        far_id.as_str(),
    ];
    let (admissions, revocations) =
        admissions_then_revocations(&certificate, &founder, &[2, 3, 4, 5], &[2]);

    let (mut witness, _witness_plane) =
        governed_with(&witness_id, &members, &certificate, &admissions);
    let (mut right, plane_right) = governed_with(&right_id, &members, &certificate, &admissions);
    let (mut far, plane_far) = governed_with(&far_id, &members, &certificate, &admissions);
    let (mut scribe, writers_plane) =
        governed_with(&writer_id, &members, &certificate, &admissions);

    let concurrent = scribe
        .send_in_context(Tally(5), writers_plane.gref(), Vec::new())
        .expect("a tally is always enabled");

    // The witness delivers it, which under the declarative predicate is the
    // whole of the entitlement.
    witness.receive(concurrent.clone());
    witness.drain_ready();
    assert_eq!(
        total(&witness),
        5,
        "the witness never delivered it, so this test would pass for the wrong \
         reason"
    );
    // And then stops, having published nothing. Dropped rather than merely left
    // idle, so that no later line of this test can accidentally speak for it.
    drop(witness);

    for (replica, plane) in [(&mut right, &plane_right), (&mut far, &plane_far)] {
        plane
            .apply(revocations[0].clone())
            .expect("the revocation appends");
        replica.drain_ready();
        replica.receive(concurrent.clone());
        replica.drain_ready();
    }

    // The survivors keep working. Their operations name what *they* have
    // delivered, which does not include the fenced one, so none of them is a
    // tie — and the fence is asserted against a session that is genuinely
    // moving rather than one that has stopped.
    for _ in 0..4 {
        exchange(&mut right, &mut far);
    }

    for (name, replica, plane) in [("right", &right, &plane_right), ("far", &far, &plane_far)] {
        assert_eq!(
            ask(plane, &concurrent, true),
            Verdict::Fenced,
            "{name} decided a fenced operation on the strength of a delivery \
             nobody published"
        );
        assert_eq!(
            replica.stability().held,
            1,
            "{name} did not keep the fenced operation"
        );
        assert_eq!(
            total(&replica),
            8,
            "{name} rendered the fenced writer's contribution, so the fence \
             admitted work no survivor ever vouched for"
        );
    }
}

/// gm6, from the D2 validation plan.
///
/// Setup: the set {revocation, fenced operation, tying operation} delivered in
/// all six orders to six replicas that are otherwise identical.
///
/// Asserted: at equal head sets the six agree — on the rendered state, on what
/// each is still holding, and on the *verdict* the gate gives for the fenced
/// operation.
///
/// Falsified by: order dependence at equal head sets. Discharges G-A6.
///
/// # Why the verdict and not only the state
///
/// Because a state comparison alone would pass against an implementation that
/// reached the same total by different rules — for instance one that armed its
/// evidence on the first revocation, so that a tie seen *before* the revocation
/// was never recorded. Three of these six orders present the tie first, and such
/// an implementation renders 6 in all six while answering `Fenced` in three of
/// them and `Survived` in the other three. That is order dependence in the
/// predicate G-A6 is about, and it is invisible from the state.
#[test]
fn the_fold_verdict_does_not_depend_on_integration_order() {
    let founder = keypair(1);
    let certificate = genesis(&founder);
    let writer_id = member_id(2);
    let tying_id = member_id(3);
    let receiver_id = member_id(4);
    let members = [writer_id.as_str(), tying_id.as_str(), receiver_id.as_str()];
    let (admissions, revocations) =
        admissions_then_revocations(&certificate, &founder, &[2, 3, 4], &[2]);

    // The three items, built once so that all six replicas integrate byte-
    // identical operations and the only variable is the order.
    let (mut scribe, writers_plane) =
        governed_with(&writer_id, &members, &certificate, &admissions);
    let fenced = scribe
        .send_in_context(Tally(5), writers_plane.gref(), Vec::new())
        .expect("a tally is always enabled");
    let (mut survivor, _survivor_plane) =
        governed_with(&tying_id, &members, &certificate, &admissions);
    survivor.receive(fenced.clone());
    survivor.drain_ready();
    let tying = survivor.send(Tally(1)).expect("a tally is always enabled");
    assert!(
        tying.event().predecessors().contains(&name_of(&fenced)),
        "the tying operation does not name the fenced one, so no order below \
         tests anything"
    );

    /// Which of the three items is being handed over.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Item {
        Revocation,
        Fenced,
        Tying,
    }

    const ORDERS: [[Item; 3]; 6] = [
        [Item::Revocation, Item::Fenced, Item::Tying],
        [Item::Revocation, Item::Tying, Item::Fenced],
        [Item::Fenced, Item::Revocation, Item::Tying],
        [Item::Fenced, Item::Tying, Item::Revocation],
        [Item::Tying, Item::Revocation, Item::Fenced],
        [Item::Tying, Item::Fenced, Item::Revocation],
    ];

    let mut answers = Vec::new();
    for order in ORDERS {
        // Every replica in this loop is the *same* replica, differing only in
        // the order it is handed the three items. Same id, same member list,
        // same governance history, same operations.
        let (mut replica, plane) = governed_with(&receiver_id, &members, &certificate, &admissions);
        for item in order {
            match item {
                Item::Revocation => {
                    plane
                        .apply(revocations[0].clone())
                        .expect("the revocation appends");
                    replica.drain_ready();
                }
                Item::Fenced => replica.receive(fenced.clone()),
                Item::Tying => replica.receive(tying.clone()),
            }
        }
        replica.drain_ready();
        answers.push((
            order,
            total(&replica),
            replica.stability().held,
            replica.stability().pending,
            ask(&plane, &fenced, true),
        ));
    }

    let (first_order, state, held, pending, verdict) = answers[0].clone();
    assert_eq!(
        state, 6,
        "the fenced operation never survived in any order, so the comparison \
         below is between six failures"
    );
    assert_eq!(verdict, Verdict::Survived);
    for (order, other_state, other_held, other_pending, other_verdict) in &answers[1..] {
        assert_eq!(
            *other_state, state,
            "{order:?} rendered {other_state} where {first_order:?} rendered \
             {state}"
        );
        assert_eq!(*other_held, held, "{order:?} is holding something else");
        assert_eq!(
            *other_pending, pending,
            "{order:?} has a different inbox at the same head set"
        );
        assert_eq!(
            *other_verdict, verdict,
            "{order:?} answered {other_verdict:?} where {first_order:?} \
             answered {verdict:?}, at the same head set"
        );
    }
}

/// gm13, from the D2 validation plan.
///
/// Setup: a fenced operation, a tie, an acceptance, and then an audit pass over
/// the governance-side record alone — no replica's memory, no model log, no
/// rendered state.
///
/// Asserted: who was fenced, by which revocation, and on which tie, all
/// reconstructible from that record.
///
/// Falsified by: a fencing that leaves no durable trace. Discharges the audit
/// half of decision (b).
///
/// # Why the record cannot live in the model log
///
/// `TaggedOp` holds only the operation and its `Tag`, `TaggedOp::from` copies
/// only those two, and that conversion is the sole entry point into the PO-Log.
/// So the gref and the predecessor list — everything a fencing is *about* —
/// survive the inbox, the outbox, `pull` and state transfer, and then disappear
/// at the moment of delivery. The record is therefore on the governance side and
/// keyed by the one name both planes share, which is that `Tag`: an auditor
/// holding this record and a model log can match the two without holding any
/// model plaintext, which is exactly the audit replica D2's architecture puts
/// outside every denominator.
#[test]
fn a_fencing_is_attributable_from_the_log_alone() {
    let founder = keypair(1);
    let certificate = genesis(&founder);
    let writer_id = member_id(2);
    let left_id = member_id(3);
    let right_id = member_id(4);
    let members = [writer_id.as_str(), left_id.as_str(), right_id.as_str()];
    let (admissions, revocations) =
        admissions_then_revocations(&certificate, &founder, &[2, 3, 4], &[2]);

    let (mut left, _plane_left) = governed_with(&left_id, &members, &certificate, &admissions);
    let (mut right, plane_right) = governed_with(&right_id, &members, &certificate, &admissions);
    let (mut scribe, writers_plane) =
        governed_with(&writer_id, &members, &certificate, &admissions);
    let concurrent = scribe
        .send_in_context(Tally(5), writers_plane.gref(), Vec::new())
        .expect("a tally is always enabled");

    left.receive(concurrent.clone());
    left.drain_ready();

    assert!(
        plane_right.fence_log().is_empty(),
        "a replica that has fenced nothing has a record of nothing"
    );

    plane_right
        .apply(revocations[0].clone())
        .expect("the revocation appends");
    right.drain_ready();
    right.receive(concurrent.clone());
    right.drain_ready();
    right.receive(left.send(Tally(1)).expect("a tally is always enabled"));
    right.drain_ready();
    assert_eq!(total(&right), 6, "the fence never lifted");

    // From here on, nothing but the record. No replica, no log, no state.
    let record = plane_right.fence_log();
    assert_eq!(
        record.len(),
        2,
        "a fencing and its lifting are two decisions and the record has to \
         carry both: {record:?}"
    );

    let opened = &record[0];
    assert!(!opened.is_survival());
    assert_eq!(
        opened.principal(),
        writer_id.as_str(),
        "the record does not say who was fenced"
    );
    assert_eq!(
        opened.revocation(),
        revocations[0].hash(),
        "the record does not say which revocation fenced them"
    );
    assert_eq!(
        opened.tag().id().origin_id(),
        writer_id.as_str(),
        "the record does not name the operation in terms the model log uses"
    );
    assert_eq!(opened.tag().id().seq(), 1);
    assert_eq!(opened.subject(), &name_of(&concurrent));

    let FenceEntry::Survived { tie, witness, .. } = &record[1] else {
        panic!("the second decision is not a survival: {:?}", record[1]);
    };
    assert_eq!(
        record[1].subject(),
        opened.subject(),
        "the two decisions are about different operations"
    );
    assert_eq!(
        witness.as_str(),
        left_id.as_str(),
        "the record does not say whose operation lifted the fence"
    );
    assert_ne!(
        tie,
        opened.subject(),
        "the record names the fenced operation as its own tie"
    );
    assert_eq!(
        record[1].revocation(),
        revocations[0].hash(),
        "the surviving half of the record lost the revocation it was raced \
         against"
    );
}

/// gm14, from the D2 validation plan — **a documented limit, asserted as one**.
///
/// Setup: a quorum revokes every member of one partition at once, and the
/// partition's in-flight work — including operations by which its members tied
/// one another's — reaches a survivor afterwards.
///
/// Asserted: that work stays fenced, permanently, because no survivor remains to
/// tie it and a revoked writer's tie is not a survivor's tie. The survivors'
/// own work is unaffected and their frontier keeps moving.
///
/// Falsified by: a claim of preservation the design does not make. This asserts
/// the limit rather than pretending it is repaired.
///
/// # What is actually lost, and where the repair would come from
///
/// The fenced operations are *kept* — they are held, not dropped, and a later
/// `approve` of any of those principals lifts the whole fence at once. What is
/// lost is availability, not history: honest work sits undeliverable for as long
/// as the cluster leaves the partition revoked. Composed with note 10's Proposal
/// A the window is salvageable; D2 alone does not salvage it, and this test is
/// where that is written down rather than discovered.
///
/// # The mutual tie is the part that would be easy to get wrong
///
/// The revoked partition's members write on top of each other's work, so the
/// ledger genuinely holds ties for the fenced operations — they are simply ties
/// offered by principals the cluster has just revoked. An implementation that
/// asked "is this operation tied" rather than "is this operation tied *by a
/// survivor*" would admit the whole partition's work on its own recommendation,
/// which is a revoked quorum re-admitting itself.
#[test]
fn a_mass_revocation_leaves_the_partitions_work_fenced() {
    let founder = keypair(1);
    let certificate = genesis(&founder);
    let exiled_one = member_id(2);
    let exiled_two = member_id(3);
    let survivor_id = member_id(4);
    let other_survivor_id = member_id(5);
    let members = [
        exiled_one.as_str(),
        exiled_two.as_str(),
        survivor_id.as_str(),
        other_survivor_id.as_str(),
    ];
    let (admissions, revocations) =
        admissions_then_revocations(&certificate, &founder, &[2, 3, 4, 5], &[2, 3]);

    // The revoked partition, working normally under a cut that predates its own
    // revocation — which is all either of them can know.
    let (mut one, plane_one) = governed_with(&exiled_one, &members, &certificate, &admissions);
    let (mut two, plane_two) = governed_with(&exiled_two, &members, &certificate, &admissions);
    let first = one
        .send_in_context(Tally(5), plane_one.gref(), one.causal_frontier())
        .expect("a tally is always enabled");
    two.receive(first.clone());
    two.drain_ready();
    // The second exile's operation ties the first's. It is a genuine tie in the
    // log; what it is not is a *survivor's*.
    let second = two
        .send_in_context(Tally(7), plane_two.gref(), two.causal_frontier())
        .expect("a tally is always enabled");
    assert!(
        second.event().predecessors().contains(&name_of(&first)),
        "the partition's second operation does not name its first, so the \
         mutual-tie half of this test is not exercised"
    );

    // The quorum revokes both, at both survivors, before either hears anything
    // the partition wrote.
    let (mut survivor, plane_survivor) =
        governed_with(&survivor_id, &members, &certificate, &admissions);
    let (mut other, plane_other) =
        governed_with(&other_survivor_id, &members, &certificate, &admissions);
    for (replica, plane) in [(&mut survivor, &plane_survivor), (&mut other, &plane_other)] {
        for revoke in &revocations {
            plane.apply(revoke.clone()).expect("the revocation appends");
        }
        replica.drain_ready();
        replica.receive(first.clone());
        replica.receive(second.clone());
        replica.drain_ready();
    }

    // The survivors go on working, which is what makes the fence a fence rather
    // than a stopped session.
    for _ in 0..4 {
        exchange(&mut survivor, &mut other);
    }

    for (name, replica, plane) in [
        ("survivor", &survivor, &plane_survivor),
        ("other", &other, &plane_other),
    ] {
        assert_eq!(
            ask(plane, &first, true),
            Verdict::Fenced,
            "{name} admitted a revoked partition's work on the recommendation \
             of the same revoked partition"
        );
        assert_eq!(
            ask(plane, &second, true),
            Verdict::Fenced,
            "{name} admitted the second exile's operation"
        );
        assert_eq!(
            replica.stability().held,
            2,
            "{name} dropped the partition's work instead of fencing it — the \
             limit is that it stays undeliverable, not that it is destroyed"
        );
        assert_eq!(
            total(&replica),
            8,
            "{name} rendered the revoked partition's contribution"
        );
        assert_eq!(
            plane.fence_log().len(),
            2,
            "{name} fenced two operations and recorded a different number"
        );
        assert!(
            plane.fence_log().iter().all(|entry| !entry.is_survival()),
            "{name} recorded a survival where no survivor ever tied anything"
        );
    }
    assert!(
        survivor.stability().stable_prefix > 0,
        "the survivors' own frontier stopped, so this test is measuring a dead \
         session rather than a fence"
    );

    // And the limit is a limit rather than a loss: re-admitting either principal
    // lifts the fence over its work, because the operations were kept.
    //
    // The re-admission has to be a *different decision* and not a re-issue of
    // the original one, and that is a property of the fold rather than of this
    // test. `Approve{p, Member, Human}` twice is one decision with two votes —
    // which is the right rule for a quorum, where two admins signing the same
    // sentence are agreeing rather than deciding twice — so a byte-identical
    // re-admission does not supersede the revocation between them, and deny
    // precedence keeps the principal out. A promotion is unambiguously a new
    // decision, and it is what a cluster re-admitting somebody would actually
    // write.
    let readmit = approval(&plane_survivor, &founder, 2, Role::Admin);
    plane_survivor
        .apply(readmit)
        .expect("the re-admission appends");
    survivor.drain_ready();
    assert_eq!(
        total(&survivor),
        13,
        "the fenced work was not recoverable by re-admitting its author, so it \
         was lost rather than held"
    );
}

/// The fence's real residual — **a documented limit, asserted as one**, and it
/// is wider than the design's own account of it was.
///
/// `fence.rs` used to say the fence's disagreement "is only ever with a replica
/// that has left the conversation, and every replica still participating
/// converges." That is false, and this is the counterexample: a survivor can be
/// approved, signing, publishing and fully participating and still never repair
/// the split, because the repair is driven by a survivor *naming* what it
/// delivered and naming is not the same thing as publishing.
///
/// Setup: gm5's fence exactly — `right` applies the revocation and then receives
/// the writer's concurrent operation — after which the survivor `left`, which
/// delivered that operation, goes on writing with an *empty* predecessor list.
///
/// Asserted: the fence never lifts, and the fenced replica's backlog grows by
/// one for every operation the survivor publishes, because everything the
/// survivor writes is causally after the held operation and cannot be delivered
/// past it. A survivor that had simply stopped would leave one held operation
/// and no backlog, so this shape is strictly worse than the dying witness of
/// `gm7`.
///
/// Also asserted, and it is the part that turned out sharper than expected: the
/// damage is *irreversible at that survivor*. A send replaces a replica's whole
/// frontier with its own new name, so the chain back to the delivered operation
/// is cut at the first silent write and cannot be restored — the same survivor
/// writing carefully from `causal_frontier()` afterwards still names nothing
/// useful, and the fence stays. The repair has to come from a *different*
/// survivor that delivered the same operation and has not cut its own chain, and
/// one operation from that one drains the whole pile at once. So the limit is
/// the naming, and it is one-way.
///
/// Falsified by: a fence that lifts without a name, which would mean the tie
/// predicate had gone declarative; a backlog that stays flat, which would mean
/// this test is not exercising the growth it claims; or a first survivor whose
/// frontier still leads back after it wrote silently, which would mean the cut
/// is not permanent and the limit is narrower than stated.
///
/// # Why this is reachable at all, and where it is not
///
/// `Replica::send_in_context` takes the predecessor list verbatim, so a caller
/// may pass an empty one — which is what this test does. The shipped write path,
/// `moirai_network::GenericNode::apply_op`, passes `causal_frontier()` and so
/// cannot produce this shape; it is reachable from a direct caller of the
/// protocol API. The second reachable shape, a replica with no authenticator
/// whose events carry no digest and whose frontier is therefore empty by
/// construction, is not reachable through `subscribe_to_plane` at all, because
/// that installs a verifier even for a replica with no key.
#[test]
fn a_survivor_that_names_nothing_never_lifts_the_fence_and_the_backlog_grows() {
    let founder = keypair(1);
    let certificate = genesis(&founder);
    let writer_id = member_id(2);
    let left_id = member_id(3);
    let right_id = member_id(4);
    let other_id = member_id(5);
    let members = [
        writer_id.as_str(),
        left_id.as_str(),
        right_id.as_str(),
        other_id.as_str(),
    ];
    let (admissions, revocations) =
        admissions_then_revocations(&certificate, &founder, &[2, 3, 4, 5], &[2]);

    let (mut left, plane_left) = governed_with(&left_id, &members, &certificate, &admissions);
    let (mut right, plane_right) = governed_with(&right_id, &members, &certificate, &admissions);
    let (mut other, plane_other) = governed_with(&other_id, &members, &certificate, &admissions);
    let (mut scribe, writers_plane) =
        governed_with(&writer_id, &members, &certificate, &admissions);

    let concurrent = scribe
        .send_in_context(Tally(5), writers_plane.gref(), Vec::new())
        .expect("a tally is always enabled");

    // Both survivors deliver it. That delivery is the fact a repair rests on;
    // what differs below is whether each of them ever says so.
    for survivor in [&mut left, &mut other] {
        survivor.receive(concurrent.clone());
        survivor.drain_ready();
        assert_eq!(
            total(&survivor),
            5,
            "the writer was still admitted when this survivor heard it"
        );
    }

    plane_right
        .apply(revocations[0].clone())
        .expect("the revocation appends");
    right.drain_ready();
    right.receive(concurrent.clone());
    right.drain_ready();
    assert_eq!(
        ask(&plane_right, &concurrent, true),
        Verdict::Fenced,
        "the operation was decided outright instead of being fenced, so the \
         limit below is not the one under test"
    );

    // `left` goes on publishing, and names nothing. It is approved, signing and
    // fully participating throughout — which is exactly what the account this
    // test corrects said could not happen.
    let mut backlog = Vec::new();
    for _ in 0..5 {
        let silent = left
            .send_in_context(Tally(1), plane_left.gref(), Vec::new())
            .expect("a tally is always enabled");
        assert!(
            !silent
                .event()
                .predecessors()
                .contains(&name_of(&concurrent)),
            "the survivor named the fenced operation after all, so this test \
             is measuring gm5's repair rather than its absence"
        );
        right.receive(silent);
        right.drain_ready();
        backlog.push(right.stability().pending);
    }

    assert_eq!(
        backlog,
        vec![1, 2, 3, 4, 5],
        "the fenced replica's backlog did not grow one for one with what the \
         survivor published, so the pile-up this limit is about is not \
         happening here"
    );
    assert_eq!(
        right.stability().held,
        1,
        "the fenced operation stopped being held"
    );
    assert_eq!(
        total(&right),
        0,
        "a revoked writer's work was delivered with no survivor naming it"
    );
    assert_eq!(
        ask(&plane_right, &concurrent, true),
        Verdict::Fenced,
        "a survivor that named nothing lifted the fence, which would mean the \
         tie predicate had stopped being operational"
    );

    // The chain is broken at the *first* silent operation, and permanently: a
    // send replaces this replica's whole frontier with its own new name, so a
    // survivor that once wrote without naming can never lead a reader back to
    // what it delivered, however carefully it writes afterwards. That is worse
    // than the account this test corrects allowed for, and it is why the repair
    // below has to come from somewhere else.
    let too_late = left
        .send_in_context(Tally(1), plane_left.gref(), left.causal_frontier())
        .expect("a tally is always enabled");
    assert!(
        !too_late
            .event()
            .predecessors()
            .contains(&name_of(&concurrent)),
        "the survivor's frontier led back to what it delivered after all, so \
         the chain was not broken and this limit does not exist"
    );
    right.receive(too_late);
    right.drain_ready();
    assert_eq!(
        ask(&plane_right, &concurrent, true),
        Verdict::Fenced,
        "the fence lifted on an operation that names nothing"
    );

    // Where the repair does come from: the second survivor, which delivered the
    // same operation and has not broken its own chain. One operation from it
    // drains the whole pile at once, which is what makes this a limit on the
    // *naming* and not on the fence.
    let names = other
        .send_in_context(Tally(1), plane_other.gref(), other.causal_frontier())
        .expect("a tally is always enabled");
    assert!(
        names.event().predecessors().contains(&name_of(&concurrent)),
        "the second survivor's frontier does not lead back to what it \
         delivered, so the repair below proves nothing"
    );
    right.receive(names);
    right.drain_ready();

    assert_eq!(right.stability().held, 0, "the fence was not lifted");
    assert_eq!(
        right.stability().pending,
        0,
        "the backlog behind the fenced operation did not drain"
    );
    assert_eq!(
        ask(&plane_right, &concurrent, true),
        Verdict::Survived,
        "the operation was delivered without the plane recording why"
    );
    assert_eq!(
        total(&right),
        12,
        "the fenced replica did not converge on everything it had been holding"
    );
}
