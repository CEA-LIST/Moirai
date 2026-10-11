//! DT.12b oracle, clause 10: the lite arm keeps unproven ties, and the
//! unsigned bootstrap compatibility cases keep their declared behaviour, in
//! each build (vault `spec/items/DT.12b.md`; note 37 finding 5; note 30
//! section 6). Built and run in both builds:
//!
//! ```text
//! cargo test -p moirai-governance --test dt12b_compat                         # crypto
//! cargo test -p moirai-governance --no-default-features --test dt12b_compat   # lite
//! ```
//!
//! The declared behaviour of the gate's `Unproven` arm, read through R1m-f's
//! effective-withdrawal predicate (`GovView::withdrawn`, never the receipt set):
//! crypto, a bootstrap member not withdrawn; lite, the admitted set, or a
//! bootstrap member not withdrawn (`plane.rs`, `writer_verdict`). A
//! withdrawal without authority leaves a bootstrap member's unsigned claim
//! admitted; an effective one ends it. On a replica, every governed log's
//! bootstrap set is its own id alone (note 28 section 4.1, DT.12a), so a
//! remote writer's unsigned operation is held in the crypto build whatever
//! static list the receiver was built with, delivered in the lite build when
//! the writer is admitted, and delivered by an ungoverned receiver in both.
//! The fence evidence filter (`records_evidence`, DT.42): a proven tie is
//! recorded in both builds, a refuted one in neither, and an unproven one in
//! the lite build only, which is the lite arm's stated limit.

use std::convert::Infallible;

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
use moirai_protocol::{
    broadcast::{
        internalizer::Interner,
        message::EventMessage,
        tcsb::{IsTcsbTest, Tcsb},
    },
    crdt::{
        eval::Eval,
        query::{QueryOperation, Read},
        replicated_data_type::{ReplicatedDataType, UsesUnstableService},
    },
    event::id::EventId,
    governance::{
        admission::AdmissionRequest,
        gref::Gref,
        hash::{HASH_LEN, Hash},
        signature::{Authorship, EventAuthenticator},
    },
    log_id::LogId,
    replica::{IsReplica, Replica},
    state::{po_log::VecLog, unstable_state::IsUnstableCore},
};
use serde::{Deserialize, Serialize};

// -----------------------------------------------------------------------------
// Checks
// -----------------------------------------------------------------------------

struct Checks {
    case: String,
    failed: Vec<String>,
    passed: usize,
}

impl Checks {
    fn new(case: &str) -> Self {
        println!("DT.12b CASE {case}: begin");
        Self {
            case: case.to_owned(),
            failed: Vec::new(),
            passed: 0,
        }
    }

    fn check(&mut self, id: &str, ok: bool, detail: impl std::fmt::Display) {
        if ok {
            self.passed += 1;
            println!("DT.12b CHECK {} {id} PASS {detail}", self.case);
        } else {
            self.failed.push(id.to_owned());
            println!("DT.12b CHECK {} {id} FAIL {detail}", self.case);
        }
    }

    fn finish(self) {
        if self.failed.is_empty() {
            println!("DT.12b CASE {}: PASS ({} checks)", self.case, self.passed);
        } else {
            println!(
                "DT.12b CASE {}: FAIL ({} of {} checks failed: {})",
                self.case,
                self.failed.len(),
                self.failed.len() + self.passed,
                self.failed.join(" ")
            );
            panic!(
                "DT.12b case {} failed: {}",
                self.case,
                self.failed.join(" ")
            );
        }
    }
}

fn harness_error(context: &str, detail: impl std::fmt::Display) -> ! {
    panic!("DT.12b HARNESS ERROR {context}: {detail}")
}

#[cfg(feature = "crypto")]
const ARM: &str = "crypto";
#[cfg(not(feature = "crypto"))]
const ARM: &str = "lite";

// -----------------------------------------------------------------------------
// The arm seam (as `governance_ablation.rs` at eab1c73)
// -----------------------------------------------------------------------------

#[cfg(feature = "crypto")]
fn keypair(seed: u8) -> ReplicaKeypair {
    ReplicaKeypair::from_seed(&[seed; SEED_LENGTH])
}

#[cfg(feature = "crypto")]
fn principal(seed: u8) -> Principal {
    keypair(seed).public()
}

#[cfg(not(feature = "crypto"))]
fn principal(seed: u8) -> Principal {
    Principal::from_display_id(&format!("replica-{seed:02}")).expect("a fixture id is non-empty")
}

fn member_id(seed: u8) -> String {
    principal(seed).display_id()
}

#[cfg(feature = "crypto")]
fn mint(op: GovOp, predecessors: Vec<Hash>, author: u8) -> SignedGovOp {
    SignedGovOp::sign(op, predecessors, &keypair(author))
}

#[cfg(not(feature = "crypto"))]
fn mint(op: GovOp, predecessors: Vec<Hash>, author: u8) -> SignedGovOp {
    SignedGovOp::from_parts_unsigned(op, predecessors, principal(author))
}

#[cfg(feature = "crypto")]
fn founding() -> GenesisCertificate {
    GenesisCertificate::create(&keypair(1), "dt-12b-compat", Policy::default())
}

#[cfg(not(feature = "crypto"))]
fn founding() -> GenesisCertificate {
    GenesisCertificate::create_unsigned(principal(1), "dt-12b-compat", Policy::default())
}

/// A receiver's authenticator in this arm: a verifier (crypto) or the Namer
/// (lite).
#[cfg(feature = "crypto")]
fn receiver_authenticator() -> Box<dyn EventAuthenticator<Tally>> {
    Box::new(moirai_governance::ModelSigner::verifier())
}

#[cfg(not(feature = "crypto"))]
fn receiver_authenticator() -> Box<dyn EventAuthenticator<Tally>> {
    Box::new(Namer)
}

/// An authenticator that names operations and signs nothing, in both arms:
/// the writer of an unsigned remote operation.
fn unsigned_writer() -> Box<dyn EventAuthenticator<Tally>> {
    Box::new(moirai_governance::Namer)
}

// -----------------------------------------------------------------------------
// The fixture operation
// -----------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Tally(i64);

impl ReplicatedDataType for Tally {
    type StableState = Vec<Tally>;
    type Rejection = Infallible;
}

impl<U> UsesUnstableService<U> for Tally where U: IsUnstableCore<Self> {}

impl<U> Eval<Read<i64>, U> for Tally
where
    U: IsUnstableCore<Self>,
{
    fn execute_query(
        _q: &Read<i64>,
        stable: &Vec<Tally>,
        unstable: &U,
    ) -> <Read<i64> as QueryOperation>::Response {
        stable.iter().map(|t| t.0).sum::<i64>() + unstable.iter().map(|t| t.op().0).sum::<i64>()
    }
}

type Node = Replica<VecLog<Tally>, Tcsb<Tally>>;

fn log() -> LogId {
    LogId::from_bytes_named([0xC0; 16], "compat")
}

fn total(node: &Node) -> i64 {
    node.query(&Read::<i64>::new())
}

fn wire<T: Serialize + serde::de::DeserializeOwned>(value: &T) -> T {
    serde_json::from_slice(&serde_json::to_vec(value).expect("encode")).expect("decode")
}

// -----------------------------------------------------------------------------
// Governance: the founder (seed 1, Admin), dt-bob (seed 2, Member), W (seed 3,
// approved), B (seed 4, approved then withdrawn), C (seed 5, never approved).
// -----------------------------------------------------------------------------

struct Fixture {
    genesis: GenesisCertificate,
    /// Approve(2), Approve(3), Approve(4) as Members, by the founder, chained.
    approvals: Vec<SignedGovOp>,
    /// Revoke(4) signed by dt-bob, a Member: without authority.
    member_revoke_b: SignedGovOp,
    /// Revoke(4) by the founder: effective.
    admin_revoke_b: SignedGovOp,
}

fn approve(seed: u8) -> GovOp {
    GovOp::Approve {
        principal: principal(seed),
        role: Role::Member,
        credential: Credential::Human,
    }
}

fn revoke(seed: u8) -> GovOp {
    GovOp::Revoke {
        principal: principal(seed),
    }
}

fn fixture() -> Fixture {
    let genesis = founding();
    let scratch = SharedPlane::from_genesis(genesis.clone());
    let mut approvals = Vec::new();
    for seed in [2u8, 3, 4] {
        let op = mint(approve(seed), scratch.gref().heads().to_vec(), 1);
        scratch
            .apply(op.clone())
            .unwrap_or_else(|e| harness_error("fixture", format!("an approval: {e:?}")));
        approvals.push(op);
    }
    let heads = scratch.gref().heads().to_vec();
    let member_revoke_b = mint(revoke(4), heads.clone(), 2);
    let admin_revoke_b = mint(revoke(4), heads, 1);
    Fixture {
        genesis,
        approvals,
        member_revoke_b,
        admin_revoke_b,
    }
}

fn plane_with(f: &Fixture, then: &[&SignedGovOp]) -> SharedPlane {
    let plane = SharedPlane::from_genesis(f.genesis.clone());
    for op in f.approvals.iter().chain(then.iter().copied()) {
        plane.apply(op.clone()).unwrap_or_else(|e| {
            harness_error("fixture", format!("an operation must apply: {e:?}"))
        });
    }
    plane
}

/// The plane's verdict on an unsigned (unproven), named operation by `seed`,
/// declaring an empty cut, with or without the receiver's bootstrap answer.
fn unsigned_verdict(plane: &SharedPlane, seed: u8, bootstrap: bool) -> Verdict {
    let mut interner = Interner::new();
    let (idx, _) = interner.intern(&member_id(seed));
    let origin = EventId::new(idx, 1, interner.resolver().clone());
    let gref = Gref::empty();
    let request = AdmissionRequest::new(&origin, &gref, &[])
        .with_authorship(Authorship::Unproven)
        .with_digest(Some(Hash::from_bytes([seed; HASH_LEN])))
        .from_bootstrap(bootstrap);
    plane.read().verdict(&request)
}

// -----------------------------------------------------------------------------
// The gate's unsigned arm, at the plane
// -----------------------------------------------------------------------------

#[test]
fn dt12b_c10_unsigned_bootstrap_arm_reads_the_effective_withdrawal() {
    let mut c = Checks::new(&format!("c10-bootstrap-arm-{ARM}"));
    let f = fixture();
    let plain = plane_with(&f, &[]);
    let ineffective = plane_with(&f, &[&f.member_revoke_b]);
    let effective = plane_with(&f, &[&f.admin_revoke_b]);
    {
        let p = ineffective.read();
        if p.view().withdrawn().contains(&principal(4)) || !p.view().is_member(&principal(4)) {
            harness_error("fixture", "dt-bob's Revoke(B) must be without effect");
        }
        let p = effective.read();
        if !p.view().withdrawn().contains(&principal(4)) || p.view().is_member(&principal(4)) {
            harness_error("fixture", "the founder's Revoke(B) must be effective");
        }
    }
    for (id, plane, seed, bootstrap, want_admit, what) in [
        (
            "UB-1",
            &plain,
            4,
            true,
            true,
            "a bootstrap member, approved, not withdrawn",
        ),
        (
            "UB-2",
            &ineffective,
            4,
            true,
            true,
            "the same after a withdrawal without authority",
        ),
        (
            "UB-3",
            &effective,
            4,
            true,
            false,
            "the same after an effective withdrawal",
        ),
        (
            "UB-4",
            &plain,
            5,
            true,
            true,
            "a bootstrap member never approved, not withdrawn",
        ),
        (
            "UB-6",
            &plain,
            5,
            false,
            false,
            "neither bootstrap nor approved",
        ),
        (
            "UB-7",
            &effective,
            4,
            false,
            false,
            "not bootstrap, effectively withdrawn",
        ),
    ] {
        let verdict = unsigned_verdict(plane, seed, bootstrap);
        c.check(
            &format!("C10-{id}"),
            (verdict == Verdict::Admit) == want_admit,
            format!("{what}: an unsigned claim answers {verdict:?} (admit expected: {want_admit})"),
        );
    }
    // UB-5, the one difference between the arms: an approved writer outside
    // the bootstrap set, presenting no signature.
    let verdict = unsigned_verdict(&plain, 3, false);
    let want_admit = cfg!(not(feature = "crypto"));
    c.check(
        "C10-UB-5",
        (verdict == Verdict::Admit) == want_admit,
        format!(
            "an approved writer, not bootstrap, unsigned: {verdict:?} (admit expected in the \
             {ARM} arm: {want_admit})"
        ),
    );
    c.finish();
}

// -----------------------------------------------------------------------------
// The evidence filter, at the plane
// -----------------------------------------------------------------------------

#[test]
fn dt12b_c10_fence_evidence_by_authorship() {
    let mut c = Checks::new(&format!("c10-evidence-{ARM}"));
    let f = fixture();
    let subject = Hash::from_bytes([0x77; HASH_LEN]);
    for (id, authorship, want_tie) in [
        ("EV-proven", Authorship::Proven, true),
        ("EV-refuted", Authorship::Refuted, false),
        (
            "EV-unproven",
            Authorship::Unproven,
            cfg!(not(feature = "crypto")),
        ),
    ] {
        let plane = plane_with(&f, &[]);
        let mut interner = Interner::new();
        let (idx, _) = interner.intern(&member_id(3));
        let origin = EventId::new(idx, 1, interner.resolver().clone());
        let gref = Gref::empty();
        let predecessors = [subject];
        let request = AdmissionRequest::new(&origin, &gref, &predecessors)
            .with_authorship(authorship)
            .with_digest(Some(Hash::from_bytes([0x33; HASH_LEN])));
        let before = plane.read().tie_count();
        plane.write().witness(&request);
        let after = plane.read().tie_count();
        c.check(
            &format!("C10-{id}"),
            (after > before) == want_tie,
            format!(
                "a {authorship:?} frame naming a predecessor: ties {before} -> {after} (a tie \
                 expected in the {ARM} arm: {want_tie})"
            ),
        );
    }
    c.finish();
}

// -----------------------------------------------------------------------------
// On replicas: the own-id bootstrap set, in each arm
// -----------------------------------------------------------------------------

/// A receiver `a` (seed 6) built with the static list {a, W, C}, governed by a
/// plane holding the approvals; W (seed 3, approved) and C (seed 5, never
/// approved) write one unsigned operation each.
#[test]
fn dt12b_c10_unsigned_remote_writers_on_a_governed_log() {
    let mut c = Checks::new(&format!("c10-replicas-{ARM}"));
    let f = fixture();
    let a_id = member_id(6);
    let w_id = member_id(3);
    let c_id = member_id(5);
    let members = [a_id.as_str(), w_id.as_str(), c_id.as_str()];

    let writer = |id: &str, value: i64| -> EventMessage<Tally> {
        let mut node = Node::bootstrap_with_log_id(id.to_owned(), &members, log());
        node.set_authenticator(unsigned_writer());
        let message = node.send(Tally(value)).expect("a tally is always enabled");
        if message.event().signature().is_some() {
            harness_error("c10-replicas", "the writer must not sign");
        }
        wire(&message)
    };
    let from_w = writer(&w_id, 10);
    let from_c = writer(&c_id, 100);

    let plane = plane_with(&f, &[]);
    let mut governed = Node::bootstrap_with_log_id(a_id.clone(), &members, log());
    governed.set_authenticator(receiver_authenticator());
    governed.set_oracle(plane.oracle());
    governed.drain_ready();
    governed.receive(from_w.clone());
    governed.receive(from_c.clone());
    governed.drain_ready();
    let w_delivered = cfg!(not(feature = "crypto"));
    let held = governed.tcsb().inbox_len();
    c.check(
        "C10-RB-1",
        (total(&governed) % 100 == 10) == w_delivered,
        format!(
            "the approved remote writer's unsigned operation at a governed receiver: total {} \
             (delivered expected in the {ARM} arm: {w_delivered})",
            total(&governed)
        ),
    );
    c.check(
        "C10-RB-2",
        total(&governed) < 100,
        format!(
            "the never-approved static member's unsigned operation is not delivered: total {} \
             (inbox {held})",
            total(&governed)
        ),
    );

    let mut ungoverned = Node::bootstrap_with_log_id(a_id.clone(), &members, log());
    ungoverned.set_authenticator(receiver_authenticator());
    ungoverned.receive(from_w);
    ungoverned.receive(from_c);
    c.check(
        "C10-RB-3",
        total(&ungoverned) == 110,
        format!(
            "an ungoverned receiver delivers both, as before the gate: total {}",
            total(&ungoverned)
        ),
    );
    c.finish();
}
