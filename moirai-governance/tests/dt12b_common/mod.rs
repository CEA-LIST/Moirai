//! DT.12b oracle harness: the remainder of the governance gate in the v0.7
//! `Tcsb`, with R1m-f-p, on the Detune JSON CRDT component (vault
//! `spec/items/DT.12b.md`).
//!
//! Oracle code, written by the validator before any implementation. It reuses
//! DT.12a's harness unchanged (`tests/dt12a_common/mod.rs`, included by path):
//! a node is one `PlaneHost` plus one node-wide `SharedInterner`, every hosted
//! log is a `Replica<Rec, Tcsb<Reg>>` bootstrapped with the node's own id
//! alone, every frame between nodes crosses a serde round trip, and the
//! reference value is computed from the issued ledger with no stabilization.
//! What this file adds: DT.12b's own check prefix, the governance operations
//! the DT.41 and DT.42 scenarios need (each premise checked on a reference
//! plane), and the readings those scenarios take (the gate's verdict as a
//! receiver computes it, the fence record, the ties one call recorded).
//!
//! A setup step that fails is a harness error (`DT.12b HARNESS ERROR`, or
//! `DT.12a HARNESS ERROR` from the included harness), never a counted check.

#![allow(dead_code)]

#[path = "../dt12a_common/mod.rs"]
mod base;
pub use base::*;

use std::fmt::Display;

use moirai_governance::{
    FenceEntry, GovOp, GovPlane, ModelSigner, SharedPlane, SignedGovOp,
    policy::{Credential, Role},
    verdict::Verdict,
};
use moirai_protocol::{
    broadcast::message::EventMessage,
    event::Event,
    governance::{
        admission::AdmissionRequest,
        hash::Hash,
        signature::{Authorship, EventAuthenticator},
    },
    replica::IsReplica,
};

// -----------------------------------------------------------------------------
// Harness errors and checks, with DT.12b's prefix
// -----------------------------------------------------------------------------

/// Stop the test: the scenario did not set up what it says it sets up. Never a
/// counted check.
pub fn harness_error(context: &str, detail: impl Display) -> ! {
    panic!("DT.12b HARNESS ERROR {context}: {detail}")
}

/// The checks of one case. Every check prints one line
/// `DT.12b CHECK <case> <id> PASS|FAIL <detail>`; `finish` prints the case
/// verdict and fails the test if any check failed.
pub struct Checks {
    case: String,
    failed: Vec<String>,
    passed: usize,
}

impl Checks {
    pub fn new(case: &str) -> Self {
        println!("DT.12b CASE {case}: begin");
        Self {
            case: case.to_owned(),
            failed: Vec::new(),
            passed: 0,
        }
    }

    pub fn check(&mut self, id: &str, ok: bool, detail: impl Display) -> bool {
        if ok {
            self.passed += 1;
            println!("DT.12b CHECK {} {id} PASS {detail}", self.case);
        } else {
            self.failed.push(id.to_owned());
            println!("DT.12b CHECK {} {id} FAIL {detail}", self.case);
        }
        ok
    }

    /// A line for the record that is not a pass or fail criterion.
    pub fn report(&self, id: &str, detail: impl Display) {
        println!("DT.12b REPORT {} {id} {detail}", self.case);
    }

    pub fn failed(&self) -> &[String] {
        &self.failed
    }

    pub fn verdict(&self) -> bool {
        if self.failed.is_empty() {
            println!("DT.12b CASE {}: PASS ({} checks)", self.case, self.passed);
            true
        } else {
            println!(
                "DT.12b CASE {}: FAIL ({} of {} checks failed: {})",
                self.case,
                self.failed.len(),
                self.failed.len() + self.passed,
                self.failed.join(" ")
            );
            false
        }
    }

    pub fn finish(self) {
        if !self.verdict() {
            panic!(
                "DT.12b case {} failed: {}",
                self.case,
                self.failed.join(" ")
            );
        }
    }
}

/// Print every case's verdict, then fail the test if any case failed.
pub fn finish_all(cases: Vec<Checks>) {
    let failed: Vec<String> = cases
        .iter()
        .filter(|c| !c.verdict())
        .map(|c| c.case.clone())
        .collect();
    if !failed.is_empty() {
        panic!("DT.12b cases failed: {}", failed.join(" "));
    }
}

// -----------------------------------------------------------------------------
// Values: each issued value names one operation (the ledger rests on it)
// -----------------------------------------------------------------------------

/// jo's write before its approval (held at every member until its approval).
pub const JO_EARLY: i64 = 1001;
/// jo's write as an approved writer that a withdrawal races (F-forged iii,
/// F-signed).
pub const JO_W: i64 = 1005;
/// jo's write after it applied a withdrawal without authority (F-mixed).
pub const JO_M: i64 = 1007;
/// dt-xavier's writes: never invited, never approved.
pub const X_BASE: i64 = 9000;

// -----------------------------------------------------------------------------
// Governance fixtures beyond DT.12a's
// -----------------------------------------------------------------------------

/// A third party with no governance plane at all: always-admit, signing as
/// itself (`dt-relay`), never named by any governance operation.
pub const RELAY: &str = "dt-relay";

fn invite_member(phrase: &str) -> GovOp {
    GovOp::Invite {
        invitee: principal(phrase),
        role: Role::Member,
        credential: Credential::Human,
    }
}

fn revoke(phrase: &str) -> GovOp {
    GovOp::Revoke {
        principal: principal(phrase),
    }
}

/// DT.12a's governance operations plus the withdrawals and the invitation the
/// DT.41 and DT.42 scenarios name, every one minted once, each premise checked
/// on a reference plane before any test uses it.
pub struct Gov12b {
    /// DT.12a's fixture: the roster (Approve of each member by `dt-admin`),
    /// its heads, `Invite(jo)`, `Approve(jo)`, dt-bob's Member-signed
    /// `Revoke(jo)` after the invitation, `Invite(carol)`.
    pub g: Gov,
    /// `Revoke(jo)` by `dt-admin` after the invitation: effective, jo never
    /// approved.
    pub revoke_jo_admin: SignedGovOp,
    /// `Revoke(jo)` signed by jo itself after its invitation: without
    /// authority (jo is no administrator).
    pub revoke_jo_by_jo: SignedGovOp,
    /// `Succeed { successor: xavier, retiring: jo }` signed by dt-bob, a
    /// Member, after the invitation: withdrawal-shaped, without authority.
    pub succeed_jo_by_bob: SignedGovOp,
    /// `Revoke(jo)` by `dt-admin` after `Approve(jo)`: effective.
    pub revoke_jo_after_approve: SignedGovOp,
    /// `Revoke(jo)` signed by dt-bob after `Approve(jo)`: without authority.
    pub revoke_jo_by_bob_after_approve: SignedGovOp,
    /// `Invite(jo)` signed by dt-xavier, who is no member, after the roster:
    /// an invitation without authority.
    pub invite_jo_by_xavier: SignedGovOp,
}

fn reference_plane(g: &Gov, ops: &[&SignedGovOp]) -> SharedPlane {
    let plane = SharedPlane::from_genesis(g.cert.clone());
    for op in g.roster.iter().chain(ops.iter().copied()) {
        plane.apply(op.clone()).unwrap_or_else(|e| {
            harness_error("fixture", format!("a fixture operation must apply: {e:?}"))
        });
    }
    plane
}

fn invited(plane: &SharedPlane, phrase: &str) -> bool {
    plane
        .read()
        .view()
        .invitations()
        .contains_key(&principal(phrase))
}

fn withdrawn(plane: &SharedPlane, phrase: &str) -> bool {
    plane.read().view().withdrawn().contains(&principal(phrase))
}

fn role(plane: &SharedPlane, phrase: &str) -> Option<Role> {
    plane.read().view().role_of(&principal(phrase))
}

pub fn gov12b(members: &[&str]) -> Gov12b {
    let g = gov(members);
    let admin = key(ADMIN);
    let after_invite = vec![*g.invite_jo.hash()];
    let after_approve = vec![*g.approve_jo.hash()];
    let revoke_jo_admin = SignedGovOp::sign(revoke(JO), after_invite.clone(), &admin);
    let revoke_jo_by_jo = SignedGovOp::sign(revoke(JO), after_invite.clone(), &key(JO));
    let succeed_jo_by_bob = SignedGovOp::sign(
        GovOp::Succeed {
            successor: principal(XAVIER),
            credential: Credential::Human,
            retiring: principal(JO),
        },
        after_invite,
        &key(BOB),
    );
    let revoke_jo_after_approve = SignedGovOp::sign(revoke(JO), after_approve.clone(), &admin);
    let revoke_jo_by_bob_after_approve = SignedGovOp::sign(revoke(JO), after_approve, &key(BOB));
    let invite_jo_by_xavier =
        SignedGovOp::sign(invite_member(JO), g.roster_heads.clone(), &key(XAVIER));

    // Premises, each on a fresh reference plane.
    {
        let p = reference_plane(&g, &[&g.invite_jo]);
        if !invited(&p, JO) || role(&p, JO).is_some() || withdrawn(&p, JO) {
            harness_error("fixture", "after Invite(jo) jo must be a pending invitee");
        }
    }
    {
        let p = reference_plane(&g, &[&g.invite_jo, &revoke_jo_admin]);
        // The invitation stays visible in the view; a pending invitee is one
        // the fold has not withdrawn (`GovView::withdrawn`).
        if !withdrawn(&p, JO) || role(&p, JO).is_some() {
            harness_error(
                "fixture",
                "the admin's Revoke(jo) after the invitation must be an effective withdrawal",
            );
        }
    }
    for (name, op) in [
        ("dt-bob's Member-signed Revoke(jo)", &g.revoke_jo_by_bob),
        ("jo's self-signed Revoke(jo)", &revoke_jo_by_jo),
        (
            "dt-bob's Member-signed Succeed retiring jo",
            &succeed_jo_by_bob,
        ),
    ] {
        let p = reference_plane(&g, &[&g.invite_jo, op]);
        if !invited(&p, JO) || withdrawn(&p, JO) {
            harness_error(
                "fixture",
                format!("{name} must be in the DAG and without effect on jo's invitation"),
            );
        }
    }
    {
        let p = reference_plane(&g, &[&g.invite_jo, &g.approve_jo]);
        if role(&p, JO) != Some(Role::Member) {
            harness_error("fixture", "after Approve(jo) jo must be a Member");
        }
        let p = reference_plane(&g, &[&g.invite_jo, &g.approve_jo, &revoke_jo_after_approve]);
        if role(&p, JO).is_some() || !withdrawn(&p, JO) {
            harness_error(
                "fixture",
                "the admin's Revoke(jo) after the approval must be effective",
            );
        }
        let p = reference_plane(
            &g,
            &[&g.invite_jo, &g.approve_jo, &revoke_jo_by_bob_after_approve],
        );
        if role(&p, JO) != Some(Role::Member) || withdrawn(&p, JO) {
            harness_error(
                "fixture",
                "dt-bob's Revoke(jo) after the approval must be without effect",
            );
        }
        if revoke_jo_after_approve.hash() == revoke_jo_by_bob_after_approve.hash() {
            harness_error("fixture", "the two withdrawals must be distinct operations");
        }
    }
    {
        let p = reference_plane(&g, &[&invite_jo_by_xavier]);
        if invited(&p, JO) {
            harness_error(
                "fixture",
                "dt-xavier's Invite(jo) must be in the DAG and without effect",
            );
        }
    }
    Gov12b {
        g,
        revoke_jo_admin,
        revoke_jo_by_jo,
        succeed_jo_by_bob,
        revoke_jo_after_approve,
        revoke_jo_by_bob_after_approve,
        invite_jo_by_xavier,
    }
}

// -----------------------------------------------------------------------------
// Readings
// -----------------------------------------------------------------------------

/// The role the node's plane gives a principal at its local heads.
pub fn role_of(node: &Node, phrase: &str) -> Option<Role> {
    node.host.plane().read().view().role_of(&principal(phrase))
}

/// What a receiver establishes about a frame, from its bytes, as an operation
/// of the log `log_id`: the same entry point the governed `Tcsb` uses.
pub fn attest_at(log_id: &LogId, message: &EventMessage<Reg>) -> (Authorship, Option<Hash>) {
    let attestation =
        EventAuthenticator::<Reg>::attest_for(&ModelSigner::verifier(), log_id.as_str(), message.event());
    (attestation.authorship, attestation.digest)
}

/// The name a receiver hosting `log_id` gives a frame.
pub fn name_at(ctx: &str, log_id: &LogId, message: &EventMessage<Reg>) -> Hash {
    attest_at(log_id, message)
        .1
        .unwrap_or_else(|| harness_error(ctx, "a receiver with a verifier names every frame"))
}

/// Ask a node's plane what it makes of one operation, as that node's delivery
/// path would: authorship and name recomputed from the bytes that arrived, as
/// an operation of the log the node hosts under `label`, never taken from the
/// message; no bootstrap exemption (every governed log's bootstrap set is its
/// own id, and the frames asked about are never the node's own).
pub fn ask(node: &Node, label: &str, message: &EventMessage<Reg>) -> Verdict {
    let log_id = node.log_id(label).clone();
    let event = message.event();
    let (authorship, digest) = attest_at(&log_id, message);
    let request = AdmissionRequest::new(event.id(), event.gref(), event.predecessors())
        .with_authorship(authorship)
        .with_lamport(*event.lamport())
        .with_digest(digest)
        .from_bootstrap(false);
    node.host.plane().read().verdict(&request)
}

/// Every line of a node's durable fence record.
pub fn fence_log(node: &Node) -> Vec<FenceEntry> {
    node.host.plane().read().fence_log().to_vec()
}

/// The lines of a node's fence record about one operation.
pub fn fence_lines(node: &Node, subject: &Hash) -> Vec<FenceEntry> {
    fence_log(node)
        .into_iter()
        .filter(|entry| entry.subject() == subject)
        .collect()
}

/// The survival a node's fence record holds for `subject`: the tie it names
/// and the witness's display id.
pub fn survival_of(node: &Node, subject: &Hash) -> Option<(Hash, String)> {
    fence_log(node).into_iter().find_map(|entry| match entry {
        FenceEntry::Survived {
            subject: s,
            tie,
            witness,
            ..
        } if s == *subject => Some((tie, witness)),
        _ => None,
    })
}

/// A node's fence ledger and durable record, read before one call. The stored
/// tie count is net: a call that drains can record a tie and spend it on a
/// survival in the same call (DT.40 revision 7). Evictions, prunes and the
/// record only grow.
#[derive(Clone, Copy, Debug)]
pub struct FenceMark {
    stored: usize,
    evicted: u64,
    pruned: u64,
    lines: usize,
}

fn mark_of(plane: &GovPlane) -> FenceMark {
    FenceMark {
        stored: plane.tie_count(),
        evicted: plane.evicted_ties(),
        pruned: plane.pruned_ties(),
        lines: plane.fence_log().len(),
    }
}

pub fn fence_mark(node: &Node) -> FenceMark {
    mark_of(&node.host.plane().read())
}

/// Whether the call since `before` took a tie from the frame named `frame`
/// into a node's fence ledger (DT.40 revision 7's `tie_taken`): either a
/// survival line the call appended names `frame` as its tie, or the call
/// appended no survival line and the ties it recorded (stored plus evicted
/// plus pruned) rose. The second reading counts every tie the call recorded,
/// so it is used only where `frame` is the one operation the call shows the
/// gate for the first time. Returns the answer and the reading.
pub fn tie_taken(node: &Node, before: FenceMark, frame: &Hash) -> (bool, String) {
    let plane = node.host.plane().read();
    let after = mark_of(&plane);
    let appended = plane.fence_log().get(before.lines..).unwrap_or(&[]);
    let survivals = appended.iter().filter(|entry| entry.is_survival()).count();
    let spent = appended
        .iter()
        .any(|entry| matches!(entry, FenceEntry::Survived { tie, .. } if tie == frame));
    let recorded = |mark: FenceMark| mark.stored as u64 + mark.evicted + mark.pruned;
    let kept = survivals == 0 && recorded(after) > recorded(before);
    let reading = format!(
        "stored {} -> {}, evicted {} -> {}, pruned {} -> {}, record lines {} -> {} \
         ({survivals} survivals, one on this frame's tie: {spent})",
        before.stored,
        after.stored,
        before.evicted,
        after.evicted,
        before.pruned,
        after.pruned,
        before.lines,
        after.lines
    );
    (spent || kept, reading)
}

/// T-cause (note 30 revision 6, DT.12b clause 4): the node's fence record about
/// `subject` exists and every line names `expected`, the effective decision,
/// never a withdrawal without authority and never merely the last one this
/// node applied.
pub fn cause_check(c: &mut Checks, id: &str, node: &Node, subject: &Hash, expected: &Hash) {
    let lines = fence_lines(node, subject);
    let named: Vec<Hash> = lines.iter().map(|entry| *entry.revocation()).collect();
    c.check(
        id,
        !lines.is_empty() && named.iter().all(|h| h == expected),
        format!(
            "the fence record of {} about the operation: {} lines naming {:?}; the effective \
             decision is {:?}",
            node.phrase,
            lines.len(),
            named,
            expected
        ),
    );
}

/// A copy of `message` with its predecessor list replaced, as a peer on the
/// path would produce it: origin, sequence, Lamport stamp, version and gref
/// copied. With `keep_signature` the writer's signature is copied and no
/// longer covers the bytes (refuted); without it the frame claims the origin
/// with nothing behind it (unproven).
pub fn forge(
    message: &EventMessage<Reg>,
    predecessors: Vec<Hash>,
    keep_signature: bool,
) -> EventMessage<Reg> {
    let event = message.event();
    let forged = Event::governed(
        event.id().clone(),
        *event.lamport(),
        *event.op(),
        event.version().clone(),
        event.gref().clone(),
        predecessors,
    )
    .with_signature(if keep_signature {
        event.signature().copied()
    } else {
        None
    });
    EventMessage::new(forged, message.resolver().clone())
}

/// Make jo ready to issue in `label` the way the readiness contract allows: a
/// member's marker, written under a cut that counts jo, delivered at jo by
/// delta sync. A setup step: jo must hold a witness afterwards.
pub fn ready_by_marker(
    member: &mut Node,
    jo: &mut Node,
    label: &str,
    value: i64,
    ledger: &mut Ledger,
    ctx: &str,
) {
    member.must_write(label, value, ledger);
    sync(member, label, jo, label);
    if jo.r(label).issue_refusal().is_some() {
        harness_error(
            ctx,
            format!(
                "{} must be ready to issue in {label} after {}'s marker: refusal {:?}",
                jo.phrase,
                member.phrase,
                jo.r(label).issue_refusal()
            ),
        );
    }
}

// -----------------------------------------------------------------------------
// Clause 1's scenario: an unapproved principal, by every door
// -----------------------------------------------------------------------------

/// The label of the one log the clause 1 scenario hosts.
const C1_LOG: &str = "F1";

/// One exchanged round between two members: each writes once, then each pulls
/// the other's log by delta sync.
pub fn round(alice: &mut Node, bob: &mut Node, k: i64, ledger: &mut Ledger) {
    alice.must_write(C1_LOG, 100 + k, ledger);
    bob.must_write(C1_LOG, 200 + k, ledger);
    sync(alice, C1_LOG, bob, C1_LOG);
    sync(bob, C1_LOG, alice, C1_LOG);
}

/// The values a node delivered in `label` from `phrase`'s origin.
pub fn origin_values(node: &Node, label: &str, phrase: &str) -> Vec<i64> {
    let id = pid(phrase);
    deliveries(node, label)
        .iter()
        .filter(|d| d.origin == id)
        .map(|d| d.value)
        .collect()
}

/// An ungoverned replica of F1: always-admit, signing as `dt-relay`.
pub fn relay_replica() -> R {
    let id = pid(RELAY);
    let mut replica =
        R::bootstrap_with_log_id(id.clone(), &[id.as_str()], f1());
    replica.set_authenticator(Box::new(ModelSigner::new(key(RELAY))), f1().as_str());
    replica
}

/// How dt-xavier, never invited and never approved, reaches dt-alice.
#[derive(Clone, Copy, Debug)]
pub enum Door {
    /// dt-xavier's operations, as event frames from him.
    Event,
    /// dt-xavier's operations, in the batch he answers dt-alice's sync request
    /// with.
    Batch,
    /// dt-xavier's sync request reaches dt-alice first (she interns him
    /// through it), then his operations as events.
    SyncRequest,
    /// dt-xavier's operations served to dt-alice by a third party, an
    /// ungoverned relay that delivered them, in the batch answering her own
    /// sync request.
    Relay,
    /// No operation of dt-xavier's at all: dt-bob heard his sync request, and
    /// dt-bob's next write names him in its resolver (gm4's transitive door).
    Resolver,
}

impl Door {
    pub fn name(self) -> &'static str {
        match self {
            Self::Event => "event",
            Self::Batch => "batch",
            Self::SyncRequest => "sync-request",
            Self::Relay => "relay",
            Self::Resolver => "resolver",
        }
    }
}

/// The clause 1 scenario after the door: the roster dt-alice and dt-bob
/// (pinned), each hosting F1 and writing two exchanged rounds; dt-xavier (the
/// roster applied, nothing pinned: his node has no guard) and an ungoverned
/// relay reading every member write as it is made; then dt-xavier's two
/// writes through the door.
pub struct DoorWorld {
    pub gov: Gov12b,
    pub alice: Node,
    pub bob: Node,
    pub xavier: Node,
    pub relay: R,
    pub ledger: Ledger,
    /// dt-xavier's two values, empty for the resolver door.
    pub xvalues: Vec<i64>,
    /// dt-alice's stable prefix before the door.
    pub before: usize,
}

pub fn door_world(door: Door) -> DoorWorld {
    let d = door.name();
    let ctx = format!("c1-{d}");
    let gov = gov12b(&[ALICE, BOB]);
    let g = &gov.g;
    let mut alice = Node::member(ALICE, g);
    alice.host_log(C1_LOG, &f1(), true);
    let mut bob = Node::member(BOB, g);
    bob.host_log(C1_LOG, &f1(), true);
    let mut xavier = Node::new(XAVIER, g);
    xavier.apply(&g.roster);
    xavier.host_log(C1_LOG, &f1(), true);
    let mut relay = relay_replica();
    let mut ledger = Ledger::new();
    let mut xledger = Ledger::new();

    // The frontier is moving before dt-xavier appears. dt-xavier and the relay
    // receive every member write as it is made (a passive reader teaches
    // dt-alice nothing about either), so that dt-xavier's writes are causally
    // after the members' stable prefix and reach dt-alice's gate rather than
    // her staleness test: a write concurrent with the stable prefix is dropped
    // before the gate, which would make the checks pass for the wrong reason.
    for k in 1..=2 {
        let a = alice.must_write(C1_LOG, 100 + k, &mut ledger);
        let b = bob.must_write(C1_LOG, 200 + k, &mut ledger);
        for message in [&a, &b] {
            deliver(&mut xavier, C1_LOG, message);
            relay.receive(wire(message));
        }
        sync(&mut alice, C1_LOG, &mut bob, C1_LOG);
        sync(&mut bob, C1_LOG, &mut alice, C1_LOG);
    }
    let before = alice.r(C1_LOG).stability().stable_prefix;
    if before == 0 {
        harness_error(&ctx, "the members' frontier must be moving");
    }

    let above = |alice: &Node, message: &EventMessage<Reg>| {
        let version = by_ids(message.event().version());
        alice
            .r(C1_LOG)
            .stability()
            .stable_version
            .iter()
            .all(|(id, seq)| version.get(id).copied().unwrap_or(0) >= *seq)
    };
    let mut write_two = |xavier: &mut Node, alice: &Node| {
        let x1 = xavier.must_write(C1_LOG, X_BASE + 1, &mut xledger);
        let x2 = xavier.must_write(C1_LOG, X_BASE + 2, &mut xledger);
        if !above(alice, &x1) {
            harness_error(
                &ctx,
                "dt-xavier's writes must be above dt-alice's stable version",
            );
        }
        (x1, x2)
    };
    let xvalues = match door {
        Door::Resolver => Vec::new(),
        _ => vec![X_BASE + 1, X_BASE + 2],
    };
    match door {
        Door::Event => {
            let (x1, x2) = write_two(&mut xavier, &alice);
            deliver(&mut alice, C1_LOG, &x1);
            deliver(&mut alice, C1_LOG, &x2);
        }
        Door::Batch => {
            write_two(&mut xavier, &alice);
            sync(&mut xavier, C1_LOG, &mut alice, C1_LOG);
        }
        Door::SyncRequest => {
            // dt-xavier's sync request, which dt-alice answers: she interns him
            // through it.
            sync(&mut alice, C1_LOG, &mut xavier, C1_LOG);
            if !alice.knows(XAVIER) {
                harness_error(&ctx, "dt-alice must intern dt-xavier from his request");
            }
            let (x1, x2) = write_two(&mut xavier, &alice);
            deliver(&mut alice, C1_LOG, &x1);
            deliver(&mut alice, C1_LOG, &x2);
        }
        Door::Relay => {
            let (x1, x2) = write_two(&mut xavier, &alice);
            relay.receive(wire(&x1));
            relay.receive(wire(&x2));
            let at_relay = relay
                .log()
                .delivered
                .iter()
                .filter(|d| d.origin == pid(XAVIER))
                .count();
            if at_relay != 2 {
                harness_error(&ctx, "the ungoverned relay must deliver dt-xavier's writes");
            }
            let since = wire(&alice.r(C1_LOG).since());
            let batch = relay.pull(since);
            if !batch
                .batch()
                .events()
                .iter()
                .any(|e| e.id().origin_id().as_ref() == pid(XAVIER))
            {
                harness_error(&ctx, "the relay's answer must carry dt-xavier's writes");
            }
            alice.r_mut(C1_LOG).receive_batch(wire(&batch));
        }
        Door::Resolver => {
            let since = wire(&xavier.r(C1_LOG).since());
            let _ = bob.r_mut(C1_LOG).pull(since);
            let b = bob.must_write(C1_LOG, 290, &mut ledger);
            if b.resolver().get(&moirai_protocol::replica::ReplicaId::from(pid(XAVIER))).is_none() {
                harness_error(&ctx, "dt-bob's frame must name dt-xavier in its resolver");
            }
            deliver(&mut alice, C1_LOG, &b);
            if !alice.knows(XAVIER) {
                harness_error(
                    &ctx,
                    "dt-alice must intern dt-xavier from dt-bob's resolver",
                );
            }
        }
    }
    DoorWorld {
        gov,
        alice,
        bob,
        xavier,
        relay,
        ledger,
        xvalues,
        before,
    }
}

impl DoorWorld {
    /// Two more exchanged rounds of the members, a governance apply that
    /// drains dt-alice's node (dt-xavier is still nobody), and anti-entropy
    /// between the members.
    pub fn rounds_and_drain(&mut self) {
        round(&mut self.alice, &mut self.bob, 3, &mut self.ledger);
        round(&mut self.alice, &mut self.bob, 4, &mut self.ledger);
        self.alice.apply(&[self.gov.g.invite_carol.clone()]);
        sync(&mut self.bob, C1_LOG, &mut self.alice, C1_LOG);
        sync(&mut self.alice, C1_LOG, &mut self.bob, C1_LOG);
    }
}

/// The ledger values of an operation set, for printing.
pub fn values(list: &[i64]) -> String {
    format!("{list:?}")
}
