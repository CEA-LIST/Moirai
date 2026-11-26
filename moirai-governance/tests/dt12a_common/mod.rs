//! DT.12a oracle harness: the feasibility slice of the governance gate port on
//! the Detune JSON CRDT component (vault `spec/items/DT.12a.md`).
//!
//! Oracle code, written by the validator before any implementation. It drives
//! real replicas in one process, with the crypto plane, at the level the claim
//! is made: a "node" here is one `PlaneHost` (one governance plane) plus one
//! `SharedInterner` (the node-wide member table of the v0.7 model plane), and
//! every log the node hosts is a `Replica<Rec, Tcsb<Reg>>` bootstrapped with
//! the node's own id alone and that shared table, exactly as
//! `GenericNode::host_log` builds one (`moirai-network/src/generic.rs:1186-1199`
//! at `425602e`). Every frame between nodes crosses a serde round trip, so
//! nothing the receiver did not compute itself (authorship, digest) reaches
//! it: those two fields never come off the wire (`event/mod.rs`, DT.11 w3).
//!
//! The operation is a multi-value register write, `Reg`, with the redundancy
//! rule of the JSON CRDT's registers (PO-log registers: a write supersedes what
//! it has seen and keeps what is concurrent). Its value depends on whether a
//! write was folded as stable before a concurrent one arrived, which is the
//! failure R1m-f-p exists to prevent (note 30 section 1.3).
//!
//! The independent reference: every issued operation is written to a ledger
//! with its writer, sequence number and signed version vector, by principal
//! id. The reference value of a set is the set of values of its causally
//! maximal elements under that relation, computed without any stabilization.
//! Issued values are distinct by fixture, and `check_ledger` stops a run in
//! which they are not.
//!
//! The seams the oracle needs from the implementation are registered in the
//! spec (section 4); nothing here names an implementation detail beyond them.
//! A setup step that fails is a harness error (`harness_error`), never a
//! counted check, so it can satisfy no prediction.

#![allow(dead_code)]

use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    fmt::Display,
};

use moirai_governance::{
    GenesisCertificate, GovOp, ModelSigner, PlaneHost, PublicKey, SharedPlane, SignedGovOp,
    key::ReplicaKeypair,
    policy::{Credential, Policy, Role},
};
#[path = "../dt164/side.rs"]
mod side;
pub use side::{Bootstrap, Kept, LogId, Stability, Wire};
use moirai_protocol::{
    broadcast::{
        internalizer::{Interner, SharedInterner, lock_interner},
        message::EventMessage,
        tcsb::Tcsb,
    },
    clock::{causal_frontier::CausalFrontier, version_vector::Version},
    crdt::{
        eval::Eval,
        query::{QueryOperation, Read},
        redundancy::RedundancyRelation,
        replicated_data_type::CausalCompaction,
    },
    event::{Event, tag::Tag, tagged_op::TaggedOp},
    governance::{
        hash::Hash,
        signature::{Authorship, EventSignature},
    },
    replica::{IsReplica, Replica, ReplicaIdx},
    state::{
        effect_context::EffectContext, log::IsLog, po_log::VecLog, unstable_state::IsUnstableCore,
    },
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

// -----------------------------------------------------------------------------
// Harness errors and checks
// -----------------------------------------------------------------------------

/// Stop the test: the scenario did not set up what it says it sets up, so
/// nothing it observes is evidence about the port. Never a counted check.
pub fn harness_error(context: &str, detail: impl Display) -> ! {
    panic!("DT.12a HARNESS ERROR {context}: {detail}")
}

/// The checks of one case. Every check prints one line; `finish` prints the
/// case verdict and fails the test if any check failed.
pub struct Checks {
    case: String,
    failed: Vec<String>,
    passed: usize,
}

impl Checks {
    pub fn new(case: &str) -> Self {
        println!("DT.12a CASE {case}: begin");
        Self {
            case: case.to_owned(),
            failed: Vec::new(),
            passed: 0,
        }
    }

    pub fn check(&mut self, id: &str, ok: bool, detail: impl Display) -> bool {
        if ok {
            self.passed += 1;
            println!("DT.12a CHECK {} {id} PASS {detail}", self.case);
        } else {
            self.failed.push(id.to_owned());
            println!("DT.12a CHECK {} {id} FAIL {detail}", self.case);
        }
        ok
    }

    /// A line for the record that is not a pass or fail criterion.
    pub fn report(&self, id: &str, detail: impl Display) {
        println!("DT.12a REPORT {} {id} {detail}", self.case);
    }

    pub fn failed(&self) -> &[String] {
        &self.failed
    }

    /// Print the case verdict; `true` when every check passed.
    pub fn verdict(&self) -> bool {
        if self.failed.is_empty() {
            println!("DT.12a CASE {}: PASS ({} checks)", self.case, self.passed);
            true
        } else {
            println!(
                "DT.12a CASE {}: FAIL ({} of {} checks failed: {})",
                self.case,
                self.failed.len(),
                self.failed.len() + self.passed,
                self.failed.join(" ")
            );
            false
        }
    }

    pub fn finish(self) {
        if self.failed.is_empty() {
            println!("DT.12a CASE {}: PASS ({} checks)", self.case, self.passed);
        } else {
            println!(
                "DT.12a CASE {}: FAIL ({} of {} checks failed: {})",
                self.case,
                self.failed.len(),
                self.failed.len() + self.passed,
                self.failed.join(" ")
            );
            panic!(
                "DT.12a case {} failed: {}",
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
        panic!("DT.12a cases failed: {}", failed.join(" "));
    }
}

// -----------------------------------------------------------------------------
// The operation and the recording log
// -----------------------------------------------------------------------------

/// One register write with a unique value.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reg(pub i64);

crate::kept_data_type!(Reg);

impl<U> CausalCompaction<U> for Reg
where
    U: IsUnstableCore<Self>,
{
    /// 388715b's `Vec` stable state pruned itself by the same rule (every
    /// stable operation precedes the new one); 5be63b1 asks the data type.
    fn compact_stable(
        stable: &mut Kept<Reg>,
        rdnt: RedundancyRelation<Reg>,
        new_tagged_op: &TaggedOp<Reg>,
    ) {
        stable.0.retain(|o| !rdnt(o, None, false, new_tagged_op));
    }

    /// The multi-value register's rule: a write supersedes what it has seen
    /// and keeps what is concurrent with it.
    fn redundant_by_when_not_redundant(
        _old_op: &Self,
        _old_tag: Option<&Tag>,
        is_conc: bool,
        _new_tagged_op: &TaggedOp<Self>,
    ) -> bool {
        !is_conc
    }
}

impl<U> Eval<Kept<Reg>, U, Read<Vec<i64>>> for Reg
where
    U: IsUnstableCore<Self>,
{
    fn execute_query(
        stable: &Kept<Reg>,
        unstable: &U,
        _q: &Read<Vec<i64>>,
    ) -> <Read<Vec<i64>> as QueryOperation>::Response {
        let mut values: Vec<i64> = stable
            .0
            .iter()
            .map(|r| r.0)
            .chain(unstable.iter().map(|t| t.op().0))
            .collect();
        values.sort_unstable();
        values
    }
}

thread_local! {
    /// How many commands this thread's logs have prepared. `IsLog::prepare`
    /// runs once per accepted local issue, so a refusal that precedes it
    /// leaves the count alone.
    static PREPARED: Cell<usize> = const { Cell::new(0) };
}

/// The number of `prepare` calls on this thread so far.
pub fn prepared() -> usize {
    PREPARED.with(Cell::get)
}

/// What a log saw of one delivered event, read at `IsLog::effect`, which every
/// delivery (remote, drained or local) passes through once.
#[derive(Clone, Debug)]
pub struct Delivery {
    pub value: i64,
    pub origin: String,
    pub seq: usize,
    pub version: BTreeMap<String, usize>,
    pub authorship: Authorship,
    pub signature: Option<EventSignature>,
    pub digest: Option<Hash>,
    pub gref: Vec<Hash>,
    pub predecessors: Vec<Hash>,
}

/// A `VecLog<Reg>` that writes down every delivery, the last stable version it
/// was handed (by principal id), and every delivery below that version (V6).
#[derive(Clone, Debug, Default)]
pub struct Rec {
    pub inner: VecLog<Reg>,
    pub delivered: Vec<Delivery>,
    pub stable: Option<BTreeMap<String, usize>>,
    pub below: Vec<String>,
}

impl Rec {
    /// A log holding a donor's state and none of the donor's recording: what a
    /// joiner installs from a state transfer.
    pub fn from_state(inner: VecLog<Reg>) -> Self {
        Self {
            inner,
            ..Self::default()
        }
    }
}

/// A version vector by principal id, zero entries omitted.
pub fn by_ids(version: &Version) -> BTreeMap<String, usize> {
    version
        .iter()
        .filter(|(_, seq)| *seq > 0)
        .filter_map(|(idx, seq)| {
            version
                .resolver()
                .resolve(idx)
                .map(|id| (id.to_string(), seq))
        })
        .collect()
}

impl IsLog for Rec {
    type Command = Reg;
    type Update = Reg;
    type Rejection = Infallible;

    fn prepare(&self, command: Reg) -> Reg {
        PREPARED.with(|n| n.set(n.get() + 1));
        command
    }

    fn effect(&mut self, event: Event<Reg>, ctx: &mut EffectContext<'_>) {
        let version = by_ids(event.version());
        // V6, at the one point every delivery passes through: no column of the
        // delivered operation's version is below the stable version this log
        // was last handed.
        if let Some(stable) = &self.stable {
            let columns: Vec<String> = stable
                .iter()
                .filter(|(id, seq)| version.get(*id).copied().unwrap_or(0) < **seq)
                .map(|(id, seq)| {
                    format!(
                        "{}:{}<{}",
                        short(id),
                        version.get(id).copied().unwrap_or(0),
                        seq
                    )
                })
                .collect();
            if !columns.is_empty() {
                self.below.push(format!(
                    "{} (version {} against stable {}: {})",
                    event.op().0,
                    show(&version),
                    show(stable),
                    columns.join(" ")
                ));
            }
        }
        self.delivered.push(Delivery {
            value: event.op().0,
            origin: event.id().origin_id().to_string(),
            seq: event.id().seq(),
            version,
            authorship: event.authorship(),
            signature: event.signature().copied(),
            digest: event.digest(),
            gref: event.gref().heads().to_vec(),
            predecessors: event.predecessors().to_vec(),
        });
        self.inner.effect(event, ctx);
    }

    fn stabilize(&mut self, frontier: &CausalFrontier) {
        self.stable = Some(by_ids(&Version::from((frontier, ReplicaIdx(0)))));
        self.inner.stabilize(frontier);
    }

    fn redundant_by_parent(&mut self, version: &Version, conservative: bool) {
        self.inner.redundant_by_parent(version, conservative);
    }

    fn is_default(&self) -> bool {
        self.inner.is_default() && self.delivered.is_empty()
    }
}

pub type R = Replica<Rec, Tcsb<Reg>>;

// -----------------------------------------------------------------------------
// The cast: phrase keys (note 28 section 4.1 allows them in process tests)
// -----------------------------------------------------------------------------

pub const ADMIN: &str = "dt-admin";
pub const ALICE: &str = "dt-alice";
pub const BOB: &str = "dt-bob";
pub const CAROL: &str = "dt-carol";
pub const JO: &str = "dt-jo";
pub const XAVIER: &str = "dt-xavier";

pub const CAST: [&str; 6] = [ADMIN, ALICE, BOB, CAROL, JO, XAVIER];

pub fn key(phrase: &str) -> ReplicaKeypair {
    ReplicaKeypair::from_phrase(phrase)
}

pub fn principal(phrase: &str) -> PublicKey {
    key(phrase).public()
}

/// The principal's display id: its replica id under a plane.
pub fn pid(phrase: &str) -> String {
    principal(phrase).display_id()
}

/// The cast name of a principal id, for printing.
pub fn short(id: &str) -> String {
    CAST.iter()
        .find(|p| pid(p) == id)
        .map(|p| p.trim_start_matches("dt-").to_owned())
        .unwrap_or_else(|| format!("{}…", &id[..id.len().min(8)]))
}

pub fn show(version: &BTreeMap<String, usize>) -> String {
    let parts: Vec<String> = version
        .iter()
        .map(|(id, seq)| format!("{}:{seq}", short(id)))
        .collect();
    format!("{{{}}}", parts.join(" "))
}

/// Log ids: F1 is the slice's model A, F2 the model B hosted beside it.
pub fn f1() -> LogId {
    LogId::from_bytes_named([0xF1; 16], "f1")
}

pub fn f2() -> LogId {
    LogId::from_bytes_named([0xF2; 16], "f2")
}

// -----------------------------------------------------------------------------
// Governance fixtures
// -----------------------------------------------------------------------------

fn approve_op(phrase: &str) -> GovOp {
    GovOp::Approve {
        principal: principal(phrase),
        role: Role::Member,
        credential: Credential::Human,
    }
}

fn invite_op(phrase: &str) -> GovOp {
    GovOp::Invite {
        invitee: principal(phrase),
        role: Role::Member,
        credential: Credential::Human,
    }
}

/// Every governance operation the slice uses, minted once by the operator key
/// `dt-admin`, which no replica holds (note 28 section 4.1).
pub struct Gov {
    pub cert: GenesisCertificate,
    /// `Approve(m)` for each roster member, by the admin, in a chain.
    pub roster: Vec<SignedGovOp>,
    /// The heads after the roster: what each node pins.
    pub roster_heads: Vec<Hash>,
    /// `Invite(jo)` as a Member, by the admin, after the roster.
    pub invite_jo: SignedGovOp,
    /// `Approve(jo)`, by the admin, after the invitation.
    pub approve_jo: SignedGovOp,
    /// `Revoke(jo)` signed by dt-bob, a Member, after the invitation: in the
    /// DAG, without authority.
    pub revoke_jo_by_bob: SignedGovOp,
    /// `Invite(carol)`, by the admin, after the roster: a governance operation
    /// that concerns none of the principals a case observes, used to make a
    /// node drain.
    pub invite_carol: SignedGovOp,
}

pub fn gov(members: &[&str]) -> Gov {
    let admin = key(ADMIN);
    let cert = GenesisCertificate::create(&admin, "detune-f1", Policy::default());
    let reference = SharedPlane::from_genesis(cert.clone());
    let mut roster = Vec::new();
    for member in members {
        let op = SignedGovOp::sign(
            approve_op(member),
            reference.gref().heads().to_vec(),
            &admin,
        );
        reference
            .apply(op.clone())
            .unwrap_or_else(|e| harness_error("fixture", format!("a roster approval: {e:?}")));
        roster.push(op);
    }
    let roster_heads = reference.gref().heads().to_vec();
    let invite_jo = SignedGovOp::sign(invite_op(JO), roster_heads.clone(), &admin);
    let invite_carol = SignedGovOp::sign(invite_op(CAROL), roster_heads.clone(), &admin);
    reference
        .apply(invite_jo.clone())
        .unwrap_or_else(|e| harness_error("fixture", format!("the invitation: {e:?}")));
    let after_invite = reference.gref().heads().to_vec();
    let approve_jo = SignedGovOp::sign(approve_op(JO), after_invite.clone(), &admin);
    let revoke_jo_by_bob = SignedGovOp::sign(
        GovOp::Revoke {
            principal: principal(JO),
        },
        after_invite,
        &key(BOB),
    );
    // The Member-signed revocation is without authority at its own causal
    // position: dt-bob is not an administrator there.
    {
        let plane = reference.read();
        let view = plane.view();
        if view.role_of(&principal(BOB)) == Some(Role::Admin) {
            harness_error("fixture", "dt-bob must not be an administrator");
        }
        if !view.invitations().contains_key(&principal(JO)) {
            harness_error("fixture", "jo's invitation must stand after Invite(jo)");
        }
    }
    Gov {
        cert,
        roster,
        roster_heads,
        invite_jo,
        approve_jo,
        revoke_jo_by_bob,
        invite_carol,
    }
}

// -----------------------------------------------------------------------------
// Nodes
// -----------------------------------------------------------------------------

/// One node: a governance plane, the node-wide member table, and the logs it
/// hosts, each a session of the plane.
pub struct Node {
    pub phrase: &'static str,
    pub id: String,
    pub host: PlaneHost<R>,
    pub interner: SharedInterner,
    pub logs: BTreeMap<&'static str, usize>,
    /// S9: model-store's replica holds no log id; the node keeps each hosted log's.
    pub log_ids: BTreeMap<&'static str, LogId>,
}

impl Node {
    pub fn new(phrase: &'static str, gov: &Gov) -> Self {
        Self {
            phrase,
            id: pid(phrase),
            host: PlaneHost::open(gov.cert.clone()),
            interner: Interner::new().into_shared(),
            logs: BTreeMap::new(),
            log_ids: BTreeMap::new(),
        }
    }

    /// A member node as the slice runs them: the roster applied and pinned
    /// before any log is hosted (note 30 C3; the node loads its roster first).
    pub fn member(phrase: &'static str, gov: &Gov) -> Self {
        let mut node = Self::new(phrase, gov);
        node.apply(&gov.roster);
        node.pin(&gov.roster_heads);
        node
    }

    pub fn apply(&mut self, ops: &[SignedGovOp]) {
        for op in ops {
            self.host.apply(op.clone()).unwrap_or_else(|e| {
                harness_error(
                    "setup",
                    format!("{}: a governance operation must apply: {e:?}", self.phrase),
                )
            });
        }
    }

    pub fn holds_gov(&self, op: &SignedGovOp) -> bool {
        self.host.plane().read().get(op.hash()).is_some()
    }

    pub fn pin(&mut self, heads: &[Hash]) {
        self.host
            .plane()
            .write()
            .pin_roster(heads)
            .unwrap_or_else(|e| harness_error("setup", format!("the roster must pin: {e:?}")));
    }

    /// Host one more governed log: bootstrapped with this node's id alone and
    /// the node's member table, as `GenericNode::host_log` does, with a
    /// signing identity when `signed`, and the plane's oracle.
    pub fn host_log(&mut self, label: &'static str, log_id: &LogId, signed: bool) {
        let id = self.id.clone();
        let interner = self.interner.clone();
        let phrase = self.phrase;
        self.log_ids.insert(label, log_id.clone());
        let log_id = log_id.clone();
        let index = self.host.subscribe(move |oracle| {
            let mut replica = R::bootstrap_with_log_id_and_interner(
                id.clone(),
                &[id.as_str()],
                log_id.clone(),
                interner,
            );
            if signed {
                replica.set_authenticator(Box::new(ModelSigner::new(key(phrase))), log_id.as_str());
            }
            replica.set_oracle(oracle);
            replica
        });
        if self.logs.insert(label, index).is_some() {
            harness_error("setup", format!("{} hosts {label} twice", self.phrase));
        }
    }

    pub fn log_id(&self, label: &str) -> &LogId {
        self.log_ids.get(label).unwrap_or_else(|| {
            harness_error("setup", format!("{} does not host {label}", self.phrase))
        })
    }

    pub fn r(&self, label: &str) -> &R {
        let index = self.logs.get(label).copied().unwrap_or_else(|| {
            harness_error("setup", format!("{} does not host {label}", self.phrase))
        });
        &self.host[index]
    }

    pub fn r_mut(&mut self, label: &str) -> &mut R {
        let index = self.logs.get(label).copied().unwrap_or_else(|| {
            harness_error("setup", format!("{} does not host {label}", self.phrase))
        });
        &mut self.host[index]
    }

    /// Issue a write under this node's current governance cut and the log's
    /// causal frontier, which is what a governed node's write route passes
    /// (`GenericNode::apply_op@eab1c73`). `Err` carries the refusal.
    pub fn write(&mut self, label: &str, value: i64) -> Result<EventMessage<Reg>, String> {
        let gref = self.host.plane().gref();
        let predecessors = self.r(label).causal_frontier();
        self.r_mut(label)
            .send_in_context(Reg(value), gref, predecessors)
            .map_err(|e| format!("{e:?}"))
    }

    /// A write that the scenario requires to be issued.
    pub fn must_write(
        &mut self,
        label: &str,
        value: i64,
        ledger: &mut Ledger,
    ) -> EventMessage<Reg> {
        match self.write(label, value) {
            Ok(message) => {
                ledger.push(record(&message));
                message
            }
            Err(e) => harness_error(
                "setup",
                format!("{} must issue {value} on {label}: {e}", self.phrase),
            ),
        }
    }

    /// Where this node's member table puts a principal.
    pub fn index_of(&self, phrase: &str) -> Option<usize> {
        lock_interner(&self.interner).get(&moirai_protocol::replica::ReplicaId::from(pid(phrase))).map(|i| i.0)
    }

    pub fn knows(&self, phrase: &str) -> bool {
        self.index_of(phrase).is_some()
    }
}

// -----------------------------------------------------------------------------
// The wire and anti-entropy
// -----------------------------------------------------------------------------

/// A serde round trip, as every frame between two nodes takes.
pub fn wire<T: Wire>(value: &T) -> T {
    value.wire()
}

/// One event frame from another node.
pub fn deliver(to: &mut Node, label: &str, message: &EventMessage<Reg>) {
    let frame = wire(message);
    to.r_mut(label).receive(frame);
}

/// Anti-entropy: `to` asks with its `since`, `from` answers with a pull, as the
/// node's sync request does.
pub fn sync(from: &mut Node, from_label: &str, to: &mut Node, to_label: &str) {
    let since = wire(&to.r(to_label).since());
    let batch = from.r_mut(from_label).pull(since);
    let frame = wire(&batch);
    to.r_mut(to_label).receive_batch(frame);
}

// -----------------------------------------------------------------------------
// Reading the logs
// -----------------------------------------------------------------------------

pub fn deliveries<'a>(node: &'a Node, label: &str) -> &'a [Delivery] {
    &node.r(label).log().delivered
}

pub fn delivered_values(node: &Node, label: &str) -> Vec<i64> {
    deliveries(node, label).iter().map(|d| d.value).collect()
}

pub fn times_delivered(node: &Node, label: &str, value: i64) -> usize {
    deliveries(node, label)
        .iter()
        .filter(|d| d.value == value)
        .count()
}

pub fn delivery_of<'a>(node: &'a Node, label: &str, value: i64) -> Option<&'a Delivery> {
    deliveries(node, label).iter().find(|d| d.value == value)
}

pub fn has_delivered(node: &Node, label: &str, value: i64) -> bool {
    times_delivered(node, label, value) > 0
}

/// The register's value as the log evaluates it, sorted.
pub fn value(node: &Node, label: &str) -> Vec<i64> {
    node.r(label).log().inner.eval(&Read::<Vec<i64>>::new())
}

pub fn below<'a>(node: &'a Node, label: &str) -> &'a [String] {
    &node.r(label).log().below
}

/// A principal's row in one log's stability denominator, read from the log's
/// own member table and matrix clock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Row {
    /// The member table does not hold the principal's id.
    Absent,
    /// The id is interned and this log's matrix clock has no row for it.
    NoRow,
    /// A row, outside the denominator.
    Masked,
    /// A row, in the denominator.
    Counted,
}

pub fn row(node: &Node, label: &str, phrase: &str) -> Row {
    let tcsb = node.r(label).tcsb();
    let Some(idx) = tcsb.interner().get(&moirai_protocol::replica::ReplicaId::from(pid(phrase))) else {
        return Row::Absent;
    };
    let clock = tcsb.matrix_clock();
    if clock.version_by_idx(idx).is_none() {
        Row::NoRow
    } else if clock.is_admitted(idx) {
        Row::Counted
    } else {
        Row::Masked
    }
}

/// A principal's matrix-clock row in one log, by principal id: what this log
/// believes that principal has delivered.
pub fn row_of(node: &Node, label: &str, phrase: &str) -> BTreeMap<String, usize> {
    let tcsb = node.r(label).tcsb();
    let Some(idx) = tcsb.interner().get(&moirai_protocol::replica::ReplicaId::from(pid(phrase))) else {
        return BTreeMap::new();
    };
    tcsb.matrix_clock()
        .version_by_idx(idx)
        .map(by_ids)
        .unwrap_or_default()
}

// -----------------------------------------------------------------------------
// The ledger and the reference value
// -----------------------------------------------------------------------------

/// One issued operation, as its writer signed it.
#[derive(Clone, Debug)]
pub struct Issued {
    pub value: i64,
    pub origin: String,
    pub seq: usize,
    pub vv: BTreeMap<String, usize>,
}

pub type Ledger = Vec<Issued>;

pub fn record(message: &EventMessage<Reg>) -> Issued {
    let event = message.event();
    Issued {
        value: event.op().0,
        origin: event.id().origin_id().to_string(),
        seq: event.id().seq(),
        vv: by_ids(event.version()),
    }
}

/// Issued values identify distinct operations; the reference rests on it.
pub fn check_ledger(context: &str, ledger: &[Issued]) {
    let mut seen = BTreeSet::new();
    for op in ledger {
        if !seen.insert(op.value) {
            harness_error(context, format!("the value {} was issued twice", op.value));
        }
    }
}

/// `a` happens before `b` in the signed causal relation.
pub fn before(a: &Issued, b: &Issued) -> bool {
    a.value != b.value && b.vv.get(&a.origin).copied().unwrap_or(0) >= a.seq
}

/// The multi-value register's value of a set of operations, from the causal
/// relation alone: the values of its causally maximal elements, sorted.
pub fn reference(set: &[Issued]) -> Vec<i64> {
    let mut values: Vec<i64> = set
        .iter()
        .filter(|a| !set.iter().any(|b| before(a, b)))
        .map(|a| a.value)
        .collect();
    values.sort_unstable();
    values
}

pub fn sorted(list: &[i64]) -> Vec<i64> {
    let mut list = list.to_vec();
    list.sort_unstable();
    list
}

pub fn values_of(ledger: &[Issued]) -> Vec<i64> {
    sorted(&ledger.iter().map(|op| op.value).collect::<Vec<_>>())
}
