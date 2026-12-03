//! moirai-netstack's replica port over moirai-interp's `ModelLog` (NW.31
//! design, step S9). Bodies are moirai-network's messages (payload, resolver,
//! log id), so a node on the library sends the frames model_node's node sends.
//! Under governance (plan D3, S4) each event travels with its cut and every
//! remote one passes the fold's gate before `receive`.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::iter::{once, successors};
use std::ops::{Bound, Deref, DerefMut};
use std::rc::Rc;

use moirai_audit::history::{Admission, Entry, Issue};
use moirai_governance::key::unhex;
use moirai_governance::model::{TransferStatement, digest_of, model_preimage_for};
use moirai_governance::seam::admission::AdmissionRequest;
use moirai_governance::seam::gref::Gref;
use moirai_governance::seam::hash::Hash;
use moirai_governance::seam::signature::{
    Attestation, Authorship, Envelope, EventAuthenticator, EventSignature,
};
use moirai_governance::{
    ModelSigner, Namer, Principal, PublicKey, Role, SharedPlane, Signature, Verdict,
};
use moirai_interp::{ModelLog, ModelOp};
use moirai_netstack::{
    LogId, LogPayload, Opaque, Progress, ReplicaFactory, ReplicaPort, decode_json,
};
use moirai_netstack_governed::{Gated, OpRow, Row, Saving, SharedJournal, SharedRecorder};
use moirai_protocol::broadcast::{
    batch::Batch,
    internalizer::{Interner, Resolver, SharedInterner, lock_interner},
    message::{BatchMessage, EventMessage, SinceMessage},
    since::Since,
    tcsb::{IsTcsb, StabilitySnapshot, StateSnapshot, Tcsb},
};
use moirai_protocol::clock::matrix_clock::MatrixClock;
use moirai_protocol::clock::version_vector::{Seq, Version};
use moirai_protocol::event::{Event, id::EventId};
use moirai_protocol::replica::{
    IsReplica, Replica, ReplicaId, ReplicaIdx, with_network_id_validation,
};
use moirai_semantics::metamodel_digest;
use moirai_state_json::QueryableLog;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

/// The replica behind one hosted model log.
pub type Model = Replica<ModelLog, Tcsb<ModelOp>>;

/// model_node's ceiling on one state transfer's log (moirai-network's
/// generic.rs, private there).
const MAX_STATE_TRANSFER_LOG_BYTES: usize = 128 * 1024 * 1024;

/// moirai-network's `Message`, field for field, with the log id as text: the
/// port-level contract names logs that are not wire log ids.
#[derive(Serialize, Deserialize)]
struct Message {
    payload: Payload,
    resolver: Resolver,
    log_id: String,
}

#[derive(Serialize, Deserialize)]
enum Payload {
    Event(Event<ModelOp>),
    Batch(Batch<ModelOp>),
    Since(Since),
    /// Governance on: an event and the cut it was written under.
    Governed(Event<ModelOp>, Cut),
    /// Governance on: a batch, with each event's cut in order.
    GovernedBatch(Batch<ModelOp>, Vec<Cut>),
}

/// The snapshot key under which a state transfer carries, governance on, the
/// cuts of the events the joiner takes as delivered, so it serves them cut.
const CUTS: &str = "cuts";

/// One carried cut: origin, sequence, cut and name.
type CarriedCut = (ReplicaId, Seq, Cut, Option<Hash>);

/// Cuts and names by origin and sequence.
type Cuts = HashMap<(String, Seq), (Cut, Option<Hash>)>;

/// The snapshot key under which a signed state transfer carries the donor's
/// statement and its signature, each in lowercase hex.
const TRANSFER: &str = "transfer";

/// Why a state transfer was refused: the failing check's token, and the text.
type Refusal = (&'static str, String);

fn refusal(from: &str, check: &'static str, why: impl std::fmt::Display) -> Refusal {
    (check, format!("a snapshot from {from} refused: {why}"))
}

/// The parts of a snapshot the cut check reads, which `StateSnapshot` keeps private.
#[derive(Deserialize)]
struct Carried {
    delivered: Version,
    outbox: Vec<Event<ModelOp>>,
}

/// The highest sequence of every origin in `version`.
fn by_origin(version: &Version) -> HashMap<String, Seq> {
    version
        .iter()
        .filter_map(|(idx, seq)| Some((version.resolver().resolve(idx)?.0.clone(), seq)))
        .collect()
}

/// `delivered` as a statement's frontier, or `None` when an origin is no key's id.
fn key_frontier(delivered: &HashMap<String, Seq>) -> Option<Vec<([u8; 32], u64)>> {
    let mut frontier = delivered
        .iter()
        .filter(|(_, seq)| **seq > 0)
        .map(|(id, seq)| Some((unhex(id)?, *seq as u64)))
        .collect::<Option<Vec<_>>>()?;
    frontier.sort_unstable();
    Some(frontier)
}

/// The highest sequence of `id` in `version`.
fn seq_of(version: &Version, id: &ReplicaId) -> Seq {
    let idx = version.resolver().get(id);
    idx.map_or(0, |idx| version.seq_by_idx(idx))
}

/// The digest of the descriptor `log` was opened with.
fn rules_digest(log: &ModelLog) -> Option<String> {
    let descriptor = serde_json::from_str(log.opened_descriptor()?).ok()?;
    Some(metamodel_digest(&descriptor))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The statement and signature of a snapshot's [`TRANSFER`] value.
fn read_statement(transfer: &Value) -> Option<(TransferStatement, [u8; 64])> {
    let text = transfer["statement"].as_str()?;
    let bytes: Vec<u8> = (0..text.len())
        .step_by(2)
        .map(|at| unhex::<1>(text.get(at..at + 2)?).map(|[byte]| byte))
        .collect::<Option<_>>()?;
    let signature = unhex(transfer["signature"].as_str()?)?;
    Some((TransferStatement::from_bytes(&bytes)?, signature))
}

/// The governance heads an event was written under, the model events it
/// names as predecessors (the fence's ties), and its writer's signature over
/// both and the event (signed mode; absent on the wire when unsigned).
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(from = "WireCut")]
struct Cut {
    gref: Gref,
    predecessors: Vec<Hash>,
    #[serde(skip_serializing_if = "Option::is_none")]
    signature: Option<EventSignature>,
    /// Why a received signature did not decode: that event alone is refused.
    #[serde(skip)]
    malformed: Option<String>,
}

/// A cut as received: its signature decoded on its own, so one that does not
/// decode refuses its event at the gate and never the whole frame.
#[derive(Deserialize)]
struct WireCut {
    gref: Gref,
    predecessors: Vec<Hash>,
    #[serde(default)]
    signature: Option<Value>,
}

impl From<WireCut> for Cut {
    fn from(wire: WireCut) -> Self {
        let (signature, malformed) = match wire.signature.map(serde_json::from_value) {
            None => (None, None),
            Some(Ok(signature)) => (signature, None),
            Some(Err(e)) => (None, Some(e.to_string())),
        };
        Self {
            gref: wire.gref,
            predecessors: wire.predecessors,
            signature,
            malformed,
        }
    }
}

/// `event` under `cut`, as the authenticator names, signs and verifies it.
fn envelope(event: &Event<ModelOp>, cut: &Cut) -> Envelope<ModelOp> {
    Envelope::new(
        event.id().clone(),
        *event.lamport(),
        event.op().clone(),
        event.version().clone(),
        cut.gref.clone(),
        cut.predecessors.clone(),
    )
    .with_signature(cut.signature)
}

/// The record of a saved operation, made from its row alone; its signature is not verified here.
pub fn history_entry(row: &OpRow) -> Result<Entry, String> {
    let no = |what: &str| format!("{}'s saved op {} has no {what}", row.author, row.seq);
    let Message { payload, .. } = decode_json(&row.frame)
        .map_err(|e| format!("{}'s saved op {} does not read: {e}", row.author, row.seq))?;
    let Payload::Governed(event, cut) = payload else {
        return Err(no("cut"));
    };
    let signature = cut.signature.ok_or_else(|| no("signature"))?;
    let heads: Option<Vec<[u8; 32]>> = row.heads.iter().map(|head| unhex(head)).collect();
    Ok(Entry {
        issue: match row.local {
            true => Issue::Local,
            false => Issue::Remote,
        },
        admission: match (row.local, row.survived) {
            (true, _) => Admission::LocalUngated,
            (false, true) => Admission::FenceAdmit,
            (false, false) => Admission::GateAdmit,
        },
        author: unhex(&row.author).ok_or_else(|| no("key as its author"))?,
        signature: *signature.bytes(),
        preimage: model_preimage_for(&row.log, &envelope(&event, &cut))
            .ok_or_else(|| no("bytes that were signed"))?,
        receiver_heads: heads.ok_or_else(|| no("heads that read"))?,
    })
}

/// What the gate saw of one remote event.
fn request<'a>(
    event: &'a Event<ModelOp>,
    cut: &'a Cut,
    name: Option<Hash>,
    authorship: Authorship,
) -> AdmissionRequest<'a> {
    AdmissionRequest::new(event.id(), &cut.gref, &cut.predecessors)
        .with_lamport(*event.lamport())
        .with_digest(name)
        .with_authorship(authorship)
}

/// The fold's verdict on one remote event, a fence recorded; a survival is recorded
/// when the event is delivered.
fn judge(
    plane: &SharedPlane,
    event: &Event<ModelOp>,
    cut: &Cut,
    name: Option<Hash>,
    authorship: Authorship,
) -> Verdict {
    let request = request(event, cut, name, authorship);
    let verdict = plane.read().verdict(&request);
    if matches!(verdict, Verdict::Fenced) {
        plane.write().record_fence(&request, &verdict);
    }
    verdict
}

/// A remote event at the gate, with why when it is held.
struct Held {
    /// The peer it came from, asked for G while it awaits governance.
    from: String,
    event: Event<ModelOp>,
    resolver: Resolver,
    cut: Cut,
    name: Option<Hash>,
    authorship: Authorship,
    fenced: bool,
    cause: String,
    /// Whether `operations` lists it already: once, however often it is judged.
    listed: bool,
}

impl Held {
    /// Whether every event this one follows is `delivered`: the Tcsb's own test,
    /// so that nothing handed to `receive` stays in the inbox.
    fn ready(&self, delivered: &HashMap<String, Seq>) -> bool {
        let origin = self.event.id().origin_id();
        self.event.version().iter().all(|(idx, seq)| {
            self.resolver.resolve(idx).is_some_and(|id| {
                let have = delivered.get(&id.0).copied().unwrap_or(0);
                if id == origin {
                    have + 1 == seq
                } else {
                    have >= seq
                }
            })
        })
    }
}

/// Admitted events by origin and sequence, each waiting for one it follows. No
/// peer gets one from here until it is delivered: it is in no outbox.
type Waiting = BTreeMap<(String, Seq), Held>;

/// One log's replica and, governance on, its waiting events: `receive` cannot
/// be undone, so they stay out of it until they are judged again.
pub struct Hosted {
    replica: Model,
    waiting: Waiting,
}

impl Hosted {
    /// The replica's Tcsb. Only `stability` counts the waiting events as if they
    /// were in its inbox; `inbox` and `inbox_len` read the replica's own.
    pub fn tcsb(&self) -> HostedTcsb<'_> {
        HostedTcsb {
            tcsb: self.replica.tcsb(),
            waiting: self.waiting.len(),
        }
    }
}

impl Deref for Hosted {
    type Target = Model;

    fn deref(&self) -> &Model {
        &self.replica
    }
}

impl DerefMut for Hosted {
    fn deref_mut(&mut self) -> &mut Model {
        &mut self.replica
    }
}

/// What [`Hosted::tcsb`] answers.
pub struct HostedTcsb<'a> {
    tcsb: &'a Tcsb<ModelOp>,
    waiting: usize,
}

impl<'a> HostedTcsb<'a> {
    /// Not through `Deref`, whose borrow would end with this view.
    pub fn matrix_clock(&self) -> &'a MatrixClock {
        self.tcsb.matrix_clock()
    }

    pub fn stability(&self) -> StabilitySnapshot {
        let mut stability = self.tcsb.stability();
        stability.pending += self.waiting;
        stability.retained += self.waiting;
        stability
    }
}

impl Deref for HostedTcsb<'_> {
    type Target = Tcsb<ModelOp>;

    fn deref(&self) -> &Tcsb<ModelOp> {
        self.tcsb
    }
}

/// One model log's admission gate (governance on).
struct Gate {
    plane: SharedPlane,
    journal: SharedJournal,
    /// Names, signs and verifies events: the Namer under lite, the node's
    /// ModelSigner under signed.
    authenticator: Box<dyn EventAuthenticator<ModelOp>>,
    /// Held events by origin and sequence: a suffix per origin, so that nothing
    /// relayed from here has a gap.
    held: BTreeMap<String, BTreeMap<Seq, Held>>,
    /// The cut and name of each event sent or delivered here that is still in
    /// the outbox, and of each origin's latest delivered one.
    cuts: Cuts,
    /// Members whose rows this log leaves out of the stable minimum: the ones
    /// the fold withdrew (a stranger the fold never decided about is counted), from
    /// when every other writer showed their revoke ([`InterpReplica::remask`]).
    masked: BTreeSet<String>,
    refused: u64,
    /// The ops refused here, oldest first, so a copy refused again for the same
    /// reason (a bad signature, not a member, or stale) counts once (an op without a
    /// name counts per copy); pruned at delivery, at most REFUSALS_KEPT.
    refusals: VecDeque<(String, Seq, Hash, &'static str)>,
    /// Ops dropped past [`MAX_HELD_PER_ORIGIN`] and past [`MAX_HELD`], since start.
    dropped: [u64; 2],
    /// The latest drop's cause.
    last_drop: Option<String>,
    /// Origins whose first drop was logged, at most [`MAX_HELD`].
    drop_logged: BTreeSet<String>,
    /// Set in signed mode (`sign_as` was called): only a proven signature is
    /// admissible, and transfers travel under a signed statement.
    signer: Option<ModelSigner>,
    /// The rules digest this log was joined under, when the join named one.
    expected_rules: Option<String>,
    /// State transfers refused since start, and the latest refusal.
    transfers_refused: u64,
    last_refused_transfer: Option<String>,
}

/// How many refusals a gate remembers: past it, the oldest is forgotten.
const REFUSALS_KEPT: usize = 4096;

/// How many ops a gate holds per origin and in all: past either, an op is
/// dropped, not held, and the catch-up fetches it again later.
const MAX_HELD_PER_ORIGIN: usize = 1024;
const MAX_HELD: usize = 16_384;

/// Whether this refusal of `origin`'s op `seq` is its first here, remembering it.
/// `reason` keeps a signature refusal apart from the others: the name ignores
/// the signature, and a genuine copy refused after a forged one is news.
fn first_refusal(
    refusals: &mut VecDeque<(String, Seq, Hash, &'static str)>,
    origin: &str,
    seq: Seq,
    name: Option<Hash>,
    reason: &'static str,
) -> bool {
    let Some(name) = name else { return true };
    if refusals
        .iter()
        .any(|(o, s, n, r)| o == origin && *s == seq && *n == name && *r == reason)
    {
        return false;
    }
    if refusals.len() == REFUSALS_KEPT {
        refusals.pop_front();
    }
    refusals.push_back((origin.to_string(), seq, name, reason));
    true
}

/// Why an op was lost: a place in an author's counts, and its name there.
const STALE: usize = 0;
const SEQ_TAKEN: usize = 1;
const CAUSES: [&str; 2] = ["stale", "seq_taken"];

/// How many authors of lost ops are named, and how many lost ops are remembered: past
/// the first an author is only summed, past the second the oldest is forgotten.
const LOST_AUTHORS: usize = 256;
const LOSSES_KEPT: usize = 4096;

/// What tells one op from another: the digest of its author, number, Lamport time,
/// version and operation.
type Print = [u8; 32];

/// An event, and the member table its indices are read through.
type Tabled<'a> = (&'a Event<ModelOp>, &'a Resolver);

// shortcut: a Cut's documents hold JSON floats, which one more relay hop may move by one
// unit in the last place, so such a repeat reads as another op; when migrations carry
// floats, build serde_json with float_roundtrip.
fn print(author: &ReplicaId, (event, table): Tabled) -> Print {
    let version: BTreeMap<&str, Seq> = event
        .version()
        .iter()
        .filter(|(_, seq)| *seq > 0)
        .filter_map(|(idx, seq)| Some((table.resolve(idx)?.0.as_str(), seq)))
        .collect();
    let parts = (
        author,
        event.id().seq(),
        event.lamport(),
        version,
        event.op(),
    );
    digest_of(to_json(parts).to_string().as_bytes()).0
}

/// The remote ops this replica received and dropped for good, since it was opened.
#[derive(Default)]
struct Losses {
    /// Per named author, how many of each cause.
    authors: BTreeMap<String, [u64; 2]>,
    /// Those of every other author.
    others: u64,
    /// The latest ones, oldest first, so that a copy counts once.
    kept: VecDeque<Print>,
}

impl Losses {
    /// Counts `author`'s op `lost` unless it is remembered; answers whether it is the
    /// first of its cause from a named author.
    fn add(&mut self, author: &str, cause: usize, lost: Print) -> bool {
        if self.kept.contains(&lost) {
            return false;
        }
        if self.kept.len() == LOSSES_KEPT {
            self.kept.pop_front();
        }
        self.kept.push_back(lost);
        if self.authors.len() == LOST_AUTHORS && !self.authors.contains_key(author) {
            self.others += 1;
            return false;
        }
        let count = &mut self.authors.entry(author.to_string()).or_default()[cause];
        *count += 1;
        *count == 1
    }
}

fn to_json(value: impl Serialize) -> Value {
    serde_json::to_value(value).expect("a message of serializable parts serializes")
}

/// A remote body decoded as model_node's transports decode a frame: replica
/// ids under the network grammar (MD.03), on the library's grown-stack decode.
fn decode_remote<T: DeserializeOwned>(body: &Value) -> Result<T, serde_json::Error> {
    let raw = serde_json::to_vec(body)?;
    with_network_id_validation(|| decode_json(&raw))
}

fn awaiting(missing: &[Hash]) -> String {
    let missing: Vec<String> = missing.iter().map(ToString::to_string).collect();
    format!("awaiting governance ops {}", missing.join(","))
}

fn fenced_cause(origin: &str) -> String {
    format!(
        "{origin} was revoked and this op is concurrent with the revoke; fenced until a survivor's op names it"
    )
}

/// Opens model logs: empty ones whose replicas of one id share one member
/// table, as model_node's logs share their node's, or ones starting from an
/// installed state, each with its own table.
pub struct Factory {
    state: Option<ModelLog>,
    tables: BTreeMap<String, SharedInterner>,
    recording: Option<Rc<Recording>>,
}

/// Where a factory's replicas record, and the members they recorded.
struct Recording {
    recorder: SharedRecorder,
    members: RefCell<BTreeSet<String>>,
}

impl Factory {
    /// Hands every op a replica delivers, and every member of its table, to `recorder`;
    /// before any log is opened.
    pub fn record_to(&mut self, recorder: SharedRecorder) {
        self.recording = Some(Rc::new(Recording {
            recorder,
            members: RefCell::default(),
        }));
    }
}

impl ReplicaFactory for Factory {
    type Replica = InterpReplica;

    fn open(&mut self, log: &str, self_id: &str, members: &[String]) -> InterpReplica {
        // The replica's bootstrap asserts self among the members.
        let mut members = members.to_vec();
        if !members.iter().any(|m| m == self_id) {
            members.insert(0, self_id.to_string());
        }
        let id = ReplicaId::from(self_id);
        let replica = match &self.state {
            Some(state) => Replica::bootstrap_with_state(id, &members, state.clone()),
            None => {
                let table = self
                    .tables
                    .entry(self_id.to_string())
                    .or_insert_with(|| Interner::new().into_shared())
                    .clone();
                let members: Vec<&str> = members.iter().map(String::as_str).collect();
                Replica::bootstrap_with_interner(id, &members, table)
            }
        };
        let replica = InterpReplica {
            replica: Hosted {
                replica,
                waiting: Waiting::new(),
            },
            log: log.to_string(),
            operations: Vec::new(),
            gate: None,
            floored: false,
            lost: Losses::default(),
            data_lost: Value::Null,
            recording: self.recording.clone(),
            arrived: BTreeMap::new(),
            waiting_for_peer: Cell::new(false),
            unsaved: VecDeque::new(),
            skipped: Cell::new(false),
        };
        // What this replica made in an earlier life, if any, is not here yet.
        replica.waiting_for_peer.set(replica.saving().is_some());
        replica.record_members();
        replica
    }
}

/// The fold's writers (admins and members) in the fold's order: the replicas a
/// model log's matrix clock tracks, so the stable frontier waits on each of them.
pub fn fold_writers(plane: &SharedPlane) -> Vec<ReplicaId> {
    plane
        .read()
        .view()
        .members()
        .iter()
        .filter(|(_, membership)| matches!(membership.role(), Role::Admin | Role::Member))
        .map(|(principal, _)| ReplicaId::from(principal.display_id()))
        .collect()
}

/// Empty logs, as model_node hosts one before its `Install` arrives, with
/// one member table for every log a replica id hosts (NW.31x).
pub fn factory() -> Factory {
    Factory {
        state: None,
        tables: BTreeMap::new(),
        recording: None,
    }
}

/// Logs with `install`'s table in force and nothing delivered: for the
/// port-level contract, which opens a replica with no Install frame to take.
pub fn installed(install: ModelOp) -> Factory {
    let mut installer: Model = Replica::bootstrap(ReplicaId::from("installer"), &["installer"]);
    installer
        .send(install)
        .unwrap_or_else(|refusal| panic!("the Install is refused: {refusal}"));
    Factory {
        state: Some(installer.log().clone()),
        tables: BTreeMap::new(),
        recording: None,
    }
}

/// One model log behind the port.
pub struct InterpReplica {
    replica: Hosted,
    log: String,
    /// Every operation submitted here or received, as model_node lists them.
    operations: Vec<ModelOp>,
    /// The admission gate, when governance is on.
    gate: Option<Gate>,
    /// Whether [`Self::hold_frontier`] turned the stable frontier's floor on since the
    /// replica was opened or last adopted a transfer.
    floored: bool,
    lost: Losses,
    /// What [`Self::data_lost`] answers.
    data_lost: Value,
    recording: Option<Rc<Recording>>,
    /// While recording, the events the Tcsb took and did not deliver yet, by author and
    /// number: what its inbox holds.
    arrived: BTreeMap<String, BTreeMap<Seq, Event<ModelOp>>>,
    /// While saving, whether this replica's ops wait for a peer that counts none under its name.
    waiting_for_peer: Cell<bool>,
    /// While saving, the row and number of this replica's ops that may be unsaved.
    unsaved: VecDeque<(u64, Seq)>,
    /// Whether ops of others were not taken since [`Self::ask_again`] last answered true.
    skipped: Cell<bool>,
}

impl InterpReplica {
    /// The replica itself, for what the port does not read.
    pub fn model(&self) -> &Hosted {
        &self.replica
    }

    /// Every operation submitted here or received, in arrival order: display
    /// only. Governed, a remote one is listed once, when first admitted or kept
    /// waiting; otherwise once per copy received.
    pub fn operations(&self) -> &[ModelOp] {
        &self.operations
    }

    /// The remote ops received and dropped for good, per author and cause: stale, or
    /// another op holds their number. `others` sums the authors past the named ones.
    /// Not told apart from a repeat: another op under a folded number.
    pub fn lost_ops(&self) -> Value {
        let Losses {
            authors, others, ..
        } = &self.lost;
        let total = authors.values().flatten().sum::<u64>() + others;
        let authors: BTreeMap<&String, BTreeMap<&str, u64>> = authors
            .iter()
            .map(|(id, counts)| (id, CAUSES.into_iter().zip(*counts).collect()))
            .collect();
        json!({ "total": total, "authors": authors, "others": others })
    }

    /// Null until others show ops under this replica's name that it does not hold; from
    /// then on who showed the most (`peer`), up to which number (`shown`), and how many
    /// this replica had made in this log by then (`own`).
    pub fn data_lost(&self) -> Value {
        self.data_lost.clone()
    }

    /// How far the saving is, when something is saved in the background.
    fn saving(&self) -> Option<Saving> {
        self.recording.as_ref()?.recorder.saving()
    }

    /// Lets this replica's ops go, each once saved: it made this log, so no peer holds
    /// older ones.
    pub fn let_go(&self) {
        self.waiting_for_peer.set(false);
    }

    /// [`Self::let_go`], when a peer's `version` counts none of this replica's ops.
    fn let_go_at(&self, version: &Version) {
        if seq_of(version, self.replica.id()) == 0 {
            self.let_go();
        }
    }

    /// Whether none of this replica's ops may be sent, saved or not.
    pub fn holds_back(&self) -> bool {
        self.saving().is_some() && (self.waiting_for_peer.get() || !self.data_lost.is_null())
    }

    /// The highest number of this replica's ops that a peer may get.
    fn sendable(&self) -> Seq {
        let own = self.delivered(self.replica_id());
        let Some(saving) = self.saving() else {
            return own;
        };
        if self.holds_back() {
            return 0;
        }
        let mut unsaved = self.unsaved.iter();
        let first = unsaved.find(|(row, _)| *row > saving.saved);
        first.map_or(own, |(_, seq)| seq - 1)
    }

    /// Why no state of this log is given now.
    fn withheld(&self) -> Option<String> {
        let saving = self.saving()?;
        if saving.recorded > saving.saved {
            return Some("this replica is saving what it holds, ask again".to_string());
        }
        (!self.data_lost.is_null() || self.sendable() < self.delivered(self.replica_id()))
            .then(|| "this replica holds its own ops of this log back".to_string())
    }

    /// Whether ops of others were not taken, and now would be: the caller asks for them.
    pub fn ask_again(&self) -> bool {
        self.skipped.get()
            && self.saving().is_none_or(|saving| saving.full.is_none())
            && self.skipped.replace(false)
    }

    /// Warns that `peer` shows `shown` ops under this replica's name, unless the warning
    /// has as many already.
    fn notice(&mut self, peer: &str, shown: Seq) {
        if self.data_lost["shown"].as_u64() >= Some(shown as u64) {
            return;
        }
        let me = self.replica_id();
        let own = self.delivered(me);
        if self.data_lost.is_null() {
            eprintln!(
                "[{me}] log {} data_lost: peer {peer}, shown {shown}, own {own}: ops under this replica's name exist that it does not hold (a higher count is updated, not logged)",
                self.log
            );
        }
        self.data_lost = json!({ "peer": peer, "shown": shown, "own": own });
        self.count();
    }

    /// Warns when `peer`'s `version` shows more ops under this replica's name than it sent
    /// or, once let go, made.
    fn compare(&mut self, peer: &str, version: &Version) {
        let shown = seq_of(version, self.replica.id());
        let own = match self.waiting_for_peer.get() {
            true => 0,
            false => self.delivered(self.replica_id()),
        };
        if shown > own {
            self.notice(peer, shown);
        }
    }

    /// Governance off, what the events of one frame from `from` show of this replica's ops.
    fn look(&mut self, from: &str, events: &[Event<ModelOp>], table: &Resolver) {
        let events: Vec<&Event<ModelOp>> = events
            .iter()
            .filter(|event| event.id().resolver().resolve(event.id().idx()).is_some())
            .collect();
        let clashes = self.clashes(&events, table);
        for (event, clash) in events.into_iter().zip(clashes) {
            let (author, seq) = (event.id().origin_id(), event.id().seq());
            if author != self.replica.id() {
                self.compare(&author.0, event.version());
            } else if clash || seq > self.delivered(&author.0) {
                self.notice(from, seq);
            }
        }
    }

    fn message(&self, payload: Payload, resolver: &Resolver) -> Value {
        to_json(Message {
            payload,
            resolver: resolver.clone(),
            log_id: self.log.clone(),
        })
    }

    /// The highest sequence of `origin` delivered here.
    fn delivered(&self, origin: &str) -> Seq {
        let version = self.replica.tcsb().matrix_clock().origin_version();
        seq_of(version, &ReplicaId::from(origin))
    }

    /// The highest sequence of every origin delivered here.
    fn delivered_by_origin(&self) -> HashMap<String, Seq> {
        by_origin(self.replica.since().since().version())
    }

    /// The origin and sequence of every event in the outbox.
    fn outbox_keys(&self) -> HashSet<(String, Seq)> {
        self.replica
            .tcsb()
            .outbox()
            .map(|event| (event.id().origin_id().0.clone(), event.id().seq()))
            .collect()
    }

    /// Forgets the cuts nothing reads any more: those of events stabilized out
    /// of the outbox, but each origin's latest delivered one, which a write
    /// here names.
    fn prune_cuts(&mut self) {
        let delivered = self.delivered_by_origin();
        let outbox = self.outbox_keys();
        let Some(gate) = &mut self.gate else { return };
        gate.cuts.retain(|key, _| {
            key.1 >= delivered.get(&key.0).copied().unwrap_or(0) || outbox.contains(key)
        });
        // A delivered op is never judged again.
        gate.refusals
            .retain(|(origin, seq, ..)| *seq > delivered.get(origin).copied().unwrap_or(0));
    }

    /// The names of the latest event per origin delivered here: what a write
    /// here follows, so a survivor's write ties a fenced event it delivered.
    fn predecessors(&self, gate: &Gate) -> Vec<Hash> {
        let since = self.replica.since();
        let version = since.since().version();
        version
            .iter()
            .filter(|(_, seq)| *seq > 0)
            .filter_map(|(idx, seq)| {
                let origin = version.resolver().resolve(idx)?.0.clone();
                gate.cuts.get(&(origin, seq))?.1
            })
            .collect()
    }

    /// Turns on the floor under the stable frontier (`Replica::set_masked`, masking no one)
    /// once something is stable, so that a new member's empty row never moves it back. Waits
    /// until that advances nothing (after an adoption, columns may lag behind their rows)
    /// or until a row is already behind the frontier.
    fn hold_frontier(&mut self) {
        let tcsb = self.replica.tcsb();
        let (stable, clock) = (tcsb.last_stable_version(), tcsb.matrix_clock());
        // A masked member means the floor is on already.
        let masking = self.gate.as_ref().is_some_and(|g| !g.masked.is_empty());
        if self.floored || masking || stable.sum() == 0 {
            return;
        }
        let columns: Vec<ReplicaIdx> = (0..tcsb.members_len()).map(ReplicaIdx).collect();
        let advances_nothing = clock.column_wise_min_masked(stable, &columns, &[]) == *stable;
        let behind = columns
            .iter()
            .filter_map(|row| clock.version_by_idx(*row))
            .any(|row| !row.includes_frontier(stable));
        if advances_nothing || behind {
            let me = self.replica.id().clone();
            self.replica.set_masked(&me, false);
            self.floored = true;
        }
    }

    /// [`Self::hold_frontier`] before a frame that may bring in members: they are
    /// interned in the order `receive` takes them, and their rows exist first.
    fn hold_frontier_before(&mut self, origin: &ReplicaId, resolver: &Resolver) {
        if self.floored || self.replica.tcsb().last_stable_version().sum() == 0 {
            return;
        }
        {
            let mut table = lock_interner(self.replica.replica.tcsb().shared_interner());
            table.intern(origin);
            for id in resolver.into_vec() {
                table.intern(&id);
            }
        }
        // As in refold: pull() grows the rows to the table.
        let since = self.replica.since();
        self.replica.pull(since);
        self.hold_frontier();
    }

    fn receive(&mut self, event: Event<ModelOp>, resolver: Resolver) {
        self.hold_frontier_before(event.id().origin_id(), &resolver);
        let taken = self.taken(once((event.id().origin_id(), &event)), &resolver);
        self.replica
            .receive(EventMessage::new(event, resolver.clone()));
        self.arrive(taken, &resolver);
        self.hold_frontier();
    }

    /// While recording, those of a frame's events the Tcsb will take, each with the author
    /// it reads.
    fn taken<'a>(
        &self,
        events: impl Iterator<Item = (&'a ReplicaId, &'a Event<ModelOp>)>,
        table: &Resolver,
    ) -> Vec<(ReplicaId, Event<ModelOp>)> {
        if self.recording.is_none() {
            return Vec::new();
        }
        let delivered = self.delivered_by_origin();
        events
            .filter(|(author, event)| {
                event.id().seq() > delivered.get(&author.0).copied().unwrap_or(0)
                    && !self.stale(event, table)
            })
            .map(|(author, event)| (author.clone(), event.clone()))
            .collect()
    }

    /// Keeps the events of one frame the Tcsb has just taken, in this replica's member table,
    /// as the Tcsb does; like there, the later of two under one number stays.
    fn arrive(&mut self, taken: Vec<(ReplicaId, Event<ModelOp>)>, table: &Resolver) {
        let version = self.replica.tcsb().matrix_clock().origin_version();
        let own = version.resolver().clone();
        let local = |id: &ReplicaId| own.get(id).expect("the Tcsb took in the frame's members");
        for (author, event) in taken {
            let (idx, seq) = (local(&author), event.id().seq());
            let mut version = Version::new(idx, own.clone());
            for (theirs, seq) in event.version().iter() {
                let id = table.resolve(theirs).expect("the Tcsb read this entry");
                version.set_by_idx(local(id), seq);
            }
            let id = EventId::new(idx, seq, own.clone());
            let event = Event::new(id, *event.lamport(), event.op().clone(), version);
            self.arrived.entry(author.0).or_default().insert(seq, event);
        }
    }

    /// Records the members of the node's table that are not recorded yet.
    fn record_members(&self) {
        let Some(recording) = &self.recording else {
            return;
        };
        let version = self.replica.tcsb().matrix_clock().origin_version();
        for ReplicaId(id) in version.resolver().into_vec() {
            if recording.members.borrow_mut().insert(id.clone()) {
                recording.recorder.record(Row::Member { id });
            }
        }
    }

    /// Records the events that arrived and are delivered now, each after those it follows.
    fn record_delivered(&mut self, survived: bool) {
        self.record_members();
        if self.arrived.is_empty() {
            return;
        }
        let delivered = self.delivered_by_origin();
        let mut done = BTreeMap::new();
        for (author, events) in &mut self.arrived {
            let rest = events.split_off(&(delivered.get(author).copied().unwrap_or(0) + 1));
            let now = std::mem::replace(events, rest);
            if !now.is_empty() {
                done.insert(author.clone(), now);
            }
        }
        self.arrived.retain(|_, events| !events.is_empty());
        let follows_none = |event: &Event<ModelOp>, done: &BTreeMap<String, BTreeMap<Seq, _>>| {
            event.version().iter().all(|(idx, seq)| {
                let id = event.version().resolver().resolve(idx);
                id.is_none_or(|id| {
                    let first = done.get(&id.0).and_then(BTreeMap::first_key_value);
                    id == event.id().origin_id() || first.is_none_or(|(first, _)| *first > seq)
                })
            })
        };
        while let Some(author) = done
            .iter()
            .find(|(_, events)| {
                events
                    .values()
                    .next()
                    .is_some_and(|e| follows_none(e, &done))
            })
            .or_else(|| done.iter().next())
            .map(|(author, _)| author.clone())
        {
            if let Some(events) = done.get_mut(&author)
                && let Some((_, event)) = events.pop_first()
            {
                if events.is_empty() {
                    done.remove(&author);
                }
                self.record_op(&event, survived);
            }
        }
    }

    /// Records one delivered event, under its cut and name when governed.
    fn record_op(&mut self, event: &Event<ModelOp>, survived: bool) {
        let Some(recording) = self.recording.clone() else {
            return;
        };
        // A send may have put a table the fold rebuilt in force.
        self.record_members();
        let (author, seq) = (event.id().origin_id().0.clone(), event.id().seq());
        let table = event.version().resolver().clone();
        let mut heads = Vec::new();
        let mut name = None;
        let mut payload = Payload::Event(event.clone());
        if let Some(gate) = &self.gate {
            let plane = gate.plane.read();
            heads.extend(plane.gref().heads().iter().map(ToString::to_string));
            if let Some((cut, named)) = gate.cuts.get(&(author.clone(), seq)) {
                name = named.map(|name| name.to_string());
                payload = Payload::Governed(event.clone(), cut.clone());
            }
        }
        let local = author == self.replica_id();
        recording.recorder.record(Row::Op(OpRow {
            log: self.log.clone(),
            local,
            author,
            seq: seq as u64,
            survived,
            heads,
            name,
            frame: self.message(payload, &table).to_string().into_bytes(),
        }));
        if local && let Some(saving) = recording.recorder.saving() {
            while let Some((row, _)) = self.unsaved.front()
                && *row <= saving.saved
            {
                self.unsaved.pop_front();
            }
            self.unsaved.push_back((saving.recorded, seq));
        }
    }

    /// The copies held here of the `wanted` ops (author and number): held or waiting at
    /// the gate, in the inbox, or delivered and not folded.
    fn copies<'a>(
        &'a self,
        wanted: &HashSet<(&str, Seq)>,
        delivered: &HashMap<String, Seq>,
    ) -> HashMap<(&'a str, Seq), Tabled<'a>> {
        let tcsb = self.replica.replica.tcsb();
        let have = |author: &str| delivered.get(author).copied().unwrap_or(0);
        let held = self.gate.iter().flat_map(|gate| gate.held.values());
        let gated = held
            .flat_map(BTreeMap::values)
            .chain(self.replica.waiting.values())
            .map(|op| (&op.event, &op.resolver));
        // The outbox is long, and most frames want nothing of it.
        let taken = wanted.iter().any(|(author, seq)| *seq <= have(author));
        let outbox = taken.then(|| tcsb.outbox()).into_iter().flatten();
        // An adopted outbox may hold what its donor had not delivered.
        let kept = outbox.filter(|event| event.id().seq() <= have(&event.id().origin_id().0));
        let tabled = |event: &'a Event<ModelOp>| (event, event.version().resolver());
        gated
            .chain(tcsb.inbox().chain(kept).map(tabled))
            .map(|op| ((op.0.id().origin_id().0.as_str(), op.0.id().seq()), op))
            .filter(|(key, _)| wanted.contains(key))
            .collect()
    }

    /// For each of a frame's events, whether another op of its author holds its number
    /// here. Governance off, of this replica's own events only: all of them while none of
    /// its ops was sent.
    fn clashes(&self, events: &[&Event<ModelOp>], table: &Resolver) -> Vec<bool> {
        let wanted: HashSet<(&str, Seq)> = events
            .iter()
            .filter(|event| event.id().origin_id() == self.replica.id() || !self.unseen(event))
            .map(|event| (event.id().origin_id().0.as_str(), event.id().seq()))
            .collect();
        if wanted.is_empty() {
            return vec![false; events.len()];
        }
        let copies = self.copies(&wanted, &self.delivered_by_origin());
        events
            .iter()
            .map(|event| {
                let author = event.id().origin_id();
                if author == self.replica.id() && self.waiting_for_peer.get() {
                    return true;
                }
                // A signature covers the event's own table, not the frame's.
                let table = match author == self.replica.id() {
                    true => event.version().resolver(),
                    false => table,
                };
                copies
                    .get(&(author.0.as_str(), event.id().seq()))
                    .is_some_and(|copy| print(author, *copy) != print(author, (event, table)))
            })
            .collect()
    }

    /// Governance off, counts what the Tcsb drops of one frame's `events`, each with the
    /// author the Tcsb reads, just before it is handed them.
    fn count_drops<'a>(
        &mut self,
        events: impl Iterator<Item = (&'a ReplicaId, &'a Event<ModelOp>)>,
        table: &'a Resolver,
    ) {
        let events: Vec<_> = events.collect();
        let delivered = self.delivered_by_origin();
        let wanted = events
            .iter()
            .map(|(author, event)| (author.0.as_str(), event.id().seq()))
            .collect();
        let mut copies = self.copies(&wanted, &delivered);
        let mut lost = Vec::new();
        for (author, event) in events {
            let key = (author.0.as_str(), event.id().seq());
            let op = || print(author, (event, table));
            let copy = copies.get(&key).map(|copy| print(author, *copy));
            if copy.is_some_and(|copy| copy == op()) {
                continue;
            }
            if key.1 <= delivered.get(key.0).copied().unwrap_or(0) {
                // Folded, there is no copy to compare with: taken as a repeat.
                if copy.is_some() {
                    lost.push((key, SEQ_TAKEN, op(), None));
                }
            } else if self.stale(event, table) {
                lost.push((key, STALE, op(), None));
            } else {
                // The inbox keeps the later of two: the earlier is the lost one.
                copies.insert(key, (event, table));
                lost.extend(copy.map(|earlier| (key, SEQ_TAKEN, earlier, Some(op()))));
            }
        }
        for ((author, seq), cause, op, by) in lost {
            self.lose(author, seq, cause, op, by);
        }
    }

    /// Counts `author`'s op `lost`, logging the first per author and cause. A remembered
    /// loss that now replaces it (`by`) is lost no more: it stands for `lost` instead.
    fn lose(&mut self, author: &str, seq: Seq, cause: usize, lost: Print, by: Option<Print>) {
        if let Some(kept) = self.lost.kept.iter_mut().find(|kept| Some(**kept) == by) {
            *kept = lost;
            return;
        }
        // Governed, a stale op's refusal is logged already.
        if self.lost.add(author, cause, lost) && (cause != STALE || self.gate.is_none()) {
            let why = match cause {
                STALE => "it does not follow ops already stable here",
                _ => "another op of theirs holds its number here",
            };
            eprintln!(
                "[{}] log {} dropped {author}'s op {seq}: {}, {why} (later ones of {author} are counted, not logged)",
                self.replica_id(),
                self.log,
                CAUSES[cause]
            );
        }
    }

    /// Whether the Tcsb drops `event` as stale: it does not follow everything stable here.
    fn stale(&self, event: &Event<ModelOp>, table: &Resolver) -> bool {
        let tcsb = self.replica.tcsb();
        let stable = tcsb.last_stable_version();
        let follows = |id| {
            let idx = table.get(id)?;
            Some(event.version().seq_by_idx(idx))
        };
        stable.iter().any(|(idx, seq)| {
            let id = stable.resolver().resolve(idx);
            seq > id.and_then(follows).unwrap_or(0)
        })
    }

    /// Hands an admitted event to the replica, keeping its cut and, when it `survived`
    /// a revoke, its survival; or keeps the event while one it follows is missing.
    fn deliver(&mut self, mut op: Held, survived: bool) {
        let key = (op.event.id().origin_id().0.clone(), op.event.id().seq());
        if !op.listed {
            op.listed = true;
            self.operations.push(op.event.op().clone());
            self.compare(&key.0, op.event.version());
        }
        // A stale one would wait for good behind an event refused as stale.
        let stale = self.stale(&op.event, &op.resolver);
        if !stale && !op.ready(&self.delivered_by_origin()) {
            self.replica.waiting.insert(key, op);
            return;
        }
        if stale {
            let lost = print(op.event.id().origin_id(), (&op.event, &op.resolver));
            self.lose(&key.0, key.1, STALE, lost, None);
        }
        let survivor = survived.then(|| op.event.clone());
        self.receive(op.event, op.resolver);
        let taken = self.delivered(&key.0) >= key.1;
        let me = self.replica_id().to_string();
        let Some(gate) = &mut self.gate else { return };
        if taken {
            if let Some(event) = survivor {
                let request = request(&event, &op.cut, op.name, op.authorship);
                gate.plane
                    .write()
                    .record_fence(&request, &Verdict::Survived);
            }
            gate.cuts.insert(key, (op.cut, op.name));
            self.record_delivered(survived);
            return;
        }
        // The Tcsb drops a stale event without a word.
        let (origin, seq) = key;
        if first_refusal(&mut gate.refusals, &origin, seq, op.name, "stale") {
            gate.refused += 1;
            let cause =
                format!("{origin}'s op {seq} is stale: it does not follow ops already stable here");
            gate.journal
                .borrow_mut()
                .record(&me, &self.log, &origin, "refused", &cause);
        }
        self.record_members();
    }

    /// Whether `event` is neither delivered here nor waiting nor held.
    fn unseen(&self, event: &Event<ModelOp>) -> bool {
        let origin = &event.id().origin_id().0;
        let seq = event.id().seq();
        let Some(gate) = &self.gate else { return true };
        seq > self.delivered(origin)
            && !self.replica.waiting.contains_key(&(origin.clone(), seq))
            && !gate
                .held
                .get(origin)
                .is_some_and(|held| held.contains_key(&seq))
    }

    /// Admits, holds or refuses one remote event, attested at the frame.
    fn admit(&mut self, op: Held) {
        if !self.unseen(&op.event) {
            // Signed, an unproven op says nothing about the author it names.
            let signed = self.gate.as_ref().is_some_and(|gate| gate.signer.is_some());
            if (op.authorship.is_proven() || !signed) && self.clashes(&[&op.event], &op.resolver)[0]
            {
                let (author, seq) = (op.event.id().origin_id(), op.event.id().seq());
                if author == self.replica.id() {
                    self.notice(&op.from, seq);
                    return;
                }
                let lost = print(author, (&op.event, &op.resolver));
                self.lose(&author.0, seq, SEQ_TAKEN, lost, None);
            }
            return;
        }
        let origin = op.event.id().origin_id().0.clone();
        let seq = op.event.id().seq();
        let me = self.replica_id().to_string();
        let Some(gate) = &mut self.gate else { return };
        let Held {
            event,
            cut,
            name,
            authorship,
            ..
        } = &op;
        let (name, authorship) = (*name, *authorship);
        // Signed, only a writer's proven signature is admissible: a missing or
        // forged one is refused visibly, never delivered or held.
        if gate.signer.is_some() && !authorship.is_proven() {
            if first_refusal(&mut gate.refusals, &origin, seq, name, "signature") {
                gate.refused += 1;
                let cause = match (cut.signature, &cut.malformed) {
                    (None, Some(e)) => format!("{origin}'s op signature is malformed: {e}"),
                    (None, None) => format!("{origin}'s op carries no signature"),
                    (Some(_), _) => {
                        format!("{origin}'s op signature does not verify under {origin}'s key")
                    }
                };
                gate.journal
                    .borrow_mut()
                    .record(&me, &self.log, &origin, "refused", &cause);
            }
            return;
        }
        // This replica's own event is never received, and the Tcsb panics on it.
        if origin == me {
            self.notice(&op.from, seq);
            return;
        }
        let behind = gate
            .held
            .get(&origin)
            .and_then(|held| held.keys().next().copied());
        {
            // A survivor's tie counts whatever becomes of the event that carries it.
            let request = request(event, cut, name, authorship);
            if !request.predecessors().is_empty() && !gate.plane.read().knows_all_ties(&request) {
                gate.plane.write().witness(&request);
            }
        }
        let (fenced, cause) = match behind.filter(|first| *first < seq) {
            Some(first) => (false, format!("behind {origin}'s held op {first}")),
            None => match judge(&gate.plane, event, cut, name, authorship) {
                verdict @ (Verdict::Admit | Verdict::Survived) => {
                    return self.deliver(op, matches!(verdict, Verdict::Survived));
                }
                // Judged on every copy, since the fold may have re-admitted the origin since.
                Verdict::Unauthorized => {
                    if !first_refusal(&mut gate.refusals, &origin, seq, name, "membership") {
                        return;
                    }
                    gate.refused += 1;
                    let cause = format!("{origin} is not a member of the governance fold");
                    gate.journal
                        .borrow_mut()
                        .record(&me, &self.log, &origin, "refused", &cause);
                    return;
                }
                Verdict::AwaitingGovernance { missing } => {
                    gate.journal.borrow_mut().want_sync(&op.from);
                    (false, awaiting(&missing))
                }
                Verdict::Fenced => (true, fenced_cause(&origin)),
            },
        };
        let cap = if gate.held.get(&origin).map_or(0, BTreeMap::len) >= MAX_HELD_PER_ORIGIN {
            Some((0, "per-origin cap", MAX_HELD_PER_ORIGIN))
        } else if gate.held.values().map(BTreeMap::len).sum::<usize>() >= MAX_HELD {
            Some((1, "per-log cap", MAX_HELD))
        } else {
            None
        };
        if let Some((i, cap, size)) = cap {
            gate.dropped[i] += 1;
            let cause = format!(
                "{origin}'s op {seq} dropped, not held: the {cap} of {size} held ops is reached"
            );
            if gate.drop_logged.len() < MAX_HELD && gate.drop_logged.insert(origin.clone()) {
                eprintln!(
                    "[{me}] log {} {cause} (later drops from {origin} are counted, not logged)",
                    self.log
                );
            }
            gate.last_drop = Some(cause);
            return;
        }
        let decision = if fenced { "fenced" } else { "held" };
        gate.journal
            .borrow_mut()
            .record(&me, &self.log, &origin, decision, &cause);
        gate.held.entry(origin).or_default().insert(
            seq,
            Held {
                fenced,
                cause,
                ..op
            },
        );
    }

    /// What the authenticator concludes about each of a frame's events, at once.
    fn attest(&self, events: &[(Event<ModelOp>, Cut)]) -> Vec<Attestation> {
        let envelopes: Vec<Envelope<ModelOp>> = events
            .iter()
            .map(|(event, cut)| envelope(event, cut))
            .collect();
        match &self.gate {
            Some(gate) => gate.authenticator.attest_batch_for(&self.log, &envelopes),
            None => Namer.attest_batch_for(&self.log, &envelopes),
        }
    }

    /// Counts the readmitted members again, then releases until nothing moves: one
    /// delivered event may make another ready. Masks only then, so nothing goes stale
    /// before it is delivered: not what is released here, nor a readmitted member's.
    fn drain(&mut self) {
        self.remask(false);
        while self.release() {}
        self.remask(true);
    }

    /// Delivers, origin by origin and in sequence, the held events the fold now
    /// admits, and stops each origin at its first one still held. Then judges
    /// again the waiting events until none is ready. Answers whether any event moved.
    fn release(&mut self) -> bool {
        let me = self.replica_id().to_string();
        let delivered = self.delivered_by_origin();
        let mut released = Vec::new();
        let Some(gate) = &mut self.gate else {
            return false;
        };
        for (origin, held) in &mut gate.held {
            // An adopted snapshot may cover a held op, whose fence nothing here can lift.
            let covered = delivered.get(origin).copied().unwrap_or(0);
            held.retain(|seq, _| *seq > covered);
            while let Some(mut first) = held.first_entry() {
                let entry = first.get_mut();
                let (fenced, cause) = match judge(
                    &gate.plane,
                    &entry.event,
                    &entry.cut,
                    entry.name,
                    entry.authorship,
                ) {
                    verdict @ (Verdict::Admit | Verdict::Survived) => {
                        released.push((first.remove(), matches!(verdict, Verdict::Survived)));
                        continue;
                    }
                    Verdict::Unauthorized => {
                        let (seq, entry) = first.remove_entry();
                        if !first_refusal(&mut gate.refusals, origin, seq, entry.name, "membership")
                        {
                            continue;
                        }
                        gate.refused += 1;
                        let cause = format!("{origin} is not a member of the governance fold");
                        gate.journal
                            .borrow_mut()
                            .record(&me, &self.log, origin, "refused", &cause);
                        continue;
                    }
                    Verdict::AwaitingGovernance { missing } => (false, awaiting(&missing)),
                    Verdict::Fenced => (true, fenced_cause(origin)),
                };
                if cause != entry.cause {
                    if !fenced {
                        gate.journal.borrow_mut().want_sync(&entry.from);
                    }
                    let decision = if fenced { "fenced" } else { "held" };
                    gate.journal
                        .borrow_mut()
                        .record(&me, &self.log, origin, decision, &cause);
                    (entry.fenced, entry.cause) = (fenced, cause);
                }
                break;
            }
        }
        gate.held.retain(|_, held| !held.is_empty());
        let mut moved = !released.is_empty();
        for (op, survived) in released {
            self.deliver(op, survived);
        }
        loop {
            let ready = self.ready();
            if ready.is_empty() {
                return moved;
            }
            moved = true;
            for key in ready {
                if let Some(op) = self.replica.waiting.remove(&key) {
                    self.admit(op);
                }
            }
        }
    }

    /// The waiting events that are ready: of each origin, only the next one can be.
    fn ready(&self) -> Vec<(String, Seq)> {
        let delivered = self.delivered_by_origin();
        let waiting = &self.replica.waiting;
        successors(waiting.keys().next(), |(origin, _)| {
            let past = Bound::Excluded((origin.clone(), Seq::MAX));
            let (key, _) = waiting.range((past, Bound::Unbounded)).next()?;
            Some(key)
        })
        .map(|(origin, _)| {
            let have = delivered.get(origin).copied().unwrap_or(0);
            (origin.clone(), have + 1)
        })
        .filter(|key| waiting.get(key).is_some_and(|op| op.ready(&delivered)))
        .collect()
    }

    /// Whether the latest event delivered from every other writer was written under a
    /// cut that holds every revoke known here.
    fn revokes_shown(&self, gate: &Gate) -> bool {
        let delivered = self.delivered_by_origin();
        let writers = fold_writers(&gate.plane);
        let plane = gate.plane.read();
        let none = Gref::default();
        writers
            .into_iter()
            .filter(|id| id != self.replica.id())
            .all(|ReplicaId(id)| {
                let seq = delivered.get(&id).copied().unwrap_or(0);
                let cut = gate.cuts.get(&(id, seq));
                plane.shows_revokes(cut.map_or(&none, |(cut, _)| &cut.gref))
            })
    }

    /// With `masked`, masks the withdrawn members of this log's table, in one step, once
    /// every other writer showed every revoke: from then on no survivor can tie an event
    /// of theirs that is not delivered here, so their waiting and held events go. Without,
    /// counts the readmitted again. Each change re-stabilizes at once (Replica::set_masked).
    fn remask(&mut self, masked: bool) {
        let Some(gate) = &self.gate else { return };
        let table = lock_interner(self.replica.tcsb().shared_interner())
            .resolver()
            .into_vec();
        let changes: Vec<ReplicaId> = {
            let plane = gate.plane.read();
            table
                .into_iter()
                .filter(|id| {
                    let withdrawn =
                        plane.governs_principal(&id.0) && !plane.admits_principal(&id.0);
                    withdrawn == masked && gate.masked.contains(&id.0) != masked
                })
                .collect()
        };
        if masked && !changes.is_empty() && !self.revokes_shown(gate) {
            return;
        }
        let me = self.replica_id().to_string();
        let Some(gate) = &mut self.gate else { return };
        for id in changes {
            if masked {
                gate.masked.insert(id.0.clone());
                let waited = self.replica.waiting.len();
                self.replica.waiting.retain(|(o, _), _| *o != id.0);
                let held = gate.held.remove(&id.0).map_or(0, |held| held.len());
                let dropped = waited - self.replica.waiting.len() + held;
                if dropped > 0 {
                    gate.refused += dropped as u64;
                    let plane = gate.plane.read();
                    let revokes = plane.revokes_of(&id.0).iter();
                    let revokes: String = revokes.map(|op| format!(", {op}")).collect();
                    let cause = format!(
                        "{id} is no longer admitted and every other writer has shown every revoke known here{revokes}: {dropped} op(s) of theirs dropped"
                    );
                    gate.journal
                        .borrow_mut()
                        .record(&me, &self.log, &id.0, "refused", &cause);
                }
            } else {
                gate.masked.remove(&id.0);
            }
            self.replica.set_masked(&id, masked);
        }
    }

    /// Publishes this log's gate counts on G's read-out.
    fn count(&self) {
        if let Some(gate) = &self.gate {
            let held = gate
                .held
                .iter()
                .map(|(origin, held)| (origin.as_str(), held.len()))
                .collect();
            let fenced = gate
                .held
                .values()
                .flat_map(BTreeMap::values)
                .filter(|h| h.fenced)
                .count();
            let mut journal = gate.journal.borrow_mut();
            journal.count(
                &self.log,
                &held,
                fenced,
                gate.refused,
                gate.dropped,
                gate.last_drop.as_deref(),
            );
            journal.count_transfers(
                &self.log,
                gate.transfers_refused,
                gate.last_refused_transfer.as_deref(),
            );
            journal.count_lost(&self.log, self.lost_ops());
            journal.warn_data_lost(&self.log, self.data_lost());
        }
    }

    /// This replica's statement over the transfer of `snapshot` and the log's
    /// `text` to `requester`, signed; `None` without a key, or for an id that is none.
    fn sign_transfer(&self, requester: &str, snapshot: &Value, text: &str) -> Option<Value> {
        let gate = self.gate.as_ref()?;
        let signer = gate.signer.as_ref()?;
        let plane = gate.plane.read();
        let (snapshot_sha256, snapshot_len) = digest_of(snapshot.to_string().as_bytes());
        let (log_sha256, log_len) = digest_of(text.as_bytes());
        let statement = TransferStatement {
            requester: unhex(requester)?,
            donor: *signer.public()?.as_bytes(),
            nonce: [0; 32],
            log_id: self.log.clone(),
            rules_digest: rules_digest(self.replica.log())
                .and_then(|digest| unhex(&digest))
                .unwrap_or_default(),
            session: *plane.session_id().as_hash().as_bytes(),
            donor_heads: plane.gref().heads().iter().map(|h| *h.as_bytes()).collect(),
            frontier: key_frontier(&self.delivered_by_origin())?,
            snapshot_sha256,
            snapshot_len,
            log_sha256,
            log_len,
        };
        let signature = signer.sign_transfer(&statement)?;
        Some(json!({ "statement": hex(&statement.to_bytes()), "signature": hex(&signature) }))
    }

    /// The statement of a signed transfer from `from`, for this requester, log
    /// and session, and its signature, not verified yet.
    fn addressed(
        &self,
        gate: &Gate,
        from: &str,
        transfer: Option<Value>,
    ) -> Result<(TransferStatement, [u8; 64]), Refusal> {
        let (statement, signature) = transfer
            .as_ref()
            .and_then(read_statement)
            .ok_or_else(|| refusal(from, "bad_signature", "it carries no signed statement"))?;
        let named = |check, what| {
            let why = format!("its statement names another {what}");
            Err(refusal(from, check, why))
        };
        if unhex(from) != Some(statement.donor) {
            return named("wrong_donor", "donor");
        }
        if unhex(self.replica_id()) != Some(statement.requester) {
            return named("wrong_requester", "requester");
        }
        if statement.log_id != self.log {
            return named("wrong_log", "log");
        }
        if statement.session != *gate.plane.read().session_id().as_hash().as_bytes() {
            return named("wrong_session", "session");
        }
        Ok((statement, signature))
    }

    /// Refuses a transfer whose carried `cuts` the fold refutes, or, signed, one
    /// whose snapshot carries a delivered event without its writer's proven
    /// signature; names the carried events anew. Records nothing in the plane.
    fn attest_cuts(
        &self,
        gate: &Gate,
        from: &str,
        signed: Option<Carried>,
        cuts: &mut Cuts,
    ) -> Result<(), Refusal> {
        let refused = |why: String| refusal(from, "cut_not_attested", why);
        // Signed, a compacted event's cut has nothing to verify: judged on membership alone.
        let authorship = match signed {
            Some(_) => Authorship::Proven,
            None => Authorship::Unproven,
        };
        if let Some(Carried { delivered, outbox }) = signed {
            let delivered = by_origin(&delivered);
            let mut events = Vec::with_capacity(outbox.len());
            for event in outbox {
                let key = (event.id().origin_id().0.clone(), event.id().seq());
                // Pending at the donor: not adopted as delivered, its resent copy is gated.
                if key.1 > delivered.get(&key.0).copied().unwrap_or(0) {
                    continue;
                }
                let Some((cut, _)) = cuts.get(&key) else {
                    let (origin, seq) = key;
                    return Err(refused(format!("{origin}'s op {seq} has no cut")));
                };
                events.push((event, cut.clone()));
            }
            let attested = self.attest(&events);
            for ((event, cut), Attestation { authorship, digest }) in
                events.into_iter().zip(attested)
            {
                let key = (event.id().origin_id().0.clone(), event.id().seq());
                if !authorship.is_proven() {
                    let (origin, seq) = key;
                    return Err(refused(format!(
                        "{origin}'s op {seq} has no proven signature"
                    )));
                }
                cuts.insert(key, (cut, digest));
            }
        }
        let plane = gate.plane.read();
        for ((origin, seq), (cut, name)) in &*cuts {
            let mut table = Interner::new();
            let (idx, _) = table.intern(&ReplicaId::from(origin.as_str()));
            let id = EventId::new(idx, *seq, table.resolver());
            let request = AdmissionRequest::new(&id, &cut.gref, &cut.predecessors)
                .with_digest(*name)
                .with_authorship(authorship);
            if matches!(plane.verdict(&request), Verdict::Unauthorized) {
                return Err(refused(format!(
                    "the governance fold refutes {origin}'s op {seq}"
                )));
            }
        }
        Ok(())
    }

    /// A transfer from `from`, read and, under governance, checked against the
    /// fold as it is now; nothing here changes.
    fn read_transfer(
        &self,
        from: &str,
        mut body: Opaque,
        mut log: LogPayload,
    ) -> Result<(StateSnapshot<ModelOp>, ModelLog, Cuts), Refusal> {
        let unreadable = |why: String| refusal(from, "unreadable", why);
        let signed = self.gate.as_ref().filter(|gate| gate.signer.is_some());
        let statement = match signed {
            Some(gate) => {
                let transfer = body.as_object_mut().and_then(|body| body.remove(TRANSFER));
                Some(self.addressed(gate, from, transfer)?)
            }
            None => None,
        };
        if let Some(gate) = &self.gate {
            let donor = Principal::from_display_id(from);
            let plane = gate.plane.read();
            if !donor.is_some_and(|donor| plane.view().is_member(&donor)) {
                let why = "its donor is not a member of the governance fold";
                return Err(refusal(from, "donor_not_admitted", why));
            }
        }
        if let Some((statement, signature)) = &statement {
            let signature = Signature::from_bytes(signature);
            if !PublicKey::from_display_id(from)
                .is_some_and(|key| key.verify(&statement.to_bytes(), &signature))
            {
                let why = "its statement does not verify under the donor's key";
                return Err(refusal(from, "bad_signature", why));
            }
            if digest_of(body.to_string().as_bytes())
                != (statement.snapshot_sha256, statement.snapshot_len)
            {
                let why = "it is not the snapshot its statement names";
                return Err(refusal(from, "snapshot_mismatch", why));
            }
            let value = log
                .decode_within(MAX_STATE_TRANSFER_LOG_BYTES as u64)
                .ok_or_else(|| unreadable("its log does not decode".to_string()))?;
            if value.as_str().map(|text| digest_of(text.as_bytes()))
                != Some((statement.log_sha256, statement.log_len))
            {
                let why = "its log is not the one its statement names";
                return Err(refusal(from, "log_mismatch", why));
            }
            log = LogPayload::Plain(value);
        }
        let carried: Vec<CarriedCut> = match (&self.gate, body.get(CUTS)) {
            (None, _) => Vec::new(),
            (Some(_), None) => {
                return Err(unreadable(
                    "it carries no cuts while governance is on".to_string(),
                ));
            }
            (Some(_), Some(cuts)) => {
                decode_remote(cuts).map_err(|e| unreadable(format!("its cuts {e}")))?
            }
        };
        if let Some(e) = carried
            .iter()
            .find_map(|(_, _, cut, _)| cut.malformed.as_ref())
        {
            return Err(unreadable(format!("a cut's signature is malformed: {e}")));
        }
        let snapshot: StateSnapshot<ModelOp> = decode_remote(&body).map_err(|e| {
            let why = format!("a malformed snapshot from {from}: {e}");
            ("unreadable", why)
        })?;
        // Every member list must be the snapshot's, or adopting panics.
        snapshot
            .validate_members()
            .map_err(|member| unreadable(format!("unknown snapshot member {member}")))?;
        let value = log
            .decode_within(MAX_STATE_TRANSFER_LOG_BYTES as u64)
            .ok_or_else(|| unreadable("its log does not decode".to_string()))?;
        // Event ids and versions in the log decode against the snapshot's members.
        let state: ModelLog = snapshot
            .resolver()
            .with_members(|| match &value {
                // Signed, the log is its text, read once: a float may not survive a second.
                Value::String(text) if signed.is_some() => {
                    with_network_id_validation(|| decode_json(text.as_bytes()))
                }
                value => decode_remote(value),
            })
            .map_err(|e| unreadable(format!("its log does not decode: {e}")))?;
        let mut cuts: Cuts = carried
            .into_iter()
            .map(|(origin, seq, cut, name)| ((origin.0, seq), (cut, name)))
            .collect();
        if let Some(gate) = &self.gate {
            if let Some(expected) = &gate.expected_rules {
                let rules = rules_digest(&state);
                if rules.as_ref() != Some(expected) {
                    let why = format!(
                        "its log is under rules {}, the join named {expected}",
                        rules.as_deref().unwrap_or("that do not read")
                    );
                    return Err(refusal(from, "rules_mismatch", why));
                }
            }
            let carried = match &statement {
                Some((statement, _)) => {
                    let carried: Carried =
                        decode_remote(&body).map_err(|e| unreadable(e.to_string()))?;
                    if key_frontier(&by_origin(&carried.delivered))
                        != Some(statement.canonical_frontier())
                    {
                        let why = "its delivered frontier is not the one its statement names";
                        return Err(refusal(from, "frontier_mismatch", why));
                    }
                    Some(carried)
                }
                None => None,
            };
            self.attest_cuts(gate, from, carried, &mut cuts)?;
        }
        Ok((snapshot, state, cuts))
    }

    /// A body of this log, or why not.
    fn read(&self, body: Opaque) -> Result<Message, String> {
        let message: Message =
            decode_remote(&body).map_err(|e| format!("a malformed payload: {e}"))?;
        if message.log_id != self.log {
            return Err(format!(
                "a payload of log {} refused on log {}",
                message.log_id, self.log
            ));
        }
        Ok(message)
    }
}

impl ReplicaPort for InterpReplica {
    fn replica_id(&self) -> &str {
        self.replica.id().as_ref()
    }

    fn submit(&mut self, op: Value) -> Result<Opaque, String> {
        let op: ModelOp = serde_json::from_value(op).map_err(|e| format!("op refused: {e}"))?;
        let cut = match &self.gate {
            None => None,
            Some(gate) => {
                let plane = gate.plane.read();
                let me = self.replica_id();
                if !plane.admits_principal(me) {
                    let heads: Vec<String> = plane
                        .gref()
                        .heads()
                        .iter()
                        .map(ToString::to_string)
                        .collect();
                    return Err(format!(
                        "{me} is not a member of the governance fold at heads [{}]: only a member writes",
                        heads.join(", ")
                    ));
                }
                let keyless = |signer: &ModelSigner| signer.public().is_none();
                if gate.signer.as_ref().is_some_and(keyless) {
                    return Err(format!(
                        "{me} holds no signing key: a write it cannot sign is refused here, as every peer would refuse it"
                    ));
                }
                Some(Cut {
                    gref: plane.gref(),
                    predecessors: self.predecessors(gate),
                    ..Cut::default()
                })
            }
        };
        let message = self
            .replica
            .send(op.clone())
            .map_err(|refusal| format!("Operation not enabled: {refusal}"))?;
        self.operations.push(op);
        let event = message.event().clone();
        let Some(mut cut) = cut else {
            self.record_op(&event, false);
            return Ok(self.message(Payload::Event(event), message.resolver()));
        };
        if let Some(gate) = &mut self.gate {
            let unsigned = envelope(&event, &cut);
            cut.signature = gate.authenticator.sign_for(&self.log, &unsigned);
            let name = gate.authenticator.digest_for(&self.log, &unsigned);
            let key = (event.id().origin_id().0.clone(), event.id().seq());
            gate.cuts.insert(key, (cut.clone(), name));
        }
        self.record_op(&event, false);
        Ok(self.message(Payload::Governed(event, cut), message.resolver()))
    }

    fn apply_remote(&mut self, from: &str, ops: Opaque) -> Result<(), String> {
        if self.saving().is_some_and(|saving| saving.full.is_some()) {
            self.skipped.set(true);
            return Ok(());
        }
        let Message {
            payload, resolver, ..
        } = self.read(ops).map_err(|e| format!("from {from}: {e}"))?;
        if self.gate.is_some() {
            let events: Vec<(Event<ModelOp>, Cut)> = match payload {
                // Judged at no gref, a cut-less event would read as current.
                Payload::Event(_) | Payload::Batch(_) => {
                    return Err(format!(
                        "an event from {from} without its cut refused: governance is on"
                    ));
                }
                Payload::Governed(event, cut) => vec![(event, cut)],
                Payload::GovernedBatch(batch, cuts) => {
                    if cuts.len() != batch.events().len() {
                        return Err(format!(
                            "a batch from {from} with {} events and {} cuts",
                            batch.events().len(),
                            cuts.len()
                        ));
                    }
                    // Signed, a batch's version is under no signature.
                    if self.gate.as_ref().is_some_and(|gate| gate.signer.is_none()) {
                        self.compare(from, batch.version());
                    }
                    self.let_go_at(batch.version());
                    batch.into_events().into_iter().zip(cuts).collect()
                }
                Payload::Since(_) => return Err(format!("a frontier from {from} is not an event")),
            };
            let received: Vec<&Event<ModelOp>> = events.iter().map(|(event, _)| event).collect();
            let clashes = self.clashes(&received, &resolver);
            let events: Vec<(Event<ModelOp>, Cut)> = events
                .into_iter()
                .zip(clashes)
                .filter(|((event, _), clash)| *clash || self.unseen(event))
                .map(|(event, _)| event)
                .collect();
            let attested = self.attest(&events);
            for ((event, cut), attestation) in events.into_iter().zip(attested) {
                self.admit(Held {
                    from: from.to_string(),
                    event,
                    resolver: resolver.clone(),
                    cut,
                    name: attestation.digest,
                    authorship: attestation.authorship,
                    fenced: false,
                    cause: String::new(),
                    listed: false,
                });
            }
            // This frame may lift a fence (a survivor's tie) or make a waiting event ready.
            self.drain();
            self.prune_cuts();
            self.count();
            return Ok(());
        }
        // Off, a governed event's cut is not read: the event is taken as before.
        match payload {
            Payload::Event(event) | Payload::Governed(event, _) => {
                self.look(from, std::slice::from_ref(&event), &resolver);
                // Its own event is dropped: the Tcsb panics on it.
                if event.id().origin_id() != self.replica.id() {
                    self.count_drops(once((event.id().origin_id(), &event)), &resolver);
                    self.operations.push(event.op().clone());
                    self.receive(event, resolver);
                    self.record_delivered(false);
                }
            }
            Payload::Batch(batch) | Payload::GovernedBatch(batch, _) => {
                let (sent, version) = (batch.events().len(), batch.version().clone());
                self.compare(from, &version);
                self.look(from, batch.events(), &resolver);
                self.let_go_at(&version);
                // The Tcsb reads a batch's origins through the frame's member table.
                let events: Vec<Event<ModelOp>> = batch
                    .into_events()
                    .into_iter()
                    .filter(|event| resolver.resolve(event.id().idx()) != Some(self.replica.id()))
                    .collect();
                if sent > 0 && events.is_empty() {
                    return Ok(());
                }
                self.hold_frontier_before(version.origin_id(), &resolver);
                let authored = events
                    .iter()
                    .filter_map(|event| Some((resolver.resolve(event.id().idx())?, event)));
                let taken = self.taken(authored.clone(), &resolver);
                self.count_drops(authored, &resolver);
                self.operations
                    .extend(events.iter().map(|event| event.op().clone()));
                let batch = Batch::new(events, version);
                self.replica
                    .receive_batch(BatchMessage::new(batch, resolver.clone()));
                self.arrive(taken, &resolver);
                self.record_delivered(false);
                self.hold_frontier();
            }
            Payload::Since(_) => return Err(format!("a frontier from {from} is not an event")),
        }
        Ok(())
    }

    fn frontier(&self) -> Opaque {
        let message = self.replica.since();
        let version = message.since().version();
        let table = version.resolver();
        // A waiting event is not asked for again, as one in the inbox is not.
        let waiting = self.replica.waiting.keys().filter_map(|(origin, seq)| {
            let idx = table.get(&ReplicaId::from(origin.as_str()))?;
            Some(EventId::new(idx, *seq, table.clone()))
        });
        #[allow(clippy::mutable_key_type)]
        let mut except = message.since().except().clone();
        except.extend(waiting);
        // Only what may be sent: a peer asks back once for a number it sees here.
        let mut version = version.clone();
        version.set_by_idx(version.origin_idx(), self.sendable());
        let since = Since::new(version, except);
        self.message(Payload::Since(since), message.resolver())
    }

    fn ops_since(&mut self, frontier: Opaque) -> Result<Opaque, String> {
        let Message {
            payload: Payload::Since(since),
            resolver,
            ..
        } = self.read(frontier)?
        else {
            return Err("a frontier that is not a since".to_string());
        };
        // Signed, a request's version is under no signature.
        if !self.gate.as_ref().is_some_and(|gate| gate.signer.is_some()) {
            self.compare(&since.origin_id().0, since.version());
        }
        self.let_go_at(since.version());
        // With a part of the log whose rest is stable, a peer would have history and never
        // ask for the state again.
        if since.version().sum() == 0
            && self.replica.tcsb().last_stable_version().sum() > 0
            && let Some(why) = self.withheld()
        {
            return Err(why);
        }
        let answer = self.replica.pull(SinceMessage::new(since, resolver));
        self.record_members();
        let sendable = self.sendable();
        let me = self.replica.id();
        let batch = answer.batch().clone();
        let version = batch.version().clone();
        let events = batch
            .into_events()
            .into_iter()
            .filter(|event| event.id().origin_id() != me || event.id().seq() <= sendable);
        let payload = match &self.gate {
            None => Payload::Batch(Batch::new(events.collect(), version)),
            Some(gate) => {
                // Never a cut-less event: a peer would judge it at the wrong gref.
                let (events, cuts) = events
                    .filter_map(|event| {
                        let key = (event.id().origin_id().0.clone(), event.id().seq());
                        let cut = gate.cuts.get(&key)?.0.clone();
                        Some((event, cut))
                    })
                    .unzip();
                Payload::GovernedBatch(Batch::new(events, version), cuts)
            }
        };
        Ok(self.message(payload, answer.resolver()))
    }

    fn undelivered(&self, frontier: &Opaque) -> Result<Vec<(String, u64)>, String> {
        let Message {
            payload: Payload::Since(since),
            resolver,
            ..
        } = self.read(frontier.clone())?
        else {
            return Err("a frontier that is not a since".to_string());
        };
        let mut missing = Vec::new();
        for (idx, seq) in since.version().iter() {
            let id = resolver
                .resolve(idx)
                .ok_or("a malformed frontier: an entry past its member table")?;
            if seq > self.delivered(&id.0) {
                missing.push((id.0.clone(), seq as u64));
            }
        }
        Ok(missing)
    }

    fn progress(&self) -> Progress {
        let stability = self.replica.tcsb().stability();
        Progress {
            delivered: stability.delivered as u64,
            pending: stability.pending as u64,
            retained: stability.retained as u64,
        }
    }

    fn members(&self) -> Vec<String> {
        let message = self.replica.since();
        message
            .resolver()
            .into_vec()
            .into_iter()
            .map(|id| id.0)
            .collect()
    }

    fn has_history_from(&self, peer: &str) -> bool {
        self.replica.tcsb().has_history_for(peer)
    }

    fn read_state(&self) -> Value {
        ModelLog::query_state_json(&self.replica)
    }

    fn read_identified(&self) -> Value {
        ModelLog::query_identified_state_json(&self.replica)
    }

    /// Admits `requester` before the snapshot, as model_node does, so the
    /// snapshot's member table and every later message name the joiner. Under
    /// governance the table is the fold's, which names an admitted joiner.
    fn snapshot_for(&mut self, requester: &str) -> Option<Result<Opaque, String>> {
        if self.gate.is_none() {
            lock_interner(self.replica.tcsb().shared_interner())
                .intern(&ReplicaId::from(requester));
            self.record_members();
        }
        let mut snapshot = match serde_json::to_value(self.replica.snapshot()) {
            Ok(snapshot) => snapshot,
            Err(e) => return Some(Err(format!("the snapshot does not serialize: {e}"))),
        };
        if let Some(gate) = &self.gate {
            // Nothing waits at the joiner: carry no cut of an event past its delivered.
            let delivered = self.delivered_by_origin();
            let cuts: Vec<CarriedCut> = gate
                .cuts
                .iter()
                .filter(|((origin, seq), _)| *seq <= delivered.get(origin).copied().unwrap_or(0))
                .map(|((origin, seq), (cut, name))| {
                    (origin.as_str().into(), *seq, cut.clone(), *name)
                })
                .collect();
            snapshot[CUTS] = to_json(cuts);
        }
        Some(Ok(snapshot))
    }

    fn sync_body(&self, _log_id: &LogId) -> Opaque {
        self.frontier()
    }

    fn frontier_in(&self, since: &Opaque) -> Opaque {
        since.clone()
    }

    /// An `ops_since` answer is a batch already; a `submit_batch`'s events
    /// become one, with the last one's version and resolver. With no event to
    /// take (none given, or none decodes) it is an empty batch at this
    /// replica's version.
    fn batch_body(&self, _log_id: &LogId, payloads: &[Opaque]) -> Opaque {
        if let [answer] = payloads {
            return answer.clone();
        }
        let since = self.replica.since();
        let mut last = (since.since().version().clone(), since.resolver().clone());
        let mut events = Vec::with_capacity(payloads.len());
        let mut cuts = Vec::with_capacity(payloads.len());
        for payload in payloads {
            let Ok(Message {
                payload, resolver, ..
            }) = serde_json::from_value(payload.clone())
            else {
                continue;
            };
            let (event, cut) = match payload {
                // Under the gate a cut-less event would be refused whole.
                Payload::Event(event) if self.gate.is_none() => (event, None),
                Payload::Governed(event, cut) => (event, Some(cut)),
                _ => continue,
            };
            last = (event.version().clone(), resolver);
            events.push(event);
            cuts.extend(cut);
        }
        let (version, resolver) = last;
        let batch = Batch::new(events, version);
        let payload = if self.gate.is_some() {
            Payload::GovernedBatch(batch, cuts)
        } else {
            Payload::Batch(batch)
        };
        self.message(payload, &resolver)
    }

    fn batch_payloads(&self, batch: Opaque) -> Vec<Opaque> {
        vec![batch]
    }

    /// The log is exported before the requester is admitted, as model_node does.
    fn state_transfer(&mut self, requester: &str) -> Option<Result<(Opaque, LogPayload), String>> {
        if let Some(why) = self.withheld() {
            return Some(Err(why));
        }
        let mut exported = match serde_json::to_value(self.replica.log()) {
            Ok(exported) => exported,
            Err(e) => {
                return Some(Err(format!(
                    "this replica's log could not be serialised: {e}"
                )));
            }
        };
        let mut raw = serde_json::to_vec(&exported).expect("a JSON value serializes");
        let signed = self.gate.as_ref().is_some_and(|gate| gate.signer.is_some());
        if signed {
            // The text itself travels, so that what is hashed is what was sent.
            exported = Value::from(String::from_utf8(raw).expect("JSON is UTF-8"));
            raw = serde_json::to_vec(&exported).expect("a JSON value serializes");
        }
        let me = self.replica_id().to_string();
        if raw.len() > MAX_STATE_TRANSFER_LOG_BYTES {
            eprintln!(
                "[{me}] refusing a state transfer of log {} to {requester}: the log is {} bytes, \
                 ceiling is {MAX_STATE_TRANSFER_LOG_BYTES}",
                self.log,
                raw.len()
            );
            return Some(Err(format!(
                "this replica's log is {} bytes, above the {MAX_STATE_TRANSFER_LOG_BYTES} byte \
                 ceiling on one state transfer",
                raw.len()
            )));
        }
        eprintln!(
            "[{me}] serving a state transfer to {requester} for log {}: {} bytes",
            self.log,
            raw.len()
        );
        let mut snapshot = match self.snapshot_for(requester)? {
            Ok(snapshot) => snapshot,
            Err(e) => return Some(Err(e)),
        };
        if let (true, Some(text)) = (signed, exported.as_str()) {
            let Some(transfer) = self.sign_transfer(requester, &snapshot, text) else {
                return Some(Err(format!(
                    "this replica cannot sign a state transfer to {requester}: it holds no key, or an id is not a key's"
                )));
            };
            snapshot[TRANSFER] = transfer;
        }
        Some(Ok((snapshot, LogPayload::encode(exported, &raw))))
    }

    /// Whether the snapshot's member order disagrees with the table this
    /// replica shares with its node's other logs; an undecodable one is left
    /// to [`Self::adopt_transfer`] to refuse.
    fn reorders_members(&self, snapshot: &Opaque) -> bool {
        decode_remote::<StateSnapshot<ModelOp>>(snapshot).is_ok_and(|snapshot| {
            !lock_interner(self.replica.tcsb().shared_interner())
                .resolver()
                .agrees_with(snapshot.resolver())
        })
    }

    fn adopt_transfer(
        &mut self,
        from: &str,
        snapshot: Opaque,
        log: LogPayload,
    ) -> Result<(), String> {
        if let Some(full) = self.saving().and_then(|saving| saving.full) {
            return Err(format!("a state from {from} is not taken now: {full}"));
        }
        let (snapshot, state, cuts) = match self.read_transfer(from, snapshot, log) {
            Ok(read) => read,
            Err((check, why)) => {
                let Some(gate) = &mut self.gate else {
                    return Err(why);
                };
                let refused = format!("{check}: {why}");
                gate.transfers_refused += 1;
                gate.last_refused_transfer = Some(refused.clone());
                self.count();
                return Err(refused);
            }
        };
        self.replica.adopt(snapshot, state);
        // Adopting empties the inbox.
        self.arrived.clear();
        self.record_members();
        self.floored = false;
        // Adopting drops the mask, and the waiting events go with it: the carried cuts may put
        // the mask back, and every cut past the adopted delivered frontier goes (the adopted
        // outbox may hold the donor's pending events), so their resent copies are admitted again.
        self.replica.waiting.clear();
        let delivered = self.delivered_by_origin();
        if let Some(gate) = &mut self.gate {
            gate.masked.clear();
            gate.cuts.extend(cuts);
            gate.cuts
                .retain(|key, _| key.1 <= delivered.get(&key.0).copied().unwrap_or(0));
            self.drain();
            self.count();
        }
        self.hold_frontier();
        Ok(())
    }
}

impl Gated for InterpReplica {
    fn govern(&mut self, plane: SharedPlane, journal: SharedJournal) {
        self.gate = Some(Gate {
            plane,
            journal,
            authenticator: Box::new(Namer),
            held: BTreeMap::new(),
            cuts: HashMap::new(),
            masked: BTreeSet::new(),
            refused: 0,
            refusals: VecDeque::new(),
            dropped: [0; 2],
            last_drop: None,
            drop_logged: BTreeSet::new(),
            signer: None,
            expected_rules: None,
            transfers_refused: 0,
            last_refused_transfer: None,
        });
        self.count();
    }

    fn sign_as(&mut self, signer: ModelSigner) {
        if let Some(gate) = &mut self.gate {
            gate.authenticator = Box::new(signer.clone());
            gate.signer = Some(signer);
        }
    }

    fn expect_rules_digest(&mut self, digest: &str) {
        if let Some(gate) = &mut self.gate {
            gate.expected_rules = Some(digest.to_string());
        }
    }

    /// The table takes the fold's writers in the fold's order (self last when it
    /// is not one) while nothing here could be reordered; once history exists
    /// newly admitted writers are appended in that order. The fold's order is its
    /// BTreeMap's, by principal id: a writer whose id sorts before a member and is
    /// admitted once history exists is appended on old nodes but sorted in place on a
    /// fresh one, so "one order on every node" holds when admissions follow id order or
    /// the joiner adopts a snapshot (the Tcsb's resolvers cope with either order).
    fn refold(&mut self, others_hold: bool) {
        let Some(gate) = &self.gate else { return };
        let writers = fold_writers(&gate.plane);
        let fresh = !others_hold && self.progress() == Progress::default();
        let table = self.replica.tcsb().shared_interner().clone();
        if fresh {
            let mut order = writers;
            if !order.contains(self.replica.id()) {
                order.push(self.replica.id().clone());
            }
            let mut table = lock_interner(&table);
            if table.resolver().into_vec() != order {
                let mut fold = Interner::new();
                for id in &order {
                    fold.intern(id);
                }
                *table = fold;
            }
        } else {
            let mut locked = lock_interner(&table);
            for id in &writers {
                locked.intern(id);
            }
            drop(locked);
            // Workaround: pull() reaches Tcsb::sync_members, which grows the rows to the
            // table a sibling log may have grown; its batch is discarded.
            let since = self.replica.since();
            self.replica.pull(since);
        }
        self.record_members();
        self.drain();
        self.prune_cuts();
        self.count();
    }
}
