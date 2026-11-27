//! Generic network node for any Arachne-generated (or manually-written) CRDT.
//!
//! This module provides [`GenericNode`], which is parameterised with a single
//! log type `L` that implements [`IsLog`].
//!
//! The operation type `L::Update` must satisfy the transport bounds:
//! `Serialize + DeserializeOwned + Clone + Debug + Send + 'static`
//!

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{Debug, Display};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering as AtomicOrdering};
use std::sync::mpsc::{self, Receiver, Sender};
#[cfg(feature = "test_utils")]
use std::sync::Mutex;
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard};
use std::thread;
use std::time::{Duration, Instant};

use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::json;

use crate::message::{BatchMessage, EventMessage};
#[cfg(not(feature = "crypto"))]
use moirai_governance::Namer;
#[cfg(feature = "crypto")]
use moirai_governance::{GovOp, ModelSigner, PublicKey, ReplicaKeypair, Signature};
use moirai_governance::{GovernanceError, SharedPlane, SignedGovOp};
use moirai_protocol::broadcast::batch::Batch;
use moirai_protocol::broadcast::internalizer::{lock_interner, Interner, SharedInterner};
use moirai_protocol::broadcast::tcsb::StateSnapshot;

use crate::log_id::LogId;
use moirai_protocol::governance::admission::AdmissionOracle;
use moirai_protocol::governance::gref::Gref;
use moirai_protocol::governance::hash::Hash as GovHash;
use moirai_protocol::governance::signature::EventAuthenticator;
use moirai_protocol::replica::{IssueError, ReplicaIdx};
use moirai_protocol::state::log::IsLog;

use crate::any_transport::AnyTransport;
use crate::dashboard::{now_ms, DashboardConfig, DashboardSink, EventRecord, SnapshotRecord};
#[cfg(feature = "crypto")]
use crate::discovery::MembershipIdentity;
use crate::discovery::{Discovery, DiscoveryConfig};
use crate::governance_api::{self, Submitted};
use crate::query::QueryableLog;
use crate::state_transfer::{
    digest_of, fresh_nonce, key_bytes_of, LogPayload, StateFrame, TransferHeaderFn,
    TransferRefusal, TransferStatement, TransferableLog,
};
use crate::transport::{CrdtTransport, PeerId, TransportMessage, MAX_GOVERNANCE_BATCH};
use crate::HashMap;

/// A replica over the transport `MOIRAI_TRANSPORT` names: Zenoh when it is
/// unset or says `zenoh`, TCP routed per peer when it says `tcp`. The alias to
/// build a node with unless there is a reason not to.
pub type Node<L> = GenericNode<L, AnyTransport<<L as IsLog>::Update>>;

/// Former name of [`Node`], from when TCP was the only way to reach a peer.
#[deprecated(
    since = "0.1.0",
    note = "renamed to `Node`; the transport underneath is now a composite that routes each peer direct or relayed"
)]
pub type TcpNode<L> = Node<L>;

/// One hosted log together with its causal bookkeeping: the per-model bundle a
/// node keeps, which is not a peer, a process or a connection. See
/// [`GenericNode`].
pub use crate::log_replica::LogReplica;

/// What a governed log runs with: the node's one plane's admission gate, and
/// the authenticator that signs as the node's identity and verifies every
/// peer. See [`GenericNode::subscribe_to_plane`].
type LogGovernance<O> = (Box<dyn AdmissionOracle>, Box<dyn EventAuthenticator<O>>);

/// The application's registration hook: the operations that open a newly
/// created model's log, given its id and the descriptor it was registered
/// under. See [`GenericNode::enable_registration`].
pub type RegisterFn<O> = fn(&LogId, &ServedDescriptor) -> Vec<O>;

/// The application's intake guard: `Err(reason)` refuses an operation before a
/// registered log applies it. Handed the log's id and the descriptor the log
/// was registered under — the one `register` matched, never the caller's
/// claim — so a guard that checks the operation against that descriptor can
/// be a plain function pointer with no state of its own. See
/// [`GenericNode::enable_op_guard`].
pub type OpGuardFn<O> = fn(&LogId, &ServedDescriptor, &O) -> Result<(), String>;

/// The guard one log's intake runs, and the descriptor it hands the guard.
type IntakeGuard<O> = (OpGuardFn<O>, ServedDescriptor);

/// The application's description of one descriptor's text: the key it is
/// served under, the entry `GET /api/metamodels` lists for it, or the reason
/// the text is not a descriptor at all. See
/// [`GenericNode::enable_metamodel_upload`].
///
/// This is the whole of what `POST /api/metamodels` knows how to do with a
/// body. The node reads nothing inside the text — it cannot, and it must not:
/// what a descriptor means is the application's, and a key claimed by the
/// caller instead of computed from the bytes would be a caller naming its own
/// identity.
pub type DescribeFn = fn(&str) -> Result<ServedDescriptor, String>;

/// The application's name for the models created under a descriptor, or
/// `None` for none: a create mints `<hex>_<name>` from it through
/// [`LogId::generate_named`], and the bare `<hex>` without it. See
/// [`GenericNode::enable_model_naming`].
///
/// As with [`DescribeFn`], the node reads nothing inside the descriptor: the
/// name is whatever the application reads out of it.
pub type NameFn = fn(&ServedDescriptor) -> Option<String>;

/// The application's look inside a bound log: the text of the descriptor
/// the log was opened with, once the log carries one, or `None` while it
/// does not. The one a binding's key is checked against: a rebase (SI.14)
/// that put the log under another descriptor since is the log's own, and
/// the binding follows it through the descriptor in force that
/// [`GenericNode::enable_rebase`]'s hook reads, without being read as a
/// contradiction of the key.
///
/// The node calls this on every pass for each bound log it has not yet
/// compared with the model's own history — every join under a metamodel it
/// holds no descriptor for, and every other binding exactly once — and hands
/// whatever comes back to [`GenericNode::add_metamodel`],
/// which describes it through the application's own [`DescribeFn`] and so
/// re-derives the key from the bytes. As with [`DescribeFn`], the node reads
/// nothing inside the text: where a log keeps a descriptor, and whether it
/// keeps one at all, is the application's business.
///
/// See [`GenericNode::enable_descriptor_adoption`].
pub type AdoptFn<L> = fn(&LogReplica<L>) -> Option<String>;

/// The application's migration hook (SI.12): given a hosted log, the id
/// minted for its successor and the descriptor the successor is to be opened
/// under, the operation that cuts the source and the operations that open
/// and fill the successor, in that order; or the reason it refuses, in which
/// case nothing is written. See [`GenericNode::enable_migration`].
///
/// As with every other hook, the node reads inside neither the log nor the
/// operations: what a migration maps, and what it refuses, is the
/// application's.
pub type MigrateFn<L> = fn(
    &LogReplica<L>,
    &LogId,
    &ServedDescriptor,
) -> Result<(<L as IsLog>::Update, Vec<<L as IsLog>::Update>), String>;

/// The application's migration status of a hosted log, served verbatim on
/// `GET /api/model/{id}/migration`. See [`GenericNode::enable_migration`].
pub type MigrationFn<L> = fn(&LogReplica<L>) -> serde_json::Value;

/// The application's rebase hook (SI.14): given a hosted log, the revision of
/// its descriptor it is to be put under in place, and the names of what the
/// revision removes, the one operation that does so, written on the log
/// itself; or the reason it refuses, in which case nothing is written. See
/// [`GenericNode::enable_rebase`].
pub type RebaseFn<L> =
    fn(&LogReplica<L>, &ServedDescriptor, &[String]) -> Result<<L as IsLog>::Update, String>;

/// How many times the descriptor a hosted log is under has changed: a node
/// serves the model under the descriptor in force, and checks this number
/// on every pass to know when to look again. See
/// [`GenericNode::enable_rebase`].
pub type GenerationFn<L> = fn(&LogReplica<L>) -> u64;

/// The application's check of the operations only a migration writes:
/// `Err(reason)` refuses an adapter-submitted operation on any log, the
/// default log and logs with no binding included. See
/// [`GenericNode::enable_migration`].
pub type MigrationOnlyFn<O> = fn(&O) -> Result<(), String>;

/// How long a replica with no history waits on one donor before asking another,
/// and how long it waits before starting a fresh round once every peer has been
/// asked.
///
/// Asking once, on connect, is not enough, and not because the network is
/// unreliable. A peer that has written nothing yet has nothing to transfer and
/// says so; the replicas of a session that starts together are all in that
/// state until the first operation is applied, and the one that arrives second
/// must be able to ask again afterwards.
///
/// It is also what covers T5 — a donor that dies mid-transfer must not strand
/// the joiner. A donor that has said nothing by the time this elapses is passed
/// over for the next one, so silence costs one interval rather than the
/// session.
///
/// Same reasoning as P1-D9, where the node re-dials on every roster rather than
/// only on a changed one: a first attempt can legitimately fail, and gating the
/// retry on an event that will not recur reintroduces ask-once.
const STATE_TRANSFER_RETRY: Duration = Duration::from_secs(2);

/// Largest frame this node writes as one frame on purpose: a `Batch` frame
/// above it goes out one `Event` frame per event instead (see
/// `broadcast_batch`).
///
/// # Why there is one
///
/// It was the ceiling on one state transfer while a frame had to cross a
/// relay whole: `moirai-relay` reads at most `MAX_FRAME_BYTES = 1 MiB` as one
/// frame (`moirai-relay/src/main.rs`) and ends the session of a sender that
/// writes more. A relay session now carries any message as chunk frames
/// under that bound (`relay_transport.rs`, SI.13 D2), so the state transfer
/// has its own, larger ceiling, [`MAX_STATE_TRANSFER_LOG_BYTES`]. This one
/// stays the bound under which a batch is still one frame, so that a peer
/// that delivers it delivers the edit in one step.
const MAX_STATE_TRANSFER_BYTES: usize = 768 * 1024;

/// Largest serialised log this replica will put in a `StateResponse`, and
/// accept from one.
///
/// A bound on memory, not on frames: a relay session writes a message above
/// its frame bound as chunk frames under it, reassembled by the receiver
/// before the node sees the message (SI.13 D2), and a direct link reads a
/// frame of any length. So the logs of a 5,000-object model and of its copy
/// transfer whole (measured in SI.13's runs: 21 MB for the copy, 62 to 88 MB
/// for the cut source, whose stable prefix a delta sync cannot carry), and a
/// joiner of either no longer falls back to a delta sync.
///
/// The joiner inflates a payload up to this bound and no further
/// ([`LogPayload::decode_within`]): a payload a donor would refuse to send is
/// one a joiner should refuse to accept.
const MAX_STATE_TRANSFER_LOG_BYTES: usize = 128 * 1024 * 1024;

/// How long one pass of the event loop spends applying a migration's copy
/// once its answer has been sent (SI.13 D1): short, so that every request
/// the HTTP API sends the loop meanwhile is answered well inside its
/// deadline.
const COPY_STEP: Duration = Duration::from_millis(50);

/// How many of a copy's events go out in one batch while it is applied.
const COPY_BROADCAST_EVERY: usize = 512;

// Alias for these bounds, needed to transport operations over the network (e.g. via HTTP API).
pub trait NetworkOp: Serialize + DeserializeOwned + Clone + Debug + Send + 'static {}

impl<T> NetworkOp for T where T: Serialize + DeserializeOwned + Clone + Debug + Send + 'static {}

// =============================================================================
// GenericNode — one peer, its hosted logs, one transport, external adapters
// =============================================================================

/// A generic network node.
///
/// `L` is the CRDT **log** type (e.g. `JsonLog`).
/// `T` is the transport backend (e.g. [`CompositeTransport`](crate::composite::CompositeTransport)).
///
/// The [`Node`] type alias is the usual choice.
///
/// One node is one peer: one process, one transport, one HTTP server — and
/// one log per model it hosts, keyed by [`LogId`]. Each hosted log carries its
/// own causal bookkeeping ([`LogReplica`]: inbox, outbox, matrix clock),
/// because causal stability is per log. What the logs share is the member
/// table ([`SharedInterner`]), because that describes the session and not any
/// one model.
pub struct GenericNode<L: IsLog, T: CrdtTransport<Op = L::Update>>
where
    L::Update: NetworkOp,
{
    replica_id: String,
    /// The logs this node hosts, one per model.
    ///
    /// A node hosts a log only after [`host_log`] registered it (the
    /// constructor registers the default log); a frame for any other id is
    /// filtered and counted in `frames_not_hosted`, never adopted. Hosting on
    /// sight would let any peer spawn unbounded logs on every node.
    ///
    /// [`host_log`]: GenericNode::host_log
    logs: BTreeMap<LogId, HostedLog<L>>,
    /// The log named at start. The unscoped routes, [`apply_op`] and the
    /// dashboard read it.
    ///
    /// [`apply_op`]: GenericNode::apply_op
    default_log: LogId,
    /// The member table every hosted log indexes by. See [`SharedInterner`].
    interner: SharedInterner,
    /// Frames dropped because no hosted log carries their id.
    ///
    /// A filter, not a refusal. One session carries every model's traffic, so
    /// a node hosting one model of sixteen drops fifteen frames in sixteen,
    /// and on a multi-model session a flat zero is the suspicious reading. The
    /// counter is the whole observable: nothing is printed per frame, which
    /// would flood any such session. The refusal is the other counter,
    /// `foreign_log_refusals` inside each log — a frame handed to a log that
    /// does not own it, which is a dispatch defect and stays at zero once
    /// frames route by id.
    frames_not_hosted: u64,
    /// The ids of logs this node does not host, seen on a frame that was
    /// dropped. The counter above says how many frames went by; this says
    /// which models they belonged to, so a second editor can be offered a
    /// list to click rather than an id to retype.
    ///
    /// Ids only, and nothing more is knowable here: which metamodel a log is
    /// bound to lives in that log's first operation, which this node does not
    /// hold, and `L::Update` is opaque to this type anyway.
    ///
    /// An id leaves the set when [`host_log`] starts hosting it, so a model
    /// this node has joined stops being offered as one it could join.
    ///
    /// Not bounded: every id seen is remembered until it is hosted.
    ///
    /// [`host_log`]: GenericNode::host_log
    seen_not_hosted: BTreeSet<LogId>,
    transport: T,
    adapter_op_rx: Receiver<Intake<L::Update>>,
    adapter_op_tx: Sender<Intake<L::Update>>,
    /// Minted once per node process and the first half of every version this
    /// node serves; see [`version_of`]. A version is a count of deliveries,
    /// and a count restarts from zero with the process, so without this a
    /// version read from the previous process could name a different state
    /// of this one.
    ///
    /// [`version_of`]: GenericNode::version_of
    incarnation: String,
    ctrl_rx: Receiver<ControlCmd>,
    ctrl_tx: Sender<ControlCmd>,

    /// Optional callback to query a log's state as JSON.
    /// Set by `enable_state_query()` when `L: QueryableLog`.
    query_fn: Option<fn(&LogReplica<L>) -> serde_json::Value>,
    /// The same for the identified read, `GET /api/model/{id}/state/identified`;
    /// set beside `query_fn` by `enable_state_query()`.
    identified_query_fn: Option<fn(&LogReplica<L>) -> serde_json::Value>,
    /// The application's hook for lifting a descriptor out of a log that
    /// arrived with one, installed by [`Self::enable_descriptor_adoption`].
    ///
    /// `None` is the behaviour a node had before in full: a log joined under
    /// an unheld metamodel merges and reads out, and the descriptor never
    /// joins the served set, so `GET /api/model/{id}/metamodel` stays 404 for
    /// it for the node's whole life.
    adopt_fn: Option<AdoptFn<L>>,
    /// Bootnode poller, when `BOOTNODE_URL` was configured.
    ///
    /// `None` is the pre-phase-1 behaviour in full: peers come from `PEERS`,
    /// are dialled once, and nothing is ever discovered.
    discovery: Option<Discovery>,
    /// Serialise / rebuild the CRDT log, set by `enable_state_transfer()` when
    /// `L: TransferableLog`.
    ///
    /// `None` means this replica can neither serve nor accept a state
    /// transfer, and both paths degrade to `SyncRequest`. Same shape, and same
    /// reason, as `query_fn`: a hand-written log that is not serialisable must
    /// keep working.
    export_log: Option<fn(&L) -> serde_json::Value>,
    import_log: Option<fn(serde_json::Value) -> Option<L>>,
    /// The application's header hook, installed beside its import function by
    /// [`Self::enable_transfer_header`] (DT.20, note 28 section 3.6 step 9).
    /// A governed joiner without one refuses every transfer rather than skip
    /// the header check; a governed donor names the rules digest it reads.
    transfer_header_fn: Option<TransferHeaderFn<L>>,
    /// The metamodel descriptors this node serves, in the order the
    /// application gave them; see [`Self::serve_metamodels`]. Empty is the
    /// pre-existing behaviour in full: `GET /api/metamodel` answers 404
    /// exactly like any other unknown path.
    ///
    /// Shared with the HTTP thread, which reads it — a listing, a
    /// descriptor's text — on every request rather than from a snapshot taken
    /// when it spawned, because [`Self::add_metamodel`] can grow it while the
    /// node runs. Written from the event loop and from nowhere else.
    descriptors: Arc<RwLock<Vec<ServedDescriptor>>>,
    /// The application's description hook, installed by
    /// [`Self::enable_metamodel_upload`]; `None` until then, and
    /// `POST /api/metamodels` answers [`ServeRefused::NotEnabled`].
    describe_fn: Option<DescribeFn>,
    /// The application's two registration hooks, installed together by
    /// [`Self::enable_registration`]; `None` until then, and registration
    /// answers [`RegisterRefused::NotEnabled`].
    ///
    /// The first names the key a `metamodel_id` resolves to, which the node
    /// checks against the descriptors it holds. The second returns the
    /// operations that open a newly created model — its header — and is
    /// called on create only, never on join: the header travels with the
    /// log, and the creator writes it exactly once.
    descriptor_key_fn: Option<fn(&serde_json::Value) -> Option<String>>,
    register_fn: Option<RegisterFn<L::Update>>,
    /// The application's naming hook, installed by
    /// [`Self::enable_model_naming`]: the name a create gives the id it
    /// mints. `None` mints the bare form.
    name_fn: Option<NameFn>,
    /// The application's intake guard, installed by [`Self::enable_op_guard`]:
    /// consulted for every operation an adapter submits to a *registered*
    /// log, never for the default log and never for the opening operations
    /// `register_fn` writes. `None` guards nothing. What it protects is the
    /// application's business; the node knows nothing about the shape of an
    /// operation.
    op_guard_fn: Option<OpGuardFn<L::Update>>,
    /// The application's two migration hooks, installed together by
    /// [`Self::enable_migration`]; `None` until then, and both migration
    /// routes answer [`MigrateRefused::NotEnabled`].
    migrate_fn: Option<MigrateFn<L>>,
    migration_fn: Option<MigrationFn<L>>,
    /// The application's check of what only a migration writes, run on
    /// every adapter-submitted operation once [`Self::enable_migration`]
    /// installed it.
    migration_only_fn: Option<MigrationOnlyFn<L::Update>>,
    /// The application's rebase hooks, installed together by
    /// [`Self::enable_rebase`]; `None` until then, and a rebase answers
    /// [`MigrateRefused::NotEnabled`].
    rebase_fn: Option<RebaseFn<L>>,
    generation_fn: Option<GenerationFn<L>>,
    /// The descriptor in force in a log, which a confirmed binding follows;
    /// [`AdoptFn`]'s shape, read after a rebase rather than at the opening.
    in_force_fn: Option<AdoptFn<L>>,
    /// The copies this node planned, by the model each migrated (SI.13 D1):
    /// the successor, the operations still to apply, and how far it got.
    /// Kept once finished, without its plan, so the source's status goes on
    /// reporting it.
    copies: BTreeMap<LogId, CopyJob<L::Update>>,
    /// Outbound reporting, when `DASHBOARD_URL` was configured. `None` is the
    /// pre-existing behaviour in full: no thread, no request, and the delivery
    /// trace left switched off.
    dashboard: Option<DashboardSink<L::Update>>,
    /// The operations behind events not yet reported. Empty and untouched while
    /// `dashboard` is `None`.
    ops_by_event: OpsByEvent<L::Update>,
    last_report: Option<Instant>,
    last_state_render: Option<Instant>,
    started_at: Instant,
    /// The governance plane every hosted log is judged against, once
    /// [`subscribe_to_plane`] handed one over; `None` is the ungoverned node,
    /// whose logs run the always-admit default exactly as before.
    ///
    /// One plane per node, never one per log: every hosted log's gate reads
    /// this plane's oracle, whenever the log was hosted, so one governance
    /// operation is applied once and moves every log's gate.
    ///
    /// [`subscribe_to_plane`]: GenericNode::subscribe_to_plane
    plane: Option<SharedPlane>,
    /// The key every hosted log signs its own operations with, when the node
    /// has one; `None` on a governed node is an observer that signs nothing
    /// and still verifies every peer.
    #[cfg(feature = "crypto")]
    identity: Option<ReplicaKeypair>,
    /// The optional key for local governance decisions, separate from the
    /// identity that signs model operations and membership announcements.
    #[cfg(feature = "crypto")]
    governance_admin: Option<ReplicaKeypair>,
    /// The plane's apply count as of this node's last drain of its logs. See
    /// [`GenericNode::follow_governance`].
    governance_seen: u64,
    #[cfg(feature = "crypto")]
    history_dir: Option<std::path::PathBuf>,
    #[cfg(feature = "crypto")]
    histories: BTreeMap<LogId, Arc<std::sync::Mutex<crate::history::HistoryWriter>>>,
}

/// One hosted log and the bookkeeping that belongs to it rather than to the
/// node.
struct HostedLog<L: IsLog> {
    /// The log with its causal bookkeeping.
    replica: LogReplica<L>,
    /// Log of all operations delivered to this log (for the operations
    /// endpoint). Display only: it over-counts remote operations while both
    /// peers dial each other.
    operation_log: Vec<L::Update>,
    /// Operations *originated* here and accepted by the CRDT.
    ///
    /// Separate from `operation_log`, which counts deliveries. This one is
    /// exact, so `/api/metrics` can be trusted as a test oracle.
    local_ops: usize,
    /// Highest advertised sequences already asked back from each peer.
    /// An unchanged, undeliverable lead must not keep a sync exchange alive.
    ask_back_frontiers: BTreeMap<PeerId, BTreeMap<String, usize>>,
    /// Where this log stands with state transfer. Per log rather than per
    /// node, or a joiner of four models would ask one donor for one of them.
    transfer: TransferState,
    /// State transfers this log refused, by reason (DT.20, note 28 section
    /// 3.6). The one thing a refusal changes.
    transfer_refused: BTreeMap<&'static str, u64>,
    /// What the log was registered under, when it was registered at all: the
    /// default log has none.
    binding: Option<Binding>,
}

/// The metamodel a hosted log was registered under, as the application named
/// it. Opaque here: the key is whatever `descriptor_key_fn` answered and the
/// id is echoed back on `GET /api/models` verbatim.
///
/// A join by id alone names no metamodel, and its binding starts with no key
/// and a `metamodel_id` of `null`. It is still a binding, never the absence
/// of one: a log hosted with no binding is the default log's treatment and is
/// answered the node's first descriptor, which for a model is a guess (the
/// 2026-09-14 incident). The key is taken, once, from the descriptor the
/// model's own history carries, and `metamodel_id` becomes that descriptor's
/// listing entry; see [`GenericNode::resolve_bindings`].
#[derive(Debug, Clone)]
struct Binding {
    /// `None` only for a join by id alone whose history has not brought its
    /// descriptor yet: nothing was claimed, and nothing is known.
    key: Option<String>,
    metamodel_id: serde_json::Value,
    /// Whether this node holds the descriptor `key` names.
    state: BindingState,
    /// Whether the model's own history has been read against `key` yet.
    ///
    /// The key is the model's identity, and a binding is only a *claim* about
    /// it until the model itself is heard from: the log carries the
    /// descriptor it was opened with, and until that descriptor has been
    /// described and its key compared with this one, nothing here knows
    /// whether the claim is true. `false` at registration for a create and a
    /// join alike, and set once the comparison has been made — after which
    /// there is nothing left to compare: one log is opened under one
    /// metamodel, and the one way it changes afterwards, a rebase (SI.14),
    /// is the log's own, which the binding then follows (`generation`).
    ///
    /// It is what keeps [`GenericNode::resolve_bindings`] from describing
    /// every hosted model's descriptor on every pass of the event loop.
    confirmed: bool,
    /// The application's generation of the descriptor in force the binding
    /// follows ([`GenerationFn`]): a rebase puts the model under another
    /// descriptor, which the binding then follows (SI.14, M21). Zero for a
    /// log no rebase has moved.
    generation: u64,
}

/// Whether a bound log's metamodel is one this node can serve.
///
/// The three states are one distinction made twice: a log always has a
/// metamodel *key*, and this says whether the bytes behind it are here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BindingState {
    /// The descriptor was in the served set when the log was bound, or has
    /// been adopted into it since. Everything answers as it always has.
    ///
    /// Held is not the same as *checked*: the log was bound to a key this
    /// node happens to hold, which says nothing about the language the model
    /// is actually written in. `Binding::confirmed` is what carries that,
    /// and a held binding the model's own history contradicts becomes
    /// `Foreign` rather than staying here.
    Held,
    /// It is not, and the model's own history has not brought it yet.
    ///
    /// The log was joined by id under a metamodel this node holds no
    /// descriptor for, and it is hosted anyway, because a joined log carries
    /// its own metamodel in the operations it receives. Until one arrives the
    /// log has no semantics here, which every route it answers is written
    /// against: `GET /api/model/{id}/state` reads out an empty log,
    /// `POST /api/model/{id}/op` is refused by the log itself, and
    /// `GET /api/model/{id}/metamodel` looks `key` up among the served
    /// descriptors, finds none, and answers 404.
    ///
    /// A *create* is never pending. A new model's opening operations are
    /// written from the descriptor, so there is nothing to write them from,
    /// and `register` refuses it as it always has.
    ///
    /// A join by id alone is pending with no key at all: it claimed nothing,
    /// so the descriptor its history brings is not compared with anything and
    /// becomes its binding. It never becomes `Foreign`; a descriptor the
    /// application cannot describe leaves it here.
    Pending,
    /// The model brought a descriptor and it is not the one the log was
    /// joined under, or it is one the application will not serve.
    ///
    /// Reached from `Pending` — the log was joined under a metamodel this
    /// node holds no descriptor for and the model carries a different one —
    /// and from `Held` alike: a join names a digest this node happens to
    /// hold, which the node has no way to check at join time, and the
    /// model's own history is what checks it. Both are the same
    /// disagreement, and the second is the dangerous one, because everything
    /// answers normally until the history arrives.
    ///
    /// `GET /api/model/{id}/metamodel` answers 404 for a foreign binding,
    /// and does so for the reason rather than by accident: the key the log
    /// was bound under may well name a descriptor this node serves, and
    /// serving it would tell an editor the model is written in a language it
    /// is not. See [`BoundDescriptor::Disputed`].
    ///
    /// Terminal, and it exists so that a disagreement is reported once
    /// instead of on every pass of the event loop: one log is opened under
    /// one metamodel, so a descriptor that did not match will not be
    /// replaced by one that does; a rebase does not make a foreign binding
    /// follow it.
    Foreign,
}

impl<L: IsLog> HostedLog<L>
where
    L::Update: NetworkOp,
{
    fn new(replica: LogReplica<L>) -> Self {
        Self {
            replica,
            operation_log: Vec::new(),
            local_ops: 0,
            ask_back_frontiers: BTreeMap::new(),
            transfer: TransferState::default(),
            transfer_refused: BTreeMap::new(),
            binding: None,
        }
    }

    /// `true` while this log has delivered nothing at all.
    ///
    /// The whole precondition for adopting a donor's state wholesale, in one
    /// place, because it is checked twice: once when deciding what to ask a peer
    /// for, and again when a response arrives — several donors can answer the
    /// same request, and the second answer must not undo the first.
    ///
    /// Deliberately *not* "and knows no other replica", which the plan proposed
    /// and which does not work: a peer's `SyncRequest` is internalised, so being
    /// asked for a delta adds the asker to the member set. A replica that has
    /// merely been spoken to would then look like one with history, and — as
    /// measured — a joiner would receive its donors' state transfers and
    /// silently discard every one of them. Knowing who the members are is not
    /// history. Having delivered something is.
    fn has_no_history(&self) -> bool {
        self.replica.stability().delivered == 0
    }

    /// `true` while this log holds nothing at all: nothing delivered, nothing
    /// waiting in its inbox, nothing retained in its outbox.
    ///
    /// Stricter than [`has_no_history`], and the condition a *sibling* must
    /// meet before another log may adopt a donor's ordering: `Tcsb` re-seats
    /// a clock on a rebuilt member table only while its inbox and outbox are
    /// empty (`follow_shared_interner`), and a frame received but not yet
    /// deliverable sits in both with `delivered` still at zero. M-E3's first
    /// run found the gap: two of five replicas joining sixteen models died at
    /// that assertion, each holding one such frame in a sibling log while a
    /// donor's snapshot for another log arrived.
    ///
    /// A log whose gate holds an operation it has not delivered holds work
    /// indexed by the member table too: a governance-held operation is in
    /// neither the inbox nor the outbox, and its clock would be re-seated
    /// under it like any other's (DT.13, rule R5).
    ///
    /// [`has_no_history`]: HostedLog::has_no_history
    fn holds_nothing(&self) -> bool {
        let stability = self.replica.stability();
        stability.delivered == 0
            && stability.pending == 0
            && stability.retained == 0
            && stability.held == 0
    }
}

/// What the hosted-log map costs in memory, for M-E2 of the model plane's
/// validation plan: the deep size of every hosted log with the member table
/// counted once however many logs hold its handle, and the check that they
/// do hold one handle rather than one table each.
///
/// Behind `test_utils` because it is a measurement surface and not a node
/// capability; `experiments/mp2-dispatch-cost/` in the vault holds its one caller.
#[cfg(feature = "test_utils")]
mod cost {
    use std::sync::Arc;

    use deepsize::{Context, DeepSizeOf};

    use super::*;

    impl<L: IsLog> DeepSizeOf for HostedLog<L>
    where
        L::Update: NetworkOp + DeepSizeOf,
    {
        /// The log's causal bookkeeping (inbox, outbox, matrix clock, the
        /// stable version, the log id, and the shared member table once per
        /// [`Context`]) beside the node-side records around it. The CRDT
        /// log's own heap is not walked: `POLog` carries no `DeepSizeOf`
        /// (`moirai-protocol/src/state/po_log.rs`, the derive is commented
        /// out), and M-E2 reads empty logs, whose stable and unstable states
        /// have allocated nothing.
        fn deep_size_of_children(&self, context: &mut Context) -> usize {
            self.replica.id().len()
                + self.replica.tcsb().deep_size_of_children(context)
                + self.operation_log.deep_size_of_children(context)
                + self.ask_back_frontiers.deep_size_of_children(context)
                + self.transfer.deep_size_of_children(context)
                + self
                    .binding
                    .as_ref()
                    .map_or(0, |binding| binding.deep_size_of_children(context))
        }
    }

    impl DeepSizeOf for TransferState {
        fn deep_size_of_children(&self, context: &mut Context) -> usize {
            self.donor.deep_size_of_children(context)
                + self.donors_tried.deep_size_of_children(context)
        }
    }

    impl DeepSizeOf for Binding {
        /// `serde_json::Value` has no `DeepSizeOf`; its compact text is the
        /// floor of what it holds, and a binding is a few dozen bytes either
        /// way.
        fn deep_size_of_children(&self, context: &mut Context) -> usize {
            self.key.deep_size_of_children(context) + self.metamodel_id.to_string().len()
        }
    }

    /// What one entry of the hosted map holds: the key and the log, inline
    /// and on the heap, walked with the context the caller is charging.
    fn entry_size<L: IsLog>(log_id: &LogId, log: &HostedLog<L>, context: &mut Context) -> usize
    where
        L::Update: NetworkOp + DeepSizeOf,
    {
        std::mem::size_of::<LogId>()
            + log_id.deep_size_of_children(context)
            + std::mem::size_of::<HostedLog<L>>()
            + log.deep_size_of_children(context)
    }

    /// The entries of a hosted map as one walk, so an allocation two logs
    /// share — the member table — is charged once and not once per log.
    ///
    /// Charged entry by entry rather than through `BTreeMap`'s own
    /// `DeepSizeOf`, which amortises node storage at an assumed occupancy
    /// and so reports a one-entry map as smaller than its entry; here `m(1)`
    /// equals `s` by construction and the B-tree's node slack is the one
    /// thing left out, which is stated rather than estimated.
    struct Entries<'a, L: IsLog>(&'a BTreeMap<LogId, HostedLog<L>>);

    impl<L: IsLog> DeepSizeOf for Entries<'_, L>
    where
        L::Update: NetworkOp + DeepSizeOf,
    {
        fn deep_size_of_children(&self, context: &mut Context) -> usize {
            self.0
                .iter()
                .map(|(log_id, log)| entry_size(log_id, log, context))
                .sum()
        }
    }

    /// One entry on its own, walked with a fresh context.
    struct Entry<'a, L: IsLog>(&'a LogId, &'a HostedLog<L>);

    impl<L: IsLog> DeepSizeOf for Entry<'_, L>
    where
        L::Update: NetworkOp + DeepSizeOf,
    {
        fn deep_size_of_children(&self, context: &mut Context) -> usize {
            entry_size(self.0, self.1, context)
        }
    }

    impl<L: IsLog<Command = <L as IsLog>::Update>, T: CrdtTransport<Op = L::Update>> GenericNode<L, T>
    where
        L::Update: NetworkOp + DeepSizeOf,
    {
        /// The deep size of the hosted-log map, `m(N)` in the plan: every
        /// entry's key and log, inline and on the heap, the member table
        /// counted once.
        pub fn hosted_logs_deep_size(&self) -> usize {
            let entries = Entries(&self.logs);
            entries.deep_size_of() - std::mem::size_of_val(&entries)
        }

        /// The deep size of one hosted log's entry on its own, `s` in the
        /// plan when read at one hosted log: the member table is counted in
        /// it, once; `None` for an id this node does not host.
        pub fn hosted_log_deep_size(&self, log_id: &LogId) -> Option<usize> {
            self.logs.get_key_value(log_id).map(|(log_id, log)| {
                let entry = Entry(log_id, log);
                entry.deep_size_of() - std::mem::size_of_val(&entry)
            })
        }

        /// How many distinct member tables the hosted logs hold between
        /// them, by pointer identity of the handle: one, or the sharing the
        /// design promises has been lost.
        pub fn member_tables(&self) -> usize {
            let mut tables: Vec<*const Mutex<Interner>> = self
                .logs
                .values()
                .map(|log| Arc::as_ptr(log.replica.tcsb().shared_interner()))
                .chain(std::iter::once(Arc::as_ptr(&self.interner)))
                .collect();
            tables.sort_unstable();
            tables.dedup();
            tables.len()
        }
    }
}

/// One log's side of the state-transfer protocol. See [`STATE_TRANSFER_RETRY`].
#[derive(Debug, Default)]
struct TransferState {
    /// When the last `StateRequest` went out.
    last_request: Option<Instant>,
    /// The peer currently being asked for a state transfer, if any.
    ///
    /// `Some` means a request is outstanding and the deadline is running;
    /// `None` means the next pass may choose somebody. Cleared the moment a
    /// donor refuses, so a refusal costs a loop iteration rather than an
    /// interval.
    donor: Option<PeerId>,
    /// Peers already asked in the current round. A `Vec` because it is bounded
    /// by the member count and only ever scanned linearly.
    donors_tried: Vec<PeerId>,
    /// The nonce of the outstanding request, beside `donor` (DT.20, note 28
    /// section 3.3): one active request per log.
    nonce: Option<[u8; 32]>,
    /// On a governed node, the nonces this log's retry timer retired since
    /// its last adoption (or since it was hosted), so that a late answer to
    /// one is `stale_nonce` rather than `unsolicited`. Dropped at adoption.
    /// Always empty on an ungoverned node, which never reads it.
    retired: Vec<[u8; 32]>,
    /// The nonce the last adoption consumed, kept for as long as the log is
    /// hosted: a replay of the adopted answer is `stale_nonce` (note 28
    /// revision 3, note 33 finding 4).
    last_consumed: Option<[u8; 32]>,
}

impl TransferState {
    /// The asked donor and the nonce of the outstanding request, if any.
    fn outstanding(&self) -> Option<(PeerId, [u8; 32])> {
        Some((self.donor.clone()?, self.nonce?))
    }

    /// Retire the outstanding request. On a governed node its nonce is kept
    /// until the next adoption, so that a late answer to it is `stale_nonce`;
    /// only the retry timer, and `request_state_from` standing in for it, call
    /// this there (note 28 section 3.3). An ungoverned node never reads a
    /// nonce, so it keeps none: its log may stay empty for as long as it is
    /// hosted, and every retirement would otherwise grow the list.
    fn retire(&mut self, governed: bool) {
        self.donor = None;
        if let Some(nonce) = self.nonce.take() {
            if governed {
                self.retired.push(nonce);
            }
        }
    }

    /// Make `donor` the asked donor of a fresh request carrying `nonce`.
    fn ask(&mut self, donor: PeerId, nonce: [u8; 32], now: Instant) {
        self.donor = Some(donor);
        self.nonce = Some(nonce);
        self.last_request = Some(now);
    }

    /// Adoption consumed the outstanding request: keep its nonce as the last
    /// consumed one, and drop the retired ones and the round.
    fn consume(&mut self) {
        if let Some(nonce) = self.nonce.take() {
            self.last_consumed = Some(nonce);
        }
        self.donor = None;
        self.retired.clear();
        self.donors_tried.clear();
        self.last_request = None;
    }
}

/// The donor's delivered frontier as a snapshot states it: its own row, by
/// principal key, ascending, zero entries omitted (note 28 section 3.4 field 9
/// and section 3.6 step 10). `None` when a member with a non-zero count is not
/// named by a key.
fn frontier_of<O>(snapshot: &StateSnapshot<O>) -> Option<Vec<([u8; 32], u64)>> {
    let resolver = snapshot.resolver();
    let mut frontier = snapshot
        .delivered()
        .iter()
        .filter(|(_, seq)| *seq != 0)
        .map(|(idx, seq)| Some((key_bytes_of(resolver.resolve(idx)?.as_ref())?, seq as u64)))
        .collect::<Option<Vec<_>>>()?;
    frontier.sort_unstable();
    Some(frontier)
}

/// Why [`GenericNode::host_log`] declined.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostError {
    /// The node already hosts a log with this id.
    AlreadyHosted(LogId),
}

impl Display for HostError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AlreadyHosted(log_id) => write!(f, "log {log_id} is already hosted here"),
        }
    }
}

impl std::error::Error for HostError {}

/// A metamodel descriptor the node serves, as the application handed it over.
///
/// Opaque on purpose: the key and the listing entry are whatever the
/// application chose (a namespace URI, a digest), and the text is served
/// verbatim. `moirai-network` never reads inside any of them.
#[derive(Debug, Clone)]
pub struct ServedDescriptor {
    /// What a registration's `metamodel_id` resolves to through the
    /// application's `descriptor_key_fn`; a model is bound to this key.
    pub key: String,
    /// What `GET /api/metamodels` lists for it, verbatim. `Null` keeps the
    /// descriptor off the list.
    pub listing: serde_json::Value,
    /// The descriptor itself, served verbatim.
    pub text: String,
}

impl ServedDescriptor {
    /// A descriptor with no key and no listing: served on `GET /api/metamodel`
    /// and nowhere else, which is all a node before registration existed did.
    pub fn unlisted(text: String) -> Self {
        Self {
            key: String::new(),
            listing: serde_json::Value::Null,
            text,
        }
    }
}

/// What [`GenericNode::register`] answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Registered {
    /// The log the model lives in: minted here on a create, given on a join.
    pub model_id: LogId,
    /// `true` when this node created the model and wrote its opening
    /// operations; `false` when it joined one by id and wrote nothing.
    pub created: bool,
}

/// Why [`GenericNode::register`] declined.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegisterRefused {
    /// No registration hooks were installed; see
    /// [`GenericNode::enable_registration`].
    NotEnabled,
    /// The `metamodel_id` names no descriptor this node holds, on a *create*
    /// or in a form `descriptor_key_fn` cannot read at all. Refused before
    /// anything is hosted: a node cannot mint a model under a metamodel it
    /// does not hold, because the opening operations are written from the
    /// descriptor.
    ///
    /// A *join* under an unheld metamodel is not this: it is hosted with a
    /// pending binding, and the metamodel reaches the log with the model. See
    /// [`GenericNode::register`].
    UnknownMetamodel(serde_json::Value),
    /// The node already hosts a log with this id.
    AlreadyHosted(LogId),
    /// Capture could not be opened for a newly created model.
    History(String),
}

impl Display for RegisterRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotEnabled => write!(f, "model registration is not enabled on this node"),
            Self::UnknownMetamodel(id) => {
                write!(f, "this node holds no descriptor for metamodel {id}")
            }
            Self::AlreadyHosted(log_id) => write!(f, "model {log_id} is already hosted here"),
            Self::History(reason) => write!(f, "cannot capture model history: {reason}"),
        }
    }
}

impl std::error::Error for RegisterRefused {}

/// What [`GenericNode::add_metamodel`] answers: the descriptor as the
/// application described it, and whether this node had it already.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Served {
    /// The key the descriptor is served under, as the application's
    /// [`DescribeFn`] computed it.
    pub key: String,
    /// The entry `GET /api/metamodels` lists for it, verbatim.
    pub listing: serde_json::Value,
    /// `false` when the node already held this key and nothing changed.
    pub added: bool,
}

/// Why [`GenericNode::add_metamodel`] declined.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServeRefused {
    /// No description hook was installed; see
    /// [`GenericNode::enable_metamodel_upload`].
    NotEnabled,
    /// The application could not describe the text, and said why.
    Unreadable(String),
}

impl Display for ServeRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotEnabled => {
                write!(
                    f,
                    "adding a metamodel descriptor is not enabled on this node"
                )
            }
            Self::Unreadable(why) => write!(f, "not a descriptor this node can serve: {why}"),
        }
    }
}

impl std::error::Error for ServeRefused {}

/// Why [`GenericNode::migrate`] declined, or the migration status could not
/// be read. Nothing was written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MigrateRefused {
    /// No migration hooks, or no registration hooks, were installed; see
    /// [`GenericNode::enable_migration`].
    NotEnabled,
    /// The node does not host the model.
    NotHosted(LogId),
    /// The `metamodel_id` names no descriptor this node holds: the successor
    /// is opened from the descriptor, so it has to be here.
    UnknownMetamodel(serde_json::Value),
    /// The application refused the migration, and said why.
    Refused(String),
    /// The model is the successor of a copy this node is still writing
    /// (SI.13, M14): migrating it now would cut it short of the copy, so it
    /// can be migrated once the copy is whole. Says which copy and how far
    /// it got.
    CopyInProgress(String),
}

impl Display for MigrateRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotEnabled => write!(f, "model migration is not enabled on this node"),
            Self::NotHosted(log_id) => write!(f, "model {log_id} is not hosted here"),
            Self::UnknownMetamodel(id) => {
                write!(f, "this node holds no descriptor for metamodel {id}")
            }
            Self::Refused(why) => write!(f, "the migration was refused: {why}"),
            Self::CopyInProgress(why) => write!(f, "the migration was refused: {why}"),
        }
    }
}

impl std::error::Error for MigrateRefused {}

impl From<HostError> for RegisterRefused {
    fn from(error: HostError) -> Self {
        match error {
            HostError::AlreadyHosted(log_id) => Self::AlreadyHosted(log_id),
        }
    }
}

/// The operations behind recently delivered events, keyed `origin:seq`.
///
/// The delivery trace names *which* event a log resolved; it deliberately does
/// not carry the operation, because `moirai-protocol` has no serialisation
/// bound on it. The network layer does — every operation it sends or receives
/// has just been through serde — so the join happens here.
///
/// **Only operations this replica originated.** A remote delivery reports its
/// outcome without a payload, because the replica that originated it is
/// reporting the payload already and the dashboard joins the two by event id.
/// Keeping a copy on every replica would clone every operation N times to send
/// the same bytes N times, which is the one thing a monitoring path must not
/// do: measured, it was most of a 4% throughput regression.
///
/// Bounded and FIFO. An event whose operation has already been evicted is still
/// reported, without its payload: a feed missing a body is better than a buffer
/// that grows for as long as the replica runs.
///
/// Keyed by `origin:seq` alone because the delivery trace it is joined with
/// carries no log id. On a node hosting several logs one key can therefore
/// name one event per log, and the join is then by arrival order; the
/// dashboard reads the default log's state, so this is an imprecision of the
/// monitoring path and not of replication.
#[derive(Debug)]
struct OpsByEvent<O> {
    by_id: crate::HashMap<String, O>,
    order: std::collections::VecDeque<String>,
}

impl<O> Default for OpsByEvent<O> {
    fn default() -> Self {
        Self {
            by_id: crate::HashMap::default(),
            order: std::collections::VecDeque::new(),
        }
    }
}

impl<O> OpsByEvent<O> {
    /// Roughly one second of a busy rig at 100 operations per second, per
    /// replica. Reports flush several times a second, so nothing that is going
    /// to be reported is ever evicted first in practice.
    const CAPACITY: usize = 1024;

    fn remember(&mut self, key: String, op: O) {
        if self.by_id.contains_key(&key) {
            return;
        }
        if self.order.len() >= Self::CAPACITY {
            if let Some(oldest) = self.order.pop_front() {
                self.by_id.remove(&oldest);
            }
        }
        self.order.push_back(key.clone());
        self.by_id.insert(key, op);
    }

    fn take(&mut self, key: &str) -> Option<O> {
        self.by_id.remove(key)
    }
}

/// Who settles one submission: the event loop, by taking it before it
/// applies anything, or the adapter that submitted it, by abandoning it when
/// its caller can wait no longer. Exactly one of the two wins.
///
/// This is what makes a timeout an answer rather than a guess. Without it an
/// adapter that stopped waiting could only say "no reply yet", while the
/// submission sat in the channel and was applied afterwards: the caller was
/// told 504 about an operation the model then held, and abandoned the rest of
/// its edit. With it, an abandoned submission is never applied, so the 504 is
/// true, and a submission the loop has taken is always answered with what
/// the loop did, however long that took.
#[derive(Debug, Clone, Default)]
pub struct Claim(Arc<AtomicU8>);

impl Claim {
    const OPEN: u8 = 0;
    const TAKEN: u8 = 1;
    const ABANDONED: u8 = 2;

    /// The event loop's side: `true` when the submission is now the loop's
    /// to apply, `false` when its adapter abandoned it first.
    pub fn take(&self) -> bool {
        self.0
            .compare_exchange(
                Self::OPEN,
                Self::TAKEN,
                AtomicOrdering::AcqRel,
                AtomicOrdering::Acquire,
            )
            .is_ok()
    }

    /// The adapter's side: `true` when the submission will now never be
    /// applied, `false` when the loop has already taken it and will answer.
    pub fn abandon(&self) -> bool {
        self.0
            .compare_exchange(
                Self::OPEN,
                Self::ABANDONED,
                AtomicOrdering::AcqRel,
                AtomicOrdering::Acquire,
            )
            .is_ok()
    }
}

/// The reply handle of a control command that writes, carrying the
/// command's [`Claim`] (SI.13, M13).
///
/// A registration, a descriptor, a migration, a pause or a resume is settled
/// with the event loop as an operation is: the loop takes the claim before it
/// carries the command out, and the HTTP API abandons it when its caller can
/// wait no longer, so a command answered as not taken in time is never
/// carried out. The claim travels inside the reply handle rather than beside
/// it, so a command's variant keeps the fields it had, and `send` is
/// [`Sender::send`].
pub(crate) struct Claimed<T> {
    claim: Claim,
    sender: Sender<T>,
}

impl<T> Claimed<T> {
    /// A handle answering on `sender`, settled through `claim`.
    pub(crate) fn new(claim: Claim, sender: Sender<T>) -> Self {
        Self { claim, sender }
    }

    /// The event loop's side of the claim: `true` when the command is now
    /// the loop's to carry out, `false` when its adapter gave up on it first.
    pub(crate) fn take(&self) -> bool {
        self.claim.take()
    }

    /// Answer the command.
    pub(crate) fn send(&self, answer: T) -> Result<(), mpsc::SendError<T>> {
        self.sender.send(answer)
    }
}

/// What a rebase answers once this node has delivered it (SI.14, M15): the
/// model itself, under the revision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rebased {
    /// The model's id, which a rebase keeps.
    pub model_id: LogId,
}

/// What a migration answers once the cut is written (SI.13 D1): the
/// successor, and whether its copy was whole by the route's deadline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Migrated {
    /// The successor's id.
    pub model_id: LogId,
    /// `true` when every operation of the copy was applied before the
    /// answer; `false` when the event loop goes on applying it in later
    /// steps, or when it stopped.
    pub whole: bool,
    /// Why the copy stopped before the answer, when an operation of it was
    /// refused: the cut stands, and nothing more of the copy is applied.
    pub stopped: Option<String>,
}

/// A migration planned against this node's replica of a model, nothing of
/// it written yet: the successor, the cut, and the successor's operations.
struct MigrationPlan<O> {
    successor: LogId,
    key: String,
    metamodel_id: serde_json::Value,
    cut: O,
    ops: Vec<O>,
    /// When planning began.
    started: Instant,
    /// How long planning took.
    planned: Duration,
}

/// A copy this node planned (SI.13 D1): the successor and how far it got,
/// and, while it is still being written, the operations of its plan still
/// to apply. Once finished only the first four fields are kept, so the plan
/// and any operations it never applied are freed.
struct CopyJob<O> {
    successor: LogId,
    applied: usize,
    of: usize,
    /// Why the successor's intake refused an operation of the plan, which
    /// stops the copy. Not expected: the plan is the successor's own.
    failed: Option<String>,
    /// `None` once the copy is finished.
    writing: Option<Writing<O>>,
}

/// The part of a [`CopyJob`] kept only while it is being written.
struct Writing<O> {
    /// The operations of the plan still to apply, in order.
    pending: std::vec::IntoIter<O>,
    /// When the migration began, for the log lines that report it.
    started: Instant,
}

impl<O> CopyJob<O> {
    /// Whether nothing more will be applied.
    fn finished(&self) -> bool {
        self.applied == self.of || self.failed.is_some()
    }

    /// The progress a status reports under `copy`.
    fn progress(&self) -> serde_json::Value {
        let mut progress = json!({ "applied": self.applied, "of": self.of });
        if let Some(failed) = &self.failed {
            progress["failed"] = json!(failed);
        }
        progress
    }
}

/// One operation submitted by an adapter, with a oneshot reply channel.
pub struct OpEnvelope<O> {
    pub op: O,
    /// The log to apply to; `None` is the default log.
    pub log_id: Option<LogId>,
    /// Settles the race between the loop taking this and its adapter giving
    /// up on it. See [`Claim`].
    pub claim: Claim,
    pub reply: Sender<OpResult>,
}

/// A batch of operations submitted by an adapter: the operations one edit
/// produced, computed against one read of the model, to be applied in one
/// intake step. See [`GenericNode::submit_batch`].
pub struct BatchEnvelope<O> {
    pub ops: Vec<O>,
    /// The log to apply to; `None` is the default log.
    pub log_id: Option<LogId>,
    /// The version of the log the batch was computed against, as the state
    /// route served it; `None` applies the batch to whatever the log holds.
    pub base: Option<String>,
    /// See [`Claim`].
    pub claim: Claim,
    pub reply: Sender<BatchResult>,
}

/// What an adapter hands the event loop: one operation or one batch, on one
/// channel so that the loop takes them in the order they were submitted.
pub enum Intake<O> {
    Op(OpEnvelope<O>),
    Batch(BatchEnvelope<O>),
}

/// Control commands sent by external adapters (for example, HTTP).
pub(crate) enum ControlCmd {
    Pause {
        peer_id: String,
        reply: Claimed<OpResult>,
    },
    Resume {
        peer_id: String,
        reply: Claimed<OpResult>,
    },
    PauseAll {
        reply: Claimed<OpResult>,
    },
    ResumeAll {
        reply: Claimed<OpResult>,
    },
    Peers {
        reply: Sender<serde_json::Value>,
    },
    /// The default log's state, with the version it was read at.
    Query {
        reply: Sender<StateRead>,
    },
    Operations {
        reply: Sender<serde_json::Value>,
    },
    Metrics {
        reply: Sender<serde_json::Value>,
    },
    Leave {
        reply: Claimed<OpResult>,
    },
    /// The hosted models, for `GET /api/models`.
    Models {
        reply: Sender<serde_json::Value>,
    },
    /// `POST /api/models`. See [`GenericNode::register`].
    Register {
        model_id: Option<LogId>,
        metamodel_id: serde_json::Value,
        reply: Claimed<Result<Registered, RegisterRefused>>,
    },
    /// One model's state, with the version it was read at; `None` when the
    /// node does not host it.
    QueryLog {
        log_id: LogId,
        reply: Sender<Option<StateRead>>,
    },
    /// One model's identified state (`QueryableLog::query_identified_state_json`),
    /// with the version it was read at; `None` when the node does not host it.
    QueryLogIdentified {
        log_id: LogId,
        reply: Sender<Option<StateRead>>,
    },
    /// One model's counters; `None` when the node does not host it.
    LogMetrics {
        log_id: LogId,
        reply: Sender<Option<serde_json::Value>>,
    },
    /// One model's delivered frontier, by replica id (see
    /// `Replica::delivered_frontier`), taken in one pass of the event loop;
    /// `None` when the node does not host it.
    LogFrontier {
        log_id: LogId,
        reply: Sender<Option<Vec<(String, usize)>>>,
    },
    /// What one version capture is made of (DT.16), read in one pass of the
    /// event loop; `None` when the node does not host the log.
    #[cfg(feature = "crypto")]
    Capture {
        log_id: LogId,
        reply: Sender<Option<CaptureRead>>,
    },
    /// What to serve on one model's metamodel route: `None` when the node
    /// does not host it, and otherwise a [`BoundDescriptor`].
    Binding {
        log_id: LogId,
        reply: Sender<Option<BoundDescriptor>>,
    },
    /// `POST /api/metamodels`. See [`GenericNode::add_metamodel`].
    ///
    /// The descriptor list is the event loop's, like everything else the node
    /// holds, so the HTTP thread asks for the change rather than making it.
    AddMetamodel {
        text: String,
        reply: Claimed<Result<Served, ServeRefused>>,
    },
    /// Whether the node hosts a log.
    Hosts {
        log_id: LogId,
        reply: Sender<bool>,
    },
    /// `POST /api/model/{id}/migrate`. See [`GenericNode::migrate_by`].
    Migrate {
        log_id: LogId,
        metamodel_id: serde_json::Value,
        /// Until when the loop may go on applying the copy before it
        /// answers: the route's own deadline.
        deadline: Instant,
        reply: Claimed<Result<Migrated, MigrateRefused>>,
    },
    /// `POST /api/model/{id}/migrate` with `"strategy": "rebase"`. See
    /// [`GenericNode::rebase`].
    Rebase {
        log_id: LogId,
        metamodel_id: serde_json::Value,
        drops: Vec<String>,
        reply: Claimed<Result<Rebased, MigrateRefused>>,
    },
    /// `GET /api/model/{id}/migration`: the application's status of one
    /// hosted log.
    Migration {
        log_id: LogId,
        reply: Sender<Result<serde_json::Value, MigrateRefused>>,
    },
    /// `POST /api/governance`: the decoded operations, in input order. `None`
    /// back from a node without a plane. See
    /// [`GenericNode::submit_governance`].
    GovernanceSubmit {
        ops: Vec<Submitted>,
        reply: Claimed<Option<serde_json::Value>>,
    },
    /// A validated local admin decision, signed at the event loop's current
    /// heads and submitted through the same door as offline operations.
    #[cfg(feature = "crypto")]
    GovernanceAdmin {
        op: Box<GovOp>,
        reply: Claimed<Result<Option<serde_json::Value>, &'static str>>,
    },
    /// `GET /api/governance`; `None` without a plane.
    GovernanceView {
        reply: Sender<Option<serde_json::Value>>,
    },
    /// `GET /api/governance/export`; JSON text, or `None` without a plane.
    GovernanceExport {
        reply: Sender<Option<serde_json::Result<String>>>,
    },
    /// `GET /api/governance/ops/{hash}`; `None` without a plane.
    GovernanceOp {
        hash: GovHash,
        reply: Sender<Option<serde_json::Value>>,
    },
}

/// What `GET /api/model/{id}/metamodel` is to answer for one hosted log.
///
/// Three answers rather than the key alone, because "no key to serve" and
/// "no binding at all" are different questions with different answers, and
/// the first one is not always a key this node fails to find.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundDescriptor {
    /// Serve the descriptor this key names, and answer 404 when this node
    /// holds none: a binding nothing has contradicted.
    Key(String),
    /// A log hosted with no binding — the default log — which is answered
    /// the node's first descriptor, as `GET /api/metamodel` is.
    Unbound,
    /// The log was bound to one metamodel and the model is written in
    /// another, so this node serves no descriptor for it and says so with a
    /// 404.
    ///
    /// Its own answer rather than a missing key, because the key a wrong
    /// binding carries is very often one this node *does* hold — that is how
    /// the binding came to be held in the first place — and looking it up
    /// would answer a descriptor for a language the model is not written in.
    Disputed,
    /// The log was joined by id alone and its history has not brought its
    /// descriptor yet, so this node knows no metamodel for it and says so
    /// with a 404.
    ///
    /// Its own answer rather than [`Self::Unbound`], because the default
    /// log's answer, the node's first descriptor, is a guess for a model.
    Awaiting,
}

/// Result sent back to HTTP callers.
#[derive(Debug, Clone, Serialize)]
pub struct OpResult {
    pub success: bool,
    pub message: String,
}

/// A log's state as one read served it, and the version it was read at: the
/// two are taken in the same pass of the event loop, so the version names
/// exactly the state beside it. See [`GenericNode::version_of`].
#[derive(Debug, Clone)]
pub(crate) struct StateRead {
    pub state: serde_json::Value,
    pub version: String,
}

/// What `GET /api/model/{id}/capture` is made of (DT.16; note 27 section 4,
/// "one capture"): the state the state route serves, the delivered frontier
/// and the governance heads, all taken in the same pass of the event loop, so
/// the frontier counts exactly the events the state holds and the heads are
/// the ones the node held at that cut.
#[cfg(feature = "crypto")]
#[derive(Debug, Clone)]
pub(crate) struct CaptureRead {
    /// The state, as [`StateRead::state`].
    pub state: serde_json::Value,
    /// The delivered frontier, as `GET /api/model/{id}/version` serves it.
    pub frontier: Vec<(String, usize)>,
    /// The rules digest the model is bound to; `None` when the log has no
    /// binding to a key this node can name.
    pub rules_digest: Option<String>,
    /// The plane's session id, 64 lowercase hex; `None` on an ungoverned node.
    pub session: Option<String>,
    /// The plane's heads, 64 lowercase hex each.
    pub heads: Vec<String>,
    /// The key this node signs with; `None` for an observer.
    pub signer: Option<ReplicaKeypair>,
}

/// What became of a batch. See [`GenericNode::submit_batch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum BatchOutcome {
    /// Every operation was applied, in order, in one intake step.
    Applied,
    /// The log moved since the version the batch was computed against, and
    /// nothing was applied: read the model again and compute the batch
    /// again.
    Stale,
    /// An operation was refused. Those before it were applied — `applied`
    /// says how many, which is zero when the guard refused, since the guard
    /// is asked about the whole batch before anything is applied — and
    /// neither it nor any after it was.
    Refused,
    /// This node does not host the log.
    NotHosted,
}

/// The answer to one batch.
#[derive(Debug, Clone, Serialize)]
pub struct BatchResult {
    pub outcome: BatchOutcome,
    /// How many of the batch's operations were applied, counted from the
    /// first: all of them, none, or the prefix before a refusal.
    pub applied: usize,
    /// How many operations the batch held.
    pub of: usize,
    /// The index of the operation that was refused, when one was.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refused_at: Option<usize>,
    pub message: String,
    /// The log's version once the intake step is over: after the batch when
    /// it was applied, as it stood when it was not. `None` for a log this
    /// node does not host.
    pub version: Option<String>,
}

impl<L: IsLog<Command = <L as IsLog>::Update>, T: CrdtTransport<Op = L::Update>> GenericNode<L, T>
where
    L::Update: NetworkOp,
{
    fn unit_result_to_op_result<E: Display>(
        result: Result<(), E>,
        success_message: String,
        error_prefix: String,
    ) -> OpResult {
        match result {
            Ok(()) => OpResult {
                success: true,
                message: success_message,
            },
            Err(e) => OpResult {
                success: false,
                message: format!("{}: {}", error_prefix, e),
            },
        }
    }

    /// Create a node with the given transport.
    /// Transport-agnostic creator
    ///
    /// Mints a fresh [`LogId`] for the default log, which is right for the
    /// replica that creates a log and wrong for one joining a log that already
    /// exists — use [`with_transport_and_log_id`] wherever the log is shared.
    ///
    /// [`with_transport_and_log_id`]: GenericNode::with_transport_and_log_id
    pub fn with_transport(replica_id: String, members: &[&str], transport: T) -> Self {
        Self::with_transport_and_log_id(replica_id, members, transport, LogId::generate())
    }

    /// Create a node with the given transport, hosting the log named `log_id`
    /// as its default log.
    pub fn with_transport_and_log_id(
        replica_id: String,
        members: &[&str],
        transport: T,
        log_id: LogId,
    ) -> Self {
        let interner = Interner::new().into_shared();
        let replica: LogReplica<L> = LogReplica::bootstrap_with_log_id_and_interner(
            replica_id.clone(),
            members,
            log_id.clone(),
            interner.clone(),
        );
        let (adapter_op_tx, adapter_op_rx) = mpsc::channel();
        let (ctrl_tx, ctrl_rx) = mpsc::channel();

        Self {
            replica_id,
            logs: BTreeMap::from([(log_id.clone(), HostedLog::new(replica))]),
            default_log: log_id,
            interner,
            frames_not_hosted: 0,
            seen_not_hosted: BTreeSet::new(),
            transport,
            adapter_op_rx,
            adapter_op_tx,
            // Eight hex characters of a freshly minted id: random, and short
            // enough to read in a version beside the count it qualifies.
            incarnation: LogId::generate().as_str()[..8].to_string(),
            ctrl_rx,
            ctrl_tx,
            query_fn: None,
            identified_query_fn: None,
            adopt_fn: None,
            discovery: None,
            export_log: None,
            import_log: None,
            transfer_header_fn: None,
            descriptors: Arc::new(RwLock::new(Vec::new())),
            describe_fn: None,
            descriptor_key_fn: None,
            register_fn: None,
            name_fn: None,
            op_guard_fn: None,
            migrate_fn: None,
            migration_fn: None,
            migration_only_fn: None,
            rebase_fn: None,
            generation_fn: None,
            in_force_fn: None,
            copies: BTreeMap::new(),
            dashboard: None,
            ops_by_event: OpsByEvent::default(),
            last_report: None,
            last_state_render: None,
            started_at: Instant::now(),
            plane: None,
            #[cfg(feature = "crypto")]
            identity: None,
            #[cfg(feature = "crypto")]
            governance_admin: None,
            governance_seen: 0,
            #[cfg(feature = "crypto")]
            history_dir: None,
            #[cfg(feature = "crypto")]
            histories: BTreeMap::new(),
        }
    }

    /// Host one more log, with no history: the primitive behind registration.
    ///
    /// The log shares this node's member table and starts empty; if state
    /// transfer is enabled the event loop asks the connected peers for its
    /// state exactly as it does for the default log. A node hosts a log only
    /// through this call — never because a frame for the id arrived.
    ///
    /// On a governed node the log reads the node's plane and signs with its
    /// identity before it is hosted, so it never processes a frame ungoverned.
    pub fn host_log(&mut self, log_id: LogId) -> Result<(), HostError> {
        if self.logs.contains_key(&log_id) {
            return Err(HostError::AlreadyHosted(log_id));
        }
        let mut replica: LogReplica<L> = LogReplica::bootstrap_with_log_id_and_interner(
            self.replica_id.clone(),
            &[self.replica_id.as_str()],
            log_id.clone(),
            self.interner.clone(),
        );
        Self::govern(&mut replica, self.log_governance());
        self.seen_not_hosted.remove(&log_id);
        self.logs.insert(log_id, HostedLog::new(replica));
        Ok(())
    }

    /// Configure the key used only by the loopback governance admin routes.
    /// This does not change the node's model-signing identity or grant any
    /// authority to operations submitted through the offline route.
    #[cfg(feature = "crypto")]
    pub fn set_governance_admin_key(&mut self, key: ReplicaKeypair) {
        self.governance_admin = Some(key);
    }

    /// Capture newly created logs, and the default log only if it was minted
    /// here. Called after governance is installed and before any delivery.
    #[cfg(feature = "crypto")]
    pub fn enable_history(
        &mut self,
        dir: std::path::PathBuf,
        minted_default: bool,
    ) -> std::io::Result<()> {
        if self.plane.is_none() || self.identity.is_none() {
            return Err(std::io::Error::other(
                "history requires a governed signing identity",
            ));
        }
        self.history_dir = Some(dir);
        if minted_default {
            self.open_history(&self.default_log.clone())?;
        }
        Ok(())
    }

    #[cfg(feature = "crypto")]
    fn open_history(&mut self, log_id: &LogId) -> std::io::Result<()> {
        use crate::history::{CaptureObserver, CapturingSigner, HistoryWriter};
        let Some(dir) = &self.history_dir else {
            return Ok(());
        };
        let identity = self
            .identity
            .clone()
            .ok_or_else(|| std::io::Error::other("history has no signer"))?;
        let plane = self
            .plane
            .clone()
            .ok_or_else(|| std::io::Error::other("history has no plane"))?;
        let writer = Arc::new(std::sync::Mutex::new(HistoryWriter::create(
            &dir.join(log_id.as_str()),
            log_id.as_str(),
            identity.clone(),
        )?));
        let log = self
            .logs
            .get_mut(log_id)
            .ok_or_else(|| std::io::Error::other("history log not hosted"))?;
        log.replica
            .set_authenticator(Box::new(CapturingSigner(ModelSigner::new(identity))));
        log.replica.set_delivery_observer(Box::new(CaptureObserver {
            writer: writer.clone(),
            plane,
            log_id: log_id.clone(),
        }));
        self.histories.insert(log_id.clone(), writer);
        Ok(())
    }

    /// These reads all run after effects on the same event-loop thread; a
    /// checkpoint never describes the pre-effect state of its final record.
    #[cfg(feature = "crypto")]
    fn history_context(
        &self,
        log_id: &LogId,
    ) -> std::io::Result<crate::history::CheckpointContext> {
        use crate::{history::CheckpointContext, version};
        let bad = || std::io::Error::other("history checkpoint context unavailable");
        let log = self.logs.get(log_id).ok_or_else(bad)?;
        let rules = match self.bound_descriptor(log_id) {
            Some(BoundDescriptor::Key(key)) => key_bytes_of(&key),
            // A minted default log has no registration binding; its Install
            // carries the descriptor, read through the existing header hook.
            Some(BoundDescriptor::Unbound) => self
                .transfer_header_fn
                .and_then(|hook| hook(log.replica.log()).retained_rules_digest),
            _ => None,
        }
        .ok_or_else(bad)?;
        let state = self.state_read(log_id).ok_or_else(bad)?.state;
        let frontier: Vec<_> = log
            .replica
            .delivered_frontier()
            .into_iter()
            .map(|(id, n)| (id, n as u64))
            .collect();
        let plane = self.plane.as_ref().ok_or_else(bad)?.read();
        let session = *plane.session_id().as_hash().as_bytes();
        let heads = plane.gref().heads().iter().map(|h| *h.as_bytes()).collect();
        let payload = version::payload_v1(
            log_id.as_str(),
            &version::hex(&rules),
            state.to_string().as_bytes(),
            &frontier,
            &version::hex(&session),
        )
        .map_err(|e| std::io::Error::other(e.to_string()))?;
        let version_digest = key_bytes_of(&version::version_digest(&payload)).ok_or_else(bad)?;
        let frontier = frontier
            .into_iter()
            .map(|(id, n)| Ok((key_bytes_of(&id).ok_or_else(bad)?, n)))
            .collect::<std::io::Result<Vec<_>>>()?;
        Ok(CheckpointContext {
            frontier,
            version_digest,
            rules_digest: rules,
            session,
            gov_heads: heads,
        })
    }

    #[cfg(feature = "crypto")]
    fn checkpoint_histories(&self, stopping: bool) {
        for (log_id, writer) in &self.histories {
            let mut writer = writer.lock().unwrap_or_else(|e| e.into_inner());
            if writer.is_broken() || (!stopping && !writer.due()) {
                continue;
            }
            let result = self
                .history_context(log_id)
                .and_then(|context| writer.checkpoint(&context));
            if let Err(error) = result {
                writer.stop();
                eprintln!("history {log_id}: checkpoint failed: {error}");
            }
        }
    }

    /// Put every log this node hosts, now and later, under one governance
    /// plane (ported from `eab1c73`, where the node hosted one log).
    ///
    /// Purely additive, like [`enable_discovery`]: not calling it leaves every
    /// log with the always-admit default. Call it once, before any frame, with
    /// the plane the roster has been applied to and pinned on: each hosted log
    /// gets the plane's oracle as its admission gate, which seats its
    /// denominators from the plane, and an authenticator that signs as
    /// `identity` and verifies every peer. A log hosted afterwards, by any
    /// path, gets the same before it is hosted.
    ///
    /// The identity is a parameter of this call rather than a second method,
    /// because installing one half of the pair is a deployment mistake nobody
    /// would notice: a node that verifies and does not sign is refused by every
    /// governed peer it writes to, and a node that signs and does not verify
    /// admits forgeries. `None` is the honest answer for an observer; it still
    /// checks its peers.
    ///
    /// [`enable_discovery`]: GenericNode::enable_discovery
    #[cfg(feature = "crypto")]
    pub fn subscribe_to_plane(&mut self, plane: SharedPlane, identity: Option<ReplicaKeypair>) {
        eprintln!(
            "[{}] governance on: session {}, signing {}",
            self.replica_id,
            plane.read().session_id().short(),
            identity
                .as_ref()
                .map_or_else(|| "off".to_owned(), |key| key.public().short())
        );
        self.identity = identity;
        self.adopt_plane(plane);
    }

    /// Put every log this node hosts, now and later, under one governance
    /// plane — the lite form, ported from `eab1c73`.
    ///
    /// The lite kernel holds no keys, so there is no identity to install: the
    /// authenticator is the [`Namer`], which names operations without
    /// attributing them.
    #[cfg(not(feature = "crypto"))]
    pub fn subscribe_to_plane(&mut self, plane: SharedPlane) {
        eprintln!(
            "[{}] governance on (lite): session {}, unsigned",
            self.replica_id,
            plane.read().session_id().short(),
        );
        self.adopt_plane(plane);
    }

    /// Hold `plane` and govern every log hosted so far with it.
    fn adopt_plane(&mut self, plane: SharedPlane) {
        self.governance_seen = plane.applied();
        self.plane = Some(plane);
        let hosted: Vec<LogId> = self.logs.keys().cloned().collect();
        for log_id in hosted {
            let governance = self.log_governance();
            if let Some(log) = self.logs.get_mut(&log_id) {
                Self::govern(&mut log.replica, governance);
            }
        }
    }

    /// The gate and the authenticator one hosted log runs with: the node's
    /// plane's oracle, which shares the plane rather than copying it, and the
    /// node's identity. `None` on an ungoverned node.
    fn log_governance(&self) -> Option<LogGovernance<L::Update>> {
        let plane = self.plane.as_ref()?;
        #[cfg(feature = "crypto")]
        let authenticator: Box<dyn EventAuthenticator<L::Update>> = Box::new(
            self.identity
                .clone()
                .map_or_else(ModelSigner::verifier, ModelSigner::new),
        );
        #[cfg(not(feature = "crypto"))]
        let authenticator: Box<dyn EventAuthenticator<L::Update>> = Box::new(Namer);
        Some((plane.oracle(), authenticator))
    }

    /// Install `governance` on `replica`; nothing on an ungoverned node.
    fn govern(replica: &mut LogReplica<L>, governance: Option<LogGovernance<L::Update>>) {
        if let Some((oracle, authenticator)) = governance {
            replica.set_governance(oracle, authenticator);
        }
    }

    /// Apply one governance operation for every log this node hosts (ported
    /// from `eab1c73`): one apply on the node's plane, then one drain of every
    /// hosted log, since an admission may count a principal and release work
    /// a gate was holding.
    ///
    /// Answers `Ok(false)` when this node has no plane, rather than failing: a
    /// governance operation reaching an ungoverned node is a deployment being
    /// rolled out, not an error.
    pub fn apply_governance(&mut self, op: SignedGovOp) -> Result<bool, GovernanceError> {
        let Some(plane) = &self.plane else {
            return Ok(false);
        };
        plane.apply(op)?;
        self.follow_governance();
        Ok(true)
    }

    /// Drain every hosted log if governance has moved since the node last
    /// looked (ported from `eab1c73`).
    ///
    /// One integer comparison on the common path, which is what makes it
    /// affordable once per loop iteration. The drain re-asks each gate about
    /// the operations its log is holding and the principals it is masking; it
    /// is `O(held)` and zero on a quiet log.
    fn follow_governance(&mut self) {
        let Some(plane) = &self.plane else {
            return;
        };
        let applied = plane.applied();
        if applied == self.governance_seen {
            return;
        }
        self.governance_seen = applied;
        for log in self.logs.values_mut() {
            log.replica.drain_ready();
        }
    }

    /// What `model_node` hands discovery for a membership head: the node's
    /// plane and signing key, `None` on an ungoverned node and on a governed
    /// node with no key, which has nothing to sign a head with.
    #[cfg(feature = "crypto")]
    pub fn membership_identity(&self) -> Option<MembershipIdentity> {
        Some(MembershipIdentity {
            plane: self.plane.clone()?,
            keypair: self.identity.clone()?,
        })
    }

    /// Note that an id was seen on a frame for a log this node does not host.
    /// Called beside every `frames_not_hosted` increment. See the field.
    fn note_not_hosted(&mut self, log_id: &LogId) {
        if !self.seen_not_hosted.contains(log_id) {
            self.seen_not_hosted.insert(log_id.clone());
        }
    }

    /// `true` when this node hosts the log named `log_id`.
    pub fn hosts(&self, log_id: &LogId) -> bool {
        self.logs.contains_key(log_id)
    }

    /// The hosted log named `log_id`, with its causal bookkeeping.
    pub fn hosted(&self, log_id: &LogId) -> Option<&LogReplica<L>> {
        self.logs.get(log_id).map(|log| &log.replica)
    }

    /// The ids of every log this node hosts, in id order.
    pub fn hosted_logs(&self) -> impl Iterator<Item = &LogId> {
        self.logs.keys()
    }

    /// Frames dropped because no hosted log carried their id. See the field.
    pub fn frames_not_hosted(&self) -> u64 {
        self.frames_not_hosted
    }

    /// The ids of logs this node does not host but has seen traffic for, in
    /// id order. See the `seen_not_hosted` field for what bounds it.
    pub fn seen_not_hosted(&self) -> impl Iterator<Item = &LogId> {
        self.seen_not_hosted.iter()
    }

    /// Start reporting to a dashboard.
    ///
    /// Purely additive, exactly like [`enable_discovery`]: not calling this
    /// leaves the replica as it was, with no thread, no outbound request, and
    /// the delivery trace switched off.
    ///
    /// [`enable_discovery`]: GenericNode::enable_discovery
    pub fn enable_dashboard(&mut self, config: DashboardConfig) {
        self.dashboard = Some(DashboardSink::spawn(config));
    }

    /// Serve `descriptor` verbatim on `GET /api/metamodel`.
    ///
    /// The one-descriptor form of [`serve_metamodels`]: the descriptor is
    /// unkeyed and unlisted, so no model can be registered under it. Purely
    /// additive, exactly like [`enable_dashboard`]: not calling this leaves
    /// the endpoint answering 404 as it always has. The HTTP adapter
    /// snapshots the descriptors when it spawns, so call this before
    /// [`start_http`].
    ///
    /// [`serve_metamodels`]: GenericNode::serve_metamodels
    /// [`enable_dashboard`]: GenericNode::enable_dashboard
    /// [`start_http`]: GenericNode::start_http
    pub fn serve_metamodel(&mut self, descriptor: String) {
        self.serve_metamodels(vec![ServedDescriptor::unlisted(descriptor)]);
    }

    /// Serve `descriptors`: the first on `GET /api/metamodel`, every listed
    /// one on `GET /api/metamodels`, and each on `GET /api/model/{id}/metamodel`
    /// for the models registered under its key. Replaces whatever was served
    /// before, which is what makes this the *start-up* call; while the node
    /// runs, [`add_metamodel`] adds one.
    ///
    /// [`add_metamodel`]: GenericNode::add_metamodel
    pub fn serve_metamodels(&mut self, descriptors: Vec<ServedDescriptor>) {
        *self.descriptors_mut() = descriptors;
    }

    /// The descriptors this node serves, for reading.
    fn descriptors(&self) -> RwLockReadGuard<'_, Vec<ServedDescriptor>> {
        self.descriptors
            .read()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// The descriptors this node serves, for writing. Called from the event
    /// loop and from the application's own thread before the node runs, never
    /// from the HTTP thread.
    fn descriptors_mut(&self) -> std::sync::RwLockWriteGuard<'_, Vec<ServedDescriptor>> {
        self.descriptors
            .write()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Install the application's description hook, which is what lets a
    /// descriptor be added while the node runs; see [`DescribeFn`] and
    /// [`add_metamodel`].
    ///
    /// Purely additive: without it `POST /api/metamodels` answers 501 and the
    /// node serves exactly the descriptors it was started with.
    ///
    /// [`add_metamodel`]: GenericNode::add_metamodel
    pub fn enable_metamodel_upload(&mut self, describe: DescribeFn) {
        self.describe_fn = Some(describe);
    }

    /// Install the application's hook for a descriptor that arrives inside a
    /// log, which is what makes a metamodel obtained by joining a model
    /// visible at this node's API; see [`AdoptFn`] and
    /// [`resolve_bindings`].
    ///
    /// Purely additive: without it a log joined under an unheld metamodel
    /// still merges and still reads out, and its binding simply stays pending
    /// for ever, so `GET /api/model/{id}/metamodel` keeps answering 404 for
    /// it. It needs [`enable_metamodel_upload`] as well, because adoption
    /// goes through [`add_metamodel`] and therefore through the application's
    /// own [`DescribeFn`], which is what re-derives the key from the bytes: a
    /// peer cannot install a descriptor under a key it does not hash to.
    ///
    /// [`resolve_bindings`]: GenericNode::resolve_bindings
    /// [`enable_metamodel_upload`]: GenericNode::enable_metamodel_upload
    /// [`add_metamodel`]: GenericNode::add_metamodel
    pub fn enable_descriptor_adoption(&mut self, adopt: AdoptFn<L>) {
        self.adopt_fn = Some(adopt);
    }

    /// Check every bound log against the descriptor the model itself
    /// carries, once the model carries one: serve it when this node did not
    /// have it, and mark the binding foreign when it is not the one the log
    /// was bound under.
    ///
    /// # Why a held binding is checked too
    ///
    /// A registration names a metamodel by key and the node has no way to
    /// check it at that moment: a join writes nothing and the log is empty,
    /// so there is nothing to check the key against. Whether this node
    /// happens to hold a descriptor under that key is a fact about *this
    /// node*, not about the model, and the two cases differ only in how long
    /// the mistake stays invisible. A key this node does not hold leaves the
    /// binding `Pending`, and every route says so: the model reads out empty,
    /// a local write is refused, `GET /api/model/{id}/metamodel` is 404. A
    /// key this node *does* hold binds straight to `Held`, and every route
    /// answers as though the binding were known to be right — including the
    /// metamodel route, which then serves a descriptor for a language the
    /// model is not written in, and an editor that types the model against
    /// it reports the model's own classes as unknown.
    ///
    /// So both are checked, against the same thing and by the same rule: the
    /// descriptor inside the model's own history, described through the
    /// application's [`DescribeFn`], which re-derives the key from the bytes.
    /// The key is compared and nothing inside either descriptor is read. A
    /// mismatch is `Foreign` in both directions, and `Foreign` is terminal.
    ///
    /// # What it costs per pass
    ///
    /// One `Option` clone per unconfirmed binding, and a description only
    /// when the model has brought a descriptor — after which the binding is
    /// confirmed and never looked at again. A model created here confirms on
    /// the pass after its opening operation; a model joined here confirms
    /// when its history lands. So the steady state is what it was: nothing
    /// but the filter, once per hosted log.
    fn resolve_bindings(&mut self) {
        let Some(adopt) = self.adopt_fn else {
            return;
        };
        let arrived: Vec<(LogId, Option<String>, BindingState, String)> = self
            .logs
            .iter()
            .filter_map(|(log_id, log)| {
                let binding = log.binding.as_ref().filter(|binding| match binding.state {
                    // A keyed pending binding is never confirmed and stays
                    // pending; a keyless one is confirmed, still pending,
                    // only when the descriptor it brought cannot be served.
                    BindingState::Pending => !binding.confirmed,
                    // Held is a claim until the model is heard from, and
                    // this is the hearing. Once.
                    BindingState::Held => !binding.confirmed,
                    BindingState::Foreign => false,
                })?;
                let text = adopt(&log.replica)?;
                Some((log_id.clone(), binding.key.clone(), binding.state, text))
            })
            .collect();
        for (log_id, key, was, text) in arrived {
            let outcome = self.add_metamodel(text);
            let Some(key) = key else {
                self.bind_to_history(&log_id, outcome);
                continue;
            };
            let state = match &outcome {
                Ok(served) if served.key == key => BindingState::Held,
                _ => BindingState::Foreign,
            };
            // Confirmed against the descriptor the log was opened with, and
            // left at generation zero: `follow_descriptors` below moves it
            // to the descriptor in force when a rebase was delivered first.
            if let Some(binding) = self
                .logs
                .get_mut(&log_id)
                .and_then(|log| log.binding.as_mut())
            {
                binding.state = state;
                binding.confirmed = true;
            }
            match outcome {
                // The model agrees with the key it was bound under. Said
                // out loud only when this node did not hold the descriptor
                // before, because that is the event: the language arrived.
                Ok(_) if state == BindingState::Held && was == BindingState::Held => {}
                Ok(served) if state == BindingState::Held => eprintln!(
                    "[{}] model {} brought its own metamodel {}: now served here",
                    self.replica_id, log_id, served.key
                ),
                Ok(served) if was == BindingState::Held => eprintln!(
                    "[{}] model {} was joined under metamodel {}, which this node holds, but \
                     the model is written in {}: the binding is wrong and this node serves no \
                     descriptor for the model",
                    self.replica_id, log_id, key, served.key
                ),
                Ok(served) => eprintln!(
                    "[{}] model {} was joined under metamodel {} and carries {} instead; \
                     its descriptor is not served for it",
                    self.replica_id, log_id, key, served.key
                ),
                Err(refused) => eprintln!(
                    "[{}] the descriptor model {} carries cannot be served here: {}",
                    self.replica_id, log_id, refused
                ),
            }
        }
        self.follow_descriptors();
    }

    /// Bind a log joined by id alone to the descriptor its own history
    /// brought, as `add_metamodel` described it: the key is the one the
    /// application derived from the bytes, and the listing entry becomes
    /// what `GET /api/models` names for the model. Nothing was claimed, so
    /// there is nothing to contradict. A descriptor that cannot be served
    /// leaves the binding pending, reported once.
    fn bind_to_history(&mut self, log_id: &LogId, outcome: Result<Served, ServeRefused>) {
        let Some(binding) = self
            .logs
            .get_mut(log_id)
            .and_then(|log| log.binding.as_mut())
        else {
            return;
        };
        binding.confirmed = true;
        match outcome {
            Ok(served) => {
                binding.key = Some(served.key.clone());
                binding.metamodel_id = served.listing;
                binding.state = BindingState::Held;
                eprintln!(
                    "[{}] model {} was joined by its id alone and brought its own metamodel {}: \
                     bound to it{}",
                    self.replica_id,
                    log_id,
                    served.key,
                    if served.added {
                        ", now served here"
                    } else {
                        ""
                    }
                );
            }
            Err(refused) => eprintln!(
                "[{}] model {} was joined by its id alone and carries a descriptor that cannot \
                 be served here, so it stays unbound: {}",
                self.replica_id, log_id, refused
            ),
        }
    }

    /// What `GET /api/model/{id}/metamodel` is to answer for one log:
    /// `None` when this node does not host it.
    fn bound_descriptor(&self, log_id: &LogId) -> Option<BoundDescriptor> {
        self.logs.get(log_id).map(|log| match &log.binding {
            None => BoundDescriptor::Unbound,
            // A foreign binding names a key this node may well hold — that
            // is how it came to be held — and serving it is the whole of
            // what this state exists to prevent.
            Some(binding) if binding.state == BindingState::Foreign => BoundDescriptor::Disputed,
            Some(binding) => match &binding.key {
                Some(key) => BoundDescriptor::Key(key.clone()),
                None => BoundDescriptor::Awaiting,
            },
        })
    }

    /// Serve one more descriptor, now: the primitive behind
    /// `POST /api/metamodels`.
    ///
    /// The text is handed to the application's [`DescribeFn`], which answers
    /// with the key and the listing entry or with the reason it will not.
    /// A key this node already holds changes nothing and is answered
    /// `added: false`, so posting the same descriptor twice — to a node, or
    /// to a node and then to its restarted self — is not an error.
    ///
    /// The model registered under the new key afterwards is registered by the
    /// path every other model takes: nothing here hosts a log.
    pub fn add_metamodel(&mut self, text: String) -> Result<Served, ServeRefused> {
        let describe = self.describe_fn.ok_or(ServeRefused::NotEnabled)?;
        let descriptor = describe(&text).map_err(ServeRefused::Unreadable)?;
        let mut descriptors = self.descriptors_mut();
        if descriptors.iter().any(|held| held.key == descriptor.key) {
            return Ok(Served {
                key: descriptor.key,
                listing: descriptor.listing,
                added: false,
            });
        }
        let served = Served {
            key: descriptor.key.clone(),
            listing: descriptor.listing.clone(),
            added: true,
        };
        descriptors.push(descriptor);
        drop(descriptors);
        eprintln!(
            "[{}] now serving metamodel descriptor {}",
            self.replica_id, served.key
        );
        Ok(served)
    }

    /// Install the application's registration hooks; see the fields.
    pub fn enable_registration(
        &mut self,
        descriptor_key_fn: fn(&serde_json::Value) -> Option<String>,
        register_fn: RegisterFn<L::Update>,
    ) {
        self.descriptor_key_fn = Some(descriptor_key_fn);
        self.register_fn = Some(register_fn);
    }

    /// Install the application's naming hook: a create under a held
    /// descriptor mints its model's id as `<hex>_<name>`, where the name is
    /// what `name` answers for that descriptor, filtered by
    /// [`LogId::from_bytes_named`]. See [`NameFn`].
    ///
    /// Purely additive, like [`enable_registration`]: without it, or when it
    /// answers `None`, a create mints the bare id as before. A join is never
    /// named here: its id is the caller's, whole.
    ///
    /// [`enable_registration`]: GenericNode::enable_registration
    pub fn enable_model_naming(&mut self, name: NameFn) {
        self.name_fn = Some(name);
    }

    /// Install the application's intake guard: `Err(reason)` from `guard`
    /// refuses an adapter-submitted operation on a registered log, and the
    /// caller is answered with a failed [`OpResult`] carrying the reason.
    /// The guard receives the log's id and the descriptor the log was
    /// registered under, and this node reads neither the operation nor the
    /// descriptor on its behalf.
    ///
    /// Purely additive, like [`enable_registration`]: without it every
    /// operation is applied as before. The default log is not guarded, and
    /// neither is a log hosted with no binding, nor the opening operations
    /// `register_fn` returns, which are applied before any adapter can reach
    /// the new log. Operations received from peers are never guarded: every
    /// honest peer ran its own guard at its own intake under the same
    /// descriptor, and a refusal on receive is what would let two replicas
    /// disagree.
    ///
    /// [`enable_registration`]: GenericNode::enable_registration
    pub fn enable_op_guard(&mut self, guard: OpGuardFn<L::Update>) {
        self.op_guard_fn = Some(guard);
    }

    /// Register a model: the primitive behind `POST /api/models`.
    ///
    /// Without a `model_id` this node *creates* the model: it mints a
    /// [`LogId`], hosts the log, and applies the opening operations the
    /// application's `register_fn` returns. With one it *joins*: it hosts the
    /// id with no history and writes nothing, and the event loop asks its
    /// peers for a state transfer as it does for any empty log. A join is
    /// refused when the id is hosted already.
    ///
    /// # The two answers to a metamodel this node holds no descriptor for
    ///
    /// They differ, and the asymmetry is the design's. A **create** is
    /// refused before anything is hosted, exactly as it always was: the
    /// opening operations are written from the descriptor by `register_fn`,
    /// and there is nothing to write them from. A **join** is hosted, with
    /// the binding left *pending*: the log carries its own metamodel in the
    /// operations it receives, so a joiner that hosts the empty log is a
    /// joiner that will hold the semantics as soon as the model's own history
    /// reaches it, by state transfer or by delta. Until then the log has no
    /// semantics here and refuses every local write on its own account.
    ///
    /// A `metamodel_id` `descriptor_key_fn` cannot read a key out of at all
    /// is refused either way: there would be nothing to bind to.
    ///
    /// # Neither answer is a check
    ///
    /// A join names a key, and this node cannot tell whether the model is
    /// written in it: the log is empty at that moment and there is nothing
    /// to compare. That is true of the key this node holds exactly as it is
    /// of the one it does not — the two differ in what the node can serve,
    /// not in what it knows. The check is
    /// [`resolve_bindings`](GenericNode::resolve_bindings), which runs when
    /// the model's own history brings the descriptor it was opened with.
    ///
    /// # A join by id alone
    ///
    /// A join whose `metamodel_id` is `null` names no metamodel, and the
    /// node picks none: the log is hosted with a keyless pending binding,
    /// and `resolve_bindings` binds it to the descriptor its own history
    /// carries, by delta or inside a donor's state transfer. Until then the
    /// listing names no metamodel for it and its metamodel route answers
    /// 404. A *create* with a `null` `metamodel_id` is refused as before.
    pub fn register(
        &mut self,
        model_id: Option<LogId>,
        metamodel_id: serde_json::Value,
    ) -> Result<Registered, RegisterRefused> {
        let (Some(descriptor_key), Some(register)) = (self.descriptor_key_fn, self.register_fn)
        else {
            return Err(RegisterRefused::NotEnabled);
        };
        if let (Some(log_id), serde_json::Value::Null) = (&model_id, &metamodel_id) {
            return self.join_by_id_alone(log_id.clone());
        }
        let unknown = || RegisterRefused::UnknownMetamodel(metamodel_id.clone());
        let key = descriptor_key(&metamodel_id).ok_or_else(unknown)?;
        let held = self
            .descriptors()
            .iter()
            .find(|held| held.key == key)
            .cloned();
        let (log_id, created) = match (model_id, &held) {
            (Some(log_id), _) => (log_id, false),
            (None, Some(held)) => (self.mint_model_id(held), true),
            // A create needs the descriptor in hand; a join does not.
            (None, None) => return Err(unknown()),
        };
        let descriptor = held;
        self.host_log(log_id.clone())?;
        let binding = Binding {
            key: Some(key),
            metamodel_id: metamodel_id.clone(),
            state: if descriptor.is_some() {
                BindingState::Held
            } else {
                BindingState::Pending
            },
            // Neither answer is checked yet, and holding the descriptor is
            // not a check: it says this node could serve that key, not that
            // the model is written in it. `resolve_bindings` does the
            // checking, once the model's own history is here to check
            // against — for a create too, whose opening operation carries
            // the descriptor it was written from.
            confirmed: false,
            generation: 0,
        };
        if let Some(log) = self.logs.get_mut(&log_id) {
            log.binding = Some(binding);
        }
        if let (true, Some(descriptor)) = (created, &descriptor) {
            #[cfg(feature = "crypto")]
            if let Err(error) = self.open_history(&log_id) {
                self.logs.remove(&log_id);
                return Err(RegisterRefused::History(error.to_string()));
            }
            for op in register(&log_id, descriptor) {
                let result = self.apply_op_to(&log_id, op);
                if !result.success {
                    eprintln!(
                        "[{}] an opening operation of model {} was refused: {}",
                        self.replica_id, log_id, result.message
                    );
                }
            }
        }
        eprintln!(
            "[{}] {} model {} under metamodel {}{}",
            self.replica_id,
            if created { "created" } else { "joined" },
            log_id,
            metamodel_id,
            if descriptor.is_some() {
                ""
            } else {
                ", whose descriptor this node does not hold: waiting for it to arrive with the model"
            }
        );
        Ok(Registered {
            model_id: log_id,
            created,
        })
    }

    /// Install the application's migration hooks (SI.12): `migrate` plans a
    /// migration of a hosted log, `status` reads one log's migration status,
    /// and `migration_only` refuses, at every adapter intake, the operations
    /// only a migration writes (a cut, say), so that no client can write
    /// one through `POST /api/model/{id}/op` or `/ops`, nor through the
    /// default log's routes. Needs [`Self::enable_registration`] too, whose
    /// key hook is what a migration's `metamodel_id` is resolved through.
    ///
    /// Purely additive: without it both migration routes answer 501 and
    /// nothing else changes.
    pub fn enable_migration(
        &mut self,
        migrate: MigrateFn<L>,
        status: MigrationFn<L>,
        migration_only: MigrationOnlyFn<L::Update>,
    ) {
        self.migrate_fn = Some(migrate);
        self.migration_fn = Some(status);
        self.migration_only_fn = Some(migration_only);
    }

    /// Install the application's rebase hooks (SI.14): `rebase` plans the
    /// rebase of a hosted log onto a revision of its descriptor, and
    /// `generation` tells the node when the descriptor a log is under has
    /// changed, which a rebase delivered from any replica does. Needs
    /// [`Self::enable_registration`] too, whose key hook resolves a rebase's
    /// `metamodel_id`, and [`Self::enable_descriptor_adoption`] with
    /// [`Self::enable_metamodel_upload`], through which a log's binding
    /// follows the descriptor in force: the model is listed under it, and
    /// served it on its metamodel route, on a node that did not hold it too.
    ///
    /// `in_force` reads the descriptor a log is under now, where the
    /// adoption hook ([`AdoptFn`]) reads the one it was opened with: a
    /// binding is confirmed against the latter, so a join under the opening
    /// descriptor's key that catches up past a rebase is not foreign, and
    /// then follows the former.
    ///
    /// Purely additive: without it a rebase answers 501 and nothing else
    /// changes.
    pub fn enable_rebase(
        &mut self,
        rebase: RebaseFn<L>,
        generation: GenerationFn<L>,
        in_force: AdoptFn<L>,
    ) {
        self.rebase_fn = Some(rebase);
        self.generation_fn = Some(generation);
        self.in_force_fn = Some(in_force);
    }

    /// Rebase a hosted model in place onto the revision `metamodel_id`
    /// names, removing what `drops` names: the primitive behind
    /// `POST /api/model/{id}/migrate` with `"strategy": "rebase"` (SI.14,
    /// M15).
    ///
    /// The application's hook plans it against this node's replica of the
    /// model; the operation is written on the model's own log and broadcast,
    /// and the model's binding follows the revision before this answers, so
    /// the first read after the answer lists the model under it. Refused,
    /// with nothing written, when the model is not hosted, when it is the
    /// successor of a copy this node is still writing, when the node holds
    /// no descriptor for `metamodel_id`, and when the hook or the model's
    /// own intake refuses.
    pub fn rebase(
        &mut self,
        log_id: &LogId,
        metamodel_id: serde_json::Value,
        drops: &[String],
    ) -> Result<Rebased, MigrateRefused> {
        let (Some(rebase), Some(descriptor_key)) = (self.rebase_fn, self.descriptor_key_fn) else {
            return Err(MigrateRefused::NotEnabled);
        };
        let Some(log) = self.logs.get(log_id) else {
            return Err(MigrateRefused::NotHosted(log_id.clone()));
        };
        if let Some(job) = self.copy_writing(log_id) {
            return Err(MigrateRefused::CopyInProgress(format!(
                "model {log_id} is a migration's copy still being written here ({} of {} \
                 operations): it can be migrated once its copy is whole",
                job.applied, job.of
            )));
        }
        let unknown = || MigrateRefused::UnknownMetamodel(metamodel_id.clone());
        let key = descriptor_key(&metamodel_id).ok_or_else(unknown)?;
        let held = self
            .descriptors()
            .iter()
            .find(|held| held.key == key)
            .cloned()
            .ok_or_else(unknown)?;
        let op = rebase(&log.replica, &held, drops).map_err(MigrateRefused::Refused)?;
        let event = self.apply_local(log_id, op).map_err(|reason| {
            MigrateRefused::Refused(format!(
                "the rebase was refused, so nothing was written: {reason}"
            ))
        })?;
        self.broadcast(TransportMessage::Event { event });
        self.follow_descriptors();
        eprintln!(
            "[{}] rebased model {} in place onto metamodel {}",
            self.replica_id, log_id, held.key
        );
        Ok(Rebased {
            model_id: log_id.clone(),
        })
    }

    /// Let every confirmed binding follow the descriptor its log has in
    /// force, once the application says it changed ([`GenerationFn`]): the
    /// log's own descriptor is served, and the binding takes its key and its
    /// listing entry (SI.14, M21). A binding the model's history
    /// contradicted stays foreign; a descriptor that cannot be served leaves
    /// the binding where it was, reported once.
    fn follow_descriptors(&mut self) {
        let (Some(adopt), Some(generation)) = (self.in_force_fn, self.generation_fn) else {
            return;
        };
        let moved: Vec<(LogId, u64, Option<String>)> =
            self.logs
                .iter()
                .filter_map(|(log_id, log)| {
                    let binding = log.binding.as_ref().filter(|binding| {
                        binding.confirmed && binding.state == BindingState::Held
                    })?;
                    let now = generation(&log.replica);
                    (now != binding.generation).then(|| (log_id.clone(), now, adopt(&log.replica)))
                })
                .collect();
        for (log_id, now, text) in moved {
            let outcome = text.map(|text| self.add_metamodel(text));
            let Some(binding) = self
                .logs
                .get_mut(&log_id)
                .and_then(|log| log.binding.as_mut())
            else {
                continue;
            };
            binding.generation = now;
            match outcome {
                Some(Ok(served)) => {
                    eprintln!(
                        "[{}] model {} is now under metamodel {}{}",
                        self.replica_id,
                        log_id,
                        served.key,
                        if served.added {
                            ", now served here"
                        } else {
                            ""
                        }
                    );
                    binding.key = Some(served.key);
                    binding.metamodel_id = served.listing;
                }
                Some(Err(refused)) => eprintln!(
                    "[{}] model {} is now under a descriptor that cannot be served here: {}",
                    self.replica_id, log_id, refused
                ),
                None => {}
            }
        }
    }

    /// The refusal of an adapter-submitted operation that only a migration
    /// writes; `Ok` when no migration hooks are installed.
    fn check_migration_only(&self, op: &L::Update) -> Result<(), String> {
        self.migration_only_fn.map_or(Ok(()), |check| check(op))
    }

    /// Migrate a hosted model to a new one under the descriptor
    /// `metamodel_id` names, and apply the whole copy before answering:
    /// [`Self::migrate_by`] with no deadline, which the route uses instead.
    ///
    /// Refused as [`Self::migrate_by`] is, and also when an operation of the
    /// copy was refused, which stopped it: the cut then stands, and the
    /// source's status reports the stop under `copy.failed`.
    pub fn migrate(
        &mut self,
        log_id: &LogId,
        metamodel_id: serde_json::Value,
    ) -> Result<LogId, MigrateRefused> {
        let plan = self.plan_migration(log_id, metamodel_id)?;
        let successor = self.begin_migration(log_id, plan)?;
        self.advance_copy(log_id, None);
        match self.copies.get(log_id).and_then(|job| job.failed.clone()) {
            Some(failed) => Err(MigrateRefused::Refused(format!(
                "the cut is written, but the copy into {successor} stopped: {failed}"
            ))),
            None => Ok(successor),
        }
    }

    /// Migrate a hosted model to a new one under the descriptor
    /// `metamodel_id` names: the primitive behind
    /// `POST /api/model/{id}/migrate` (SI.12, SI.13 D1).
    ///
    /// The application's hook plans it against this node's replica of the
    /// model, with a freshly minted id for the successor: the cut, and the
    /// successor's operations. The cut is written first and broadcast, so
    /// the model is frozen at the very read the copy was planned from and
    /// every replica learns of the successor from it; the successor is
    /// hosted, bound to the descriptor as a created model is, and its
    /// operations are then applied in order and broadcast as they are, until
    /// the copy is whole or `deadline` passes, whichever is first. The answer
    /// says which ([`Migrated::whole`]); past the deadline the event loop
    /// applies the rest in short steps ([`COPY_STEP`]), each followed by
    /// everything else the loop serves, and the source's status reports the
    /// progress under `copy` ([`Self::migration_status`]).
    ///
    /// The successor is hosted fresh and this node writes nothing else to it
    /// until the copy is whole (an adapter's write to it is refused
    /// meanwhile), so its `n`th operation is this node's event `n` on it: the
    /// plan's links among the copied objects name their targets by those
    /// events (`@<seq>.<step>`), which every replica resolves against the
    /// event's origin, this node.
    ///
    /// Refused, with nothing written, when the model is not hosted, when it
    /// is the successor of a copy this node is still writing (it can be
    /// migrated once that copy is whole), when the node holds no descriptor
    /// for `metamodel_id`, when the hook refuses, and when the model's own
    /// intake refuses the cut. Once the cut is written it stands: an
    /// operation of the plan the successor's intake refused would stop the
    /// copy, which the status then reports under `copy.failed` and the
    /// answer under [`Migrated::stopped`].
    pub fn migrate_by(
        &mut self,
        log_id: &LogId,
        metamodel_id: serde_json::Value,
        deadline: Instant,
    ) -> Result<Migrated, MigrateRefused> {
        let plan = self.plan_migration(log_id, metamodel_id)?;
        self.carry_out_migration(log_id, plan, deadline)
    }

    /// Write a planned migration and apply its copy until `deadline`: the
    /// part of [`Self::migrate_by`] that writes.
    fn carry_out_migration(
        &mut self,
        log_id: &LogId,
        plan: MigrationPlan<L::Update>,
        deadline: Instant,
    ) -> Result<Migrated, MigrateRefused> {
        let model_id = self.begin_migration(log_id, plan)?;
        let whole = self.advance_copy(log_id, Some(deadline));
        let job = self.copies.get(log_id);
        if let Some((job, writing)) = job.and_then(|job| Some((job, job.writing.as_ref()?))) {
            eprintln!(
                "[{}] answering the migration of model {} at its deadline: {} of {} operations \
                 copied, {} ms after it began",
                self.replica_id,
                log_id,
                job.applied,
                job.of,
                writing.started.elapsed().as_millis()
            );
        }
        let stopped = job.and_then(|job| job.failed.clone());
        Ok(Migrated {
            model_id,
            whole,
            stopped,
        })
    }

    /// Plan a migration against this node's replica of the model, writing
    /// nothing: the application's hook, with a freshly minted id for the
    /// successor. See [`Self::migrate_by`].
    fn plan_migration(
        &self,
        log_id: &LogId,
        metamodel_id: serde_json::Value,
    ) -> Result<MigrationPlan<L::Update>, MigrateRefused> {
        let (Some(migrate), Some(descriptor_key)) = (self.migrate_fn, self.descriptor_key_fn)
        else {
            return Err(MigrateRefused::NotEnabled);
        };
        let Some(log) = self.logs.get(log_id) else {
            return Err(MigrateRefused::NotHosted(log_id.clone()));
        };
        if let Some(job) = self.copy_writing(log_id) {
            return Err(MigrateRefused::CopyInProgress(format!(
                "model {log_id} is a migration's copy still being written here ({} of {} \
                 operations): it can be migrated once its copy is whole",
                job.applied, job.of
            )));
        }
        let unknown = || MigrateRefused::UnknownMetamodel(metamodel_id.clone());
        let key = descriptor_key(&metamodel_id).ok_or_else(unknown)?;
        let held = self
            .descriptors()
            .iter()
            .find(|held| held.key == key)
            .cloned()
            .ok_or_else(unknown)?;
        let successor = self.mint_model_id(&held);
        let started = Instant::now();
        let (cut, ops) =
            migrate(&log.replica, &successor, &held).map_err(MigrateRefused::Refused)?;
        Ok(MigrationPlan {
            successor,
            key,
            metamodel_id,
            cut,
            ops,
            started,
            planned: started.elapsed(),
        })
    }

    /// Host a planned migration's successor, write and broadcast the cut,
    /// and keep the successor's operations as a copy to apply. See
    /// [`Self::migrate_by`].
    fn begin_migration(
        &mut self,
        log_id: &LogId,
        plan: MigrationPlan<L::Update>,
    ) -> Result<LogId, MigrateRefused> {
        let MigrationPlan {
            successor,
            key,
            metamodel_id,
            cut,
            ops,
            started,
            planned,
        } = plan;
        self.host_log(successor.clone())
            .map_err(|error| MigrateRefused::Refused(error.to_string()))?;
        if let Some(log) = self.logs.get_mut(&successor) {
            log.binding = Some(Binding {
                key: Some(key),
                metamodel_id: metamodel_id.clone(),
                state: BindingState::Held,
                // Checked by `resolve_bindings` against the descriptor the
                // successor's first operation carries, as a create is.
                confirmed: false,
                generation: 0,
            });
        }
        let cut = match self.apply_local(log_id, cut) {
            Ok(cut) => cut,
            Err(reason) => {
                // Nothing was applied to the successor yet: dropping it drops
                // every trace of it.
                self.logs.remove(&successor);
                return Err(MigrateRefused::Refused(format!(
                    "the cut was refused, so nothing was written: {reason}"
                )));
            }
        };
        self.broadcast(TransportMessage::Event { event: cut });
        eprintln!(
            "[{}] migrated model {} to {} under metamodel {}: the cut is written, {} operations \
             to copy (planned in {} ms, cut in {} ms)",
            self.replica_id,
            log_id,
            successor,
            metamodel_id,
            ops.len(),
            planned.as_millis(),
            (started.elapsed() - planned).as_millis()
        );
        self.copies.insert(
            log_id.clone(),
            CopyJob {
                successor: successor.clone(),
                of: ops.len(),
                applied: 0,
                failed: None,
                writing: Some(Writing {
                    pending: ops.into_iter(),
                    started,
                }),
            },
        );
        Ok(successor)
    }

    /// Apply the copy of `source`'s migration, broadcasting its events as it
    /// goes, until it is whole or `until` passes; at least one operation
    /// when any is left, so a successor never waits a pass with no history.
    /// Answers whether the copy is whole.
    fn advance_copy(&mut self, source: &LogId, until: Option<Instant>) -> bool {
        let Some(mut job) = self.copies.remove(source) else {
            return true;
        };
        let Some(mut writing) = job.writing.take() else {
            let whole = job.applied == job.of;
            self.copies.insert(source.clone(), job);
            return whole;
        };
        let mut events = Vec::new();
        while !job.finished() {
            let Some(op) = writing.pending.next() else {
                break;
            };
            match self.apply_local(&job.successor, op) {
                Ok(event) => {
                    events.push(event);
                    job.applied += 1;
                }
                Err(reason) => {
                    eprintln!(
                        "[{}] the copy of model {} into {} stopped at operation {} of {}: {}",
                        self.replica_id,
                        source,
                        job.successor,
                        job.applied + 1,
                        job.of,
                        reason
                    );
                    job.failed = Some(format!(
                        "operation {} of {} was refused: {reason}",
                        job.applied + 1,
                        job.of
                    ));
                }
            }
            if events.len() >= COPY_BROADCAST_EVERY {
                self.broadcast_batch(std::mem::take(&mut events));
            }
            if until.is_some_and(|until| Instant::now() >= until) {
                break;
            }
        }
        self.broadcast_batch(events);
        let whole = job.applied == job.of;
        if whole {
            eprintln!(
                "[{}] the copy of model {} into {} is whole: {} operations, {} ms after the \
                 migration began",
                self.replica_id,
                source,
                job.successor,
                job.of,
                writing.started.elapsed().as_millis()
            );
        }
        if !job.finished() {
            job.writing = Some(writing);
        }
        self.copies.insert(source.clone(), job);
        whole
    }

    /// One step of every copy still being applied, [`COPY_STEP`] at most in
    /// all; called once per pass of the event loop.
    fn advance_copies(&mut self) {
        let open: Vec<LogId> = self
            .copies
            .iter()
            .filter(|(_, job)| !job.finished())
            .map(|(source, _)| source.clone())
            .collect();
        if open.is_empty() {
            return;
        }
        let until = Instant::now() + COPY_STEP;
        for source in open {
            self.advance_copy(&source, Some(until));
            if Instant::now() >= until {
                break;
            }
        }
    }

    /// Why an adapter may not write to `log_id` now: it is the successor of
    /// a copy this node is still applying, whose plan names its objects by
    /// this node's own events on it, in order.
    fn copy_in_progress(&self, log_id: &LogId) -> Option<String> {
        self.copy_writing(log_id).map(|job| {
            format!(
                "model {log_id} is a migration's copy still being written here ({} of {} \
                 operations): a local write waits until it is whole",
                job.applied, job.of
            )
        })
    }

    /// The copy this node is still writing into `log_id`, when `log_id` is
    /// the successor of one.
    fn copy_writing(&self, log_id: &LogId) -> Option<&CopyJob<L::Update>> {
        self.copies
            .values()
            .find(|job| job.successor == *log_id && !job.finished())
    }

    /// The application's migration status of a hosted log, with the progress
    /// of the copy this node planned of it, when it planned one, under
    /// `copy` (SI.13, M9).
    fn migration_status(&self, log_id: &LogId) -> Result<serde_json::Value, MigrateRefused> {
        let status = self.migration_fn.ok_or(MigrateRefused::NotEnabled)?;
        let log = self
            .logs
            .get(log_id)
            .ok_or_else(|| MigrateRefused::NotHosted(log_id.clone()))?;
        let mut answer = status(&log.replica);
        if let (Some(job), Some(fields)) = (self.copies.get(log_id), answer.as_object_mut()) {
            fields.insert("copy".to_string(), job.progress());
        }
        Ok(answer)
    }

    /// A fresh id for a model created under `descriptor`: named by the
    /// application's naming hook when it gives a name, bare otherwise.
    fn mint_model_id(&self, descriptor: &ServedDescriptor) -> LogId {
        match self.name_fn.and_then(|name| name(descriptor)) {
            Some(name) => LogId::generate_named(&name),
            None => LogId::generate(),
        }
    }

    /// Host `log_id` with a pending binding that names no metamodel; see
    /// [`Self::register`]. Writes nothing.
    fn join_by_id_alone(&mut self, log_id: LogId) -> Result<Registered, RegisterRefused> {
        self.host_log(log_id.clone())?;
        if let Some(log) = self.logs.get_mut(&log_id) {
            log.binding = Some(Binding {
                key: None,
                metamodel_id: serde_json::Value::Null,
                state: BindingState::Pending,
                confirmed: false,
                generation: 0,
            });
        }
        eprintln!(
            "[{}] joined model {} by its id alone: waiting for its own history to name its \
             metamodel",
            self.replica_id, log_id
        );
        Ok(Registered {
            model_id: log_id,
            created: false,
        })
    }

    /// The hosted models as `GET /api/models` lists them: every log, with the
    /// `metamodel_id` it was registered under or `null` for the default log.
    /// A model joined by its id alone is listed with `null` until its history
    /// names its metamodel, and with that descriptor's listing entry after.
    ///
    /// Beside them, under `seen`, the ids of logs this node does *not* host
    /// but has seen traffic for — an added key on an object that was already
    /// an object, so every parser reading `models` keeps working. Ids only,
    /// with no binding: see the `seen_not_hosted` field for why none is
    /// knowable here. The two lists are disjoint by construction, because
    /// hosting an id removes it from the set.
    fn models(&self) -> serde_json::Value {
        let models: Vec<serde_json::Value> = self
            .logs
            .iter()
            .map(|(log_id, log)| {
                json!({
                    "model_id": log_id.as_str(),
                    "metamodel_id": log
                        .binding
                        .as_ref()
                        .map(|binding| binding.metamodel_id.clone())
                        .unwrap_or(serde_json::Value::Null),
                })
            })
            .collect();
        let seen: Vec<&str> = self.seen_not_hosted.iter().map(LogId::as_str).collect();
        json!({ "models": models, "seen": seen })
    }

    /// Start discovering peers through a bootnode.
    ///
    /// Purely additive: not calling this leaves the node exactly as it was
    /// before phase 1. `PEERS` keeps working either way and takes effect
    /// immediately, so a static list and a discovered one compose — the static
    /// entries are simply already in the address book when the first roster
    /// arrives.
    pub fn enable_discovery(&mut self, config: DiscoveryConfig) {
        eprintln!(
            "[{}] discovery on: {} session `{}` as {} every {:?}",
            self.replica_id,
            config.bootnode_url,
            config.session,
            config.advertise_addr,
            config.interval
        );
        self.discovery = Some(Discovery::spawn(config));
    }

    /// The default log: the one named at start, which the unscoped routes
    /// serve.
    pub fn log_id(&self) -> &LogId {
        &self.default_log
    }

    /// Get a sender that can be used to submit ops from other threads.
    pub fn op_sender(&self) -> Sender<Intake<L::Update>> {
        self.adapter_op_tx.clone()
    }

    /// Start the optional HTTP API on the given port.
    ///
    /// The HTTP implementation lives in `http_api.rs` and communicates with the
    /// generic node through channels.
    pub fn start_http(&self, port: u16) {
        crate::http_api::start_http_api::<L::Update>(
            port,
            self.replica_id.clone(),
            self.default_log.clone(),
            self.adapter_op_tx.clone(),
            self.ctrl_tx.clone(),
            Arc::clone(&self.descriptors),
        );
    }

    /// [`start_http`], on a listener the caller has already bound.
    ///
    /// For a node started on port 0 (NW.02): the kernel chooses the port in
    /// the bind that keeps it, so the caller can say which before the API
    /// serves, and nobody can take the port in between. A request that
    /// arrives before this is called waits in the listener's backlog.
    ///
    /// [`start_http`]: GenericNode::start_http
    pub fn start_http_on(&self, listener: TcpListener) {
        crate::http_api::start_http_api_on::<L::Update>(
            listener,
            self.replica_id.clone(),
            self.default_log.clone(),
            self.adapter_op_tx.clone(),
            self.ctrl_tx.clone(),
            Arc::clone(&self.descriptors),
        );
    }

    /// Ask `peer` for everything this node has not seen yet, log by log.
    ///
    /// The single place that turns "we have a link to `peer`" into a history
    /// pull. Every path that needs one — an accepted `Hello`, a resumed peer, a
    /// freshly dialled peer — funnels through here, so the four copies of
    /// `since()` -> `SyncRequest` -> `send()` that used to exist cannot drift
    /// apart.
    fn request_sync(&mut self, peer: &PeerId) {
        // A log that has been in the session asks for the delta, which is
        // what its peers can actually answer from their outboxes. A log that
        // has not needs the compacted state as well, and asking for a delta
        // would get it a correct answer to the wrong question: an empty batch
        // from a healthy peer, because everything it needs has already been
        // pruned.
        //
        // It does not ask *here*, though. `poll_state_transfer` owns the
        // choice of donor and runs on every pass of the loop, so a new link
        // only has to exist; asking from both places is what used to make a
        // joiner receive one full transfer per peer and then a second round of
        // them, and decode every one to keep the first.
        let wants_delta: Vec<LogId> = self
            .logs
            .iter()
            .filter(|(_, log)| self.import_log.is_none() || !log.has_no_history())
            .map(|(id, _)| id.clone())
            .collect();
        for log_id in &wants_delta {
            self.request_delta_sync(log_id, peer);
        }
    }

    /// Ask `peer` for the events of `log_id` it holds above what this node has
    /// already delivered.
    ///
    /// Answered out of the peer's outbox, which `prune_outbox` keeps to exactly
    /// the events above its stable frontier. That is the right question for a
    /// log that has been in the session; it is the wrong one for a log that
    /// has not, which is what `StateRequest` is for.
    fn request_delta_sync(&mut self, log_id: &LogId, peer: &PeerId) {
        let Some(log) = self.logs.get(log_id) else {
            return;
        };
        let since = log.replica.since();
        let msg = TransportMessage::SyncRequest { since };
        if let Err(e) = self.transport.send(peer, msg) {
            eprintln!(
                "[{}] Failed to request sync from {}: {}",
                self.replica_id, peer, e
            );
        }
    }

    /// Ask `peer` for everything of `log_id`, compacted state included, under
    /// `nonce`, which the caller has made the log's outstanding request.
    fn request_state_transfer(&mut self, log_id: &LogId, peer: &PeerId, nonce: [u8; 32]) {
        let msg = TransportMessage::StateRequestFrame {
            id: self.replica_id.clone(),
            log_id: log_id.clone(),
            nonce,
        };
        if let Err(e) = self.transport.send(peer, msg) {
            eprintln!(
                "[{}] Failed to request a state transfer from {}: {}",
                self.replica_id, peer, e
            );
        }
    }

    /// Build the answer to a `StateRequest` from `requester` for `log_id`.
    ///
    /// The refusal below is the whole reason returning-member merge stays out
    /// of this phase rather than half-happening by accident. A requester this
    /// replica already has operations from is *returning* — evicted, or long
    /// partitioned — and it may hold operations the session has never seen.
    /// Adopting a snapshot is a replace, not a merge, so serving one would
    /// discard them silently. Refusing costs the requester one round trip and
    /// gives phase 3 a defined starting point.
    fn state_response_for(
        &self,
        requester: &str,
        log_id: &LogId,
        nonce: [u8; 32],
    ) -> TransportMessage<L::Update> {
        let Some(log) = self.logs.get(log_id) else {
            // Not a joiner of anything held here. Stamped with the default
            // log — the transport's contract is "the log the donor hosts" —
            // and the reason names the id asked for beside what is hosted,
            // because that line is the only symptom an operator gets and
            // either id alone is ungreppable on the other side.
            let hosted: Vec<&str> = self.logs.keys().map(LogId::as_str).collect();
            return TransportMessage::StateUnavailable {
                reason: format!(
                    "`{requester}` asked for log {log_id}, but this replica does not host \
                     it (it hosts {}); a state transfer never crosses logs",
                    hosted.join(", ")
                ),
                log_id: self.default_log.clone(),
            };
        };
        let ours = log_id.clone();
        // Two replicas that start together are both empty and both ask. Serving
        // an empty snapshot would work, but it would make one of them adopt the
        // other's index ordering for nothing; saying there is nothing to give
        // lets both fall back to a delta sync, which is the right shape for
        // peers that are equals rather than donor and joiner.
        if log.has_no_history() {
            return TransportMessage::StateUnavailable {
                reason: "this replica has no history to transfer".to_string(),
                log_id: ours,
            };
        }
        if log.replica.has_history_for(requester) {
            return TransportMessage::StateUnavailable {
                reason: format!(
                    "`{requester}` is a returning member, not a fresh one; merging its \
                     history with a snapshot is not implemented"
                ),
                log_id: ours,
            };
        }
        let Some(export) = self.export_log else {
            return TransportMessage::StateUnavailable {
                reason: "state transfer is not enabled on this replica".to_string(),
                log_id: ours,
            };
        };
        // The fourth refusal, and the only one that is about size rather than
        // eligibility. Serialising to measure is not waste: this is the same
        // work `transport.send` is about to do, and it is what keeps an
        // oversized answer from being discovered by the relay instead of here.
        let exported = export(log.replica.log());
        let raw = match serde_json::to_vec(&exported) {
            Ok(bytes) => bytes,
            Err(e) => {
                return TransportMessage::StateUnavailable {
                    reason: format!("this replica's log could not be serialised: {e}"),
                    log_id: ours,
                };
            }
        };
        let log_bytes = raw.len();
        if log_bytes > MAX_STATE_TRANSFER_LOG_BYTES {
            eprintln!(
                "[{}] refusing a state transfer of log {} to {}: the log is {} bytes, ceiling is {}",
                self.replica_id, ours, requester, log_bytes, MAX_STATE_TRANSFER_LOG_BYTES
            );
            return TransportMessage::StateUnavailable {
                reason: format!(
                    "this replica's log is {log_bytes} bytes, above the \
                     {MAX_STATE_TRANSFER_LOG_BYTES} byte ceiling on one state transfer"
                ),
                log_id: ours,
            };
        }
        // The size is the serialised log before compression: what the ceiling
        // above was checked against, and the one number that says whether a
        // transfer tracks its own log's size or the sum of everything hosted.
        eprintln!(
            "[{}] serving a state transfer to {} for log {}: {} bytes",
            self.replica_id, requester, ours, log_bytes
        );
        // Admit the requester before taking the snapshot. A `StateRequest` is
        // not a protocol message and interns nothing, so without this the
        // donor would go on stabilising, and naming in every message it sends,
        // a member list without the joiner. Another writer that learnt the
        // joiner only from the joiner's first edit would then have let its
        // stable version pass what the joiner adopted, and drop that edit as
        // stale. Interned here, the joiner is in the snapshot's member list,
        // its row of zeros holds this node's stable version at what it adopted,
        // and every later message of this node names it, so any writer takes
        // it in before it can deliver an edit made after the snapshot.
        //
        // The table is the node's, so every hosted log grows the row on its
        // next touch. A requester that never adopts this answer stays a silent
        // member and holds stability for good, as any silent member does.
        lock_interner(&self.interner).intern(&requester.into());
        let snapshot = log.replica.snapshot();
        let payload = LogPayload::encode(exported, &raw);
        // A governed donor with a key signs the exact bytes it sends (DT.20);
        // any other answer is unsigned and travels as the unsigned frame.
        match self.sign_transfer(requester, nonce, log_id, log, &snapshot, &raw) {
            Some((statement, signature, snapshot_bytes)) => {
                TransportMessage::StateResponseFrame(StateFrame {
                    statement: Some(statement),
                    signature: Some(signature),
                    snapshot_bytes,
                    log: payload.to_wire(),
                    log_id: ours,
                })
            }
            None => TransportMessage::StateResponse {
                snapshot,
                log: payload,
                log_id: ours,
            },
        }
    }

    /// The statement a governed donor with a key signs about one transfer, its
    /// signature, and the exact snapshot text it covers (DT.20, note 28
    /// section 3.4): every field taken here, in the pass that took the
    /// snapshot, after the requester was interned.
    ///
    /// `None`, and the answer travels unsigned, on an ungoverned node, on a
    /// governed node with no key, and for a requester or a member whose id is
    /// not a principal key: there is no statement to make about those, and a
    /// governed joiner refuses an unsigned answer.
    #[cfg(feature = "crypto")]
    fn sign_transfer(
        &self,
        requester: &str,
        nonce: [u8; 32],
        log_id: &LogId,
        log: &HostedLog<L>,
        snapshot: &StateSnapshot<L::Update>,
        log_bytes: &[u8],
    ) -> Option<(Vec<u8>, Vec<u8>, String)> {
        let plane = self.plane.as_ref()?;
        let identity = self.identity.as_ref()?;
        // The snapshot travels as the exact text this node hashes (note 28
        // section 3.5), so it is serialized once, here, and never again.
        let snapshot_bytes = serde_json::to_string(snapshot).ok()?;
        let (snapshot_sha256, snapshot_len) = digest_of(snapshot_bytes.as_bytes());
        let (log_sha256, log_len) = digest_of(log_bytes);
        let gref = plane.gref();
        let statement = TransferStatement {
            requester: key_bytes_of(requester)?,
            donor: *identity.public().as_bytes(),
            nonce,
            log_id: log_id.as_str().to_owned(),
            // What the donor's own log retains, read through the
            // application's hook; zeros when it has none, which no joiner's
            // header check accepts.
            rules_digest: self
                .transfer_header_fn
                .and_then(|hook| hook(log.replica.log()).retained_rules_digest)
                .unwrap_or([0; 32]),
            session: *plane.read().session_id().as_hash().as_bytes(),
            donor_heads: gref.heads().iter().map(|head| *head.as_bytes()).collect(),
            frontier: frontier_of(snapshot)?,
            snapshot_sha256,
            snapshot_len,
            log_sha256,
            log_len,
        };
        let bytes = statement.to_bytes();
        let signature = identity.sign(&bytes).to_bytes().to_vec();
        Some((bytes, signature, snapshot_bytes))
    }

    /// The lite build holds no keys, so its answers travel unsigned.
    #[cfg(not(feature = "crypto"))]
    fn sign_transfer(
        &self,
        _requester: &str,
        _nonce: [u8; 32],
        _log_id: &LogId,
        _log: &HostedLog<L>,
        _snapshot: &StateSnapshot<L::Update>,
        _log_bytes: &[u8],
    ) -> Option<(Vec<u8>, Vec<u8>, String)> {
        None
    }

    /// A state response for a hosted log, as it arrived from `from`.
    ///
    /// An ungoverned node adopts as before DT.20: whatever answer arrives for
    /// a log with no history, subject to the guards of [`Self::adopt_state`].
    /// A governed node first runs steps 1 to 12 of note 28 section 3.6
    /// ([`Self::verify_transfer`]) and refuses on the first that fails,
    /// changing nothing but the refusal count and writing nothing: the retry
    /// timer, not the refusal, sends the next request.
    fn receive_state(&mut self, log_id: &LogId, from: &PeerId, frame: StateFrame) {
        let Some(import) = self.import_log else {
            eprintln!(
                "[{}] {} sent a state transfer but this replica cannot accept one",
                self.replica_id, from
            );
            return;
        };
        if self.plane.is_some() {
            match self.verify_transfer(log_id, from, &frame, import) {
                Ok((snapshot, state)) => self.adopt_state(log_id, from, snapshot, state),
                Err(reason) => self.refuse_transfer(log_id, from, reason),
            }
            return;
        }
        match frame.into_unsigned() {
            Ok((snapshot, log, _)) => self.receive_unsigned_state(log_id, from, snapshot, log),
            Err(_) => {
                eprintln!(
                    "[{}] could not read the state transfer {} sent; falling back to a delta sync",
                    self.replica_id, from
                );
                self.request_delta_sync(log_id, from);
            }
        }
    }

    /// An answer with no statement, as the in-process `StateResponse` holds
    /// it. A governed node refuses it: it names no nonce, so it answers no
    /// request (note 28 section 3.6 step 1). An ungoverned node adopts it as
    /// before DT.20.
    fn receive_unsigned_state(
        &mut self,
        log_id: &LogId,
        from: &PeerId,
        snapshot: StateSnapshot<L::Update>,
        payload: LogPayload,
    ) {
        let Some(import) = self.import_log else {
            eprintln!(
                "[{}] {} sent a state transfer but this replica cannot accept one",
                self.replica_id, from
            );
            return;
        };
        if self.plane.is_some() {
            self.refuse_transfer(log_id, from, TransferRefusal::Unsolicited);
            return;
        }
        match payload
            .decode_within(MAX_STATE_TRANSFER_LOG_BYTES as u64)
            .and_then(|value| snapshot.resolver().with_members(|| import(value)))
        {
            Some(state) => self.adopt_state(log_id, from, snapshot, state),
            None => {
                eprintln!(
                    "[{}] could not decode the log {} sent; falling back to a delta sync",
                    self.replica_id, from
                );
                self.request_delta_sync(log_id, from);
            }
        }
    }

    /// The log a frame carries, parsed from its exact bytes and imported,
    /// detached, against the snapshot's members.
    fn import_transferred(
        frame: &StateFrame,
        snapshot: &StateSnapshot<L::Update>,
        import: fn(serde_json::Value) -> Option<L>,
    ) -> Option<L> {
        let bytes = frame.log_bytes(MAX_STATE_TRANSFER_LOG_BYTES as u64)?;
        let value = crate::json_decode::decode(&bytes)
            .map_err(|e| eprintln!("Refusing an unreadable transferred log: {e}"))
            .ok()?;
        snapshot.resolver().with_members(|| import(value))
    }

    /// Steps 1 to 12 of note 28 section 3.6, in that order, on a governed
    /// node: the answer to this node's own request, from the asked donor,
    /// signed by it over these exact bytes, for this log and this session,
    /// whose content agrees with the statement, the document's header and
    /// this node's plane. Nothing is installed or interned: the snapshot and
    /// the log come back detached, for [`Self::adopt_state`] to install.
    fn verify_transfer(
        &self,
        log_id: &LogId,
        from: &PeerId,
        frame: &StateFrame,
        import: fn(serde_json::Value) -> Option<L>,
    ) -> Result<(StateSnapshot<L::Update>, L), TransferRefusal> {
        let (Some(plane), Some(log)) = (self.plane.as_ref(), self.logs.get(log_id)) else {
            return Err(TransferRefusal::Unsolicited);
        };
        let transfer = &log.transfer;
        let statement = frame
            .statement
            .as_deref()
            .and_then(TransferStatement::from_bytes);

        // 1. The nonce, with revision 3's precedence. (a), a log this node
        //    does not host, never reaches here: it is counted in
        //    `frames_not_hosted`. An answer with no statement names no nonce.
        let nonce = statement.as_ref().map(|statement| statement.nonce);
        if nonce.is_some() && nonce == transfer.last_consumed {
            return Err(TransferRefusal::StaleNonce);
        }
        let Some((asked, outstanding)) = transfer.outstanding() else {
            return Err(TransferRefusal::Unsolicited);
        };
        // (f) An answer that carries no readable statement, while a request
        //     is outstanding, names no nonce, so it answers no request this
        //     node sent: `unsolicited` (DT.14), never `bad_signature`, which
        //     is step 5's verdict on a statement that is there.
        let Some(statement) = statement else {
            return Err(TransferRefusal::Unsolicited);
        };
        if statement.nonce != outstanding {
            return Err(if transfer.retired.contains(&statement.nonce) {
                TransferRefusal::StaleNonce
            } else {
                TransferRefusal::Unsolicited
            });
        }

        // 2. The asked donor, the requester, the log.
        if *from != asked || key_bytes_of(&asked) != Some(statement.donor) {
            return Err(TransferRefusal::WrongDonor);
        }
        if key_bytes_of(&self.replica_id) != Some(statement.requester) {
            return Err(TransferRefusal::WrongRequester);
        }
        if statement.log_id != log_id.as_str() {
            return Err(TransferRefusal::WrongLog);
        }

        // 3. The session this node's plane was built from.
        if statement.session != *plane.read().session_id().as_hash().as_bytes() {
            return Err(TransferRefusal::WrongSession);
        }

        // 4. The donor is a writer at this node's current heads.
        if !plane.read().admits_principal(&asked) {
            return Err(TransferRefusal::DonorNotAdmitted);
        }

        // 5. The donor's signature over the statement bytes as carried.
        Self::verify_statement_signature(
            &statement.donor,
            frame.statement.as_deref().unwrap_or_default(),
            frame.signature.as_deref(),
        )?;

        // 6. The exact snapshot bytes.
        if digest_of(frame.snapshot_bytes.as_bytes())
            != (statement.snapshot_sha256, statement.snapshot_len)
        {
            return Err(TransferRefusal::SnapshotMismatch);
        }

        // 7. The exact uncompressed log bytes, inflated under the bound.
        let log_bytes = frame
            .log_bytes(MAX_STATE_TRANSFER_LOG_BYTES as u64)
            .ok_or(TransferRefusal::LogMismatch)?;
        if digest_of(&log_bytes) != (statement.log_sha256, statement.log_len) {
            return Err(TransferRefusal::LogMismatch);
        }

        // 8. Both parse, from those same bytes, into detached values.
        let snapshot: StateSnapshot<L::Update> =
            crate::json_decode::decode(frame.snapshot_bytes.as_bytes())
                .map_err(|_| TransferRefusal::Unreadable)?;
        let state = Self::import_transferred(frame, &snapshot, import)
            .ok_or(TransferRefusal::Unreadable)?;

        // 9. The header, the rules and the table, through the application's
        //    hook on the detached log. No hook, no transfer: the header cannot
        //    be read, which the code set names `wrong_header_id`.
        let Some(hook) = self.transfer_header_fn else {
            eprintln!(
                "[{}] no transfer header hook is set; a governed node cannot check a transfer's header",
                self.replica_id
            );
            return Err(TransferRefusal::WrongHeaderId);
        };
        let header = hook(&state);
        if header.document_id.as_deref() != Some(log_id.as_str()) {
            return Err(TransferRefusal::WrongHeaderId);
        }
        match (header.retained_rules_digest, header.header_rules_digest) {
            (Some(retained), Some(named))
                if retained == named && retained == statement.rules_digest => {}
            _ => return Err(TransferRefusal::RulesMismatch),
        }
        //    And the rules digest the join was registered under, when the
        //    join named one (DT.14): a joiner that asked for a document under
        //    other rules does not take this one. A registered key that is not
        //    a rules digest cannot be compared, and is refused the same way.
        if let Some(registered) = log.binding.as_ref().and_then(|b| b.key.as_deref()) {
            if key_bytes_of(registered) != Some(statement.rules_digest) {
                return Err(TransferRefusal::RulesMismatch);
            }
        }
        if !header.table_matches {
            return Err(TransferRefusal::TableMismatch);
        }

        // 10. The frontier, from the snapshot's donor row.
        if frontier_of(&snapshot) != Some(statement.canonical_frontier()) {
            return Err(TransferRefusal::FrontierMismatch);
        }

        // 11. The effective mask, read as adoption reads it (an entry the
        //     list does not reach is counted), counts no row but this node's
        //     own and those this node's plane counts at its heads: its
        //     writers and, under DT.40's R1m-f-p, its pending invitees.
        {
            let governance = plane.read();
            let resolver = snapshot.resolver();
            let admitted = snapshot.admitted();
            for i in 0..resolver.len() {
                let counted = admitted.get(i).copied().unwrap_or(true);
                let Some(id) = resolver.resolve(ReplicaIdx(i)) else {
                    return Err(TransferRefusal::Unreadable);
                };
                if counted
                    && id.as_ref() != self.replica_id
                    && !governance.counts_principal(id.as_ref())
                {
                    return Err(TransferRefusal::MaskDisagrees);
                }
            }
        }

        // 12. Every suffix event under DT.18's v2 domain, with this log's id.
        if log.replica.refuted_in_suffix(&snapshot) > 0 {
            return Err(TransferRefusal::SuffixSignature);
        }
        Ok((snapshot, state))
    }

    /// Step 5: Ed25519 (pure) under `donor`'s key over `statement`.
    #[cfg(feature = "crypto")]
    fn verify_statement_signature(
        donor: &[u8; 32],
        statement: &[u8],
        signature: Option<&[u8]>,
    ) -> Result<(), TransferRefusal> {
        let key = PublicKey::from_bytes(donor, "a transfer statement's donor")
            .map_err(|_| TransferRefusal::BadSignature)?;
        let signature: [u8; 64] = signature
            .and_then(|bytes| bytes.try_into().ok())
            .ok_or(TransferRefusal::BadSignature)?;
        if key.verify(statement, &Signature::from_bytes(&signature)) {
            Ok(())
        } else {
            Err(TransferRefusal::BadSignature)
        }
    }

    /// The lite build verifies no signature, so a governed lite joiner
    /// adopts no transfer (note 28 section 3.6; DT.20 R8).
    #[cfg(not(feature = "crypto"))]
    fn verify_statement_signature(
        _donor: &[u8; 32],
        _statement: &[u8],
        _signature: Option<&[u8]>,
    ) -> Result<(), TransferRefusal> {
        Err(TransferRefusal::BadSignature)
    }

    /// Count a refused transfer and wait: nothing is installed, interned,
    /// consumed or retired, and nothing is sent (note 28 section 3.6).
    fn refuse_transfer(&mut self, log_id: &LogId, from: &PeerId, reason: TransferRefusal) {
        let Some(log) = self.logs.get_mut(log_id) else {
            return;
        };
        *log.transfer_refused.entry(reason.as_str()).or_insert(0) += 1;
        eprintln!(
            "[{}] refused {}'s state transfer for log {}: {}",
            self.replica_id,
            from,
            log_id,
            reason.as_str()
        );
    }

    /// Install a donor's state for `log_id`, or explain why not: step 13's
    /// guards, each with its fallback to a delta sync, then step 14 (note 28
    /// section 3.6), which consumes the outstanding request.
    fn adopt_state(
        &mut self,
        log_id: &LogId,
        from: &PeerId,
        snapshot: StateSnapshot<L::Update>,
        state: L,
    ) {
        let Some(log) = self.logs.get(log_id) else {
            return;
        };
        if let Err(member) = snapshot.validate_members() {
            eprintln!(
                "[{}] refusing state from {}: unknown snapshot member {}",
                self.replica_id, from, member
            );
            return;
        }
        // A second donor's answer to the same request must not undo the first.
        // `adopt` replaces rather than merges, so re-adopting after delivering
        // anything would silently roll the log back.
        if !log.has_no_history() {
            self.request_delta_sync(log_id, from);
            return;
        }
        // Adopting takes over the donor's index ordering, and the ordering is
        // the node's, shared by every hosted log. That is safe while no other
        // log here holds anything, delivered or merely received, and it is
        // free of any rebuild when the donor's ordering agrees with ours on
        // every index both know. Otherwise the snapshot cannot be installed
        // without rewriting another log's clock, so it is turned away in
        // favour of a delta sync — loudly, since the compacted prefix of
        // `log_id` then stays out of reach.
        let siblings_with_history = self
            .logs
            .iter()
            .any(|(id, log)| id != log_id && !log.holds_nothing());
        if siblings_with_history
            && !lock_interner(&self.interner)
                .resolver()
                .agrees_with(snapshot.resolver())
        {
            eprintln!(
                "[{}] cannot adopt {}'s state for log {}: it orders the members differently \
                 from this node, which already holds history in another log; falling back \
                 to a delta sync",
                self.replica_id, from, log_id
            );
            self.request_delta_sync(log_id, from);
            return;
        }
        let members = snapshot.resolver().len();
        let Some(log) = self.logs.get_mut(log_id) else {
            return;
        };
        if let Err(refused) = log.replica.try_adopt(snapshot, state) {
            eprintln!(
                "[{}] did not adopt {}'s state for log {}: {}; falling back to a \
                 delta sync",
                self.replica_id, from, log_id, refused
            );
            self.request_delta_sync(log_id, from);
            return;
        }
        // Installed with its bookkeeping in this one step, every row seated
        // from this node's own plane by `adopt`; the request is consumed and
        // its nonce kept as the last consumed one (note 28 section 3.3).
        log.transfer.consume();
        let stability = log.replica.stability();
        eprintln!(
            "[{}] adopted state from {} for log {}: {} members, stable prefix {}, {} events above it",
            self.replica_id,
            from,
            log_id,
            members,
            stability.stable_prefix,
            stability.retained,
        );
        // The snapshot is a point in time, and `adopt` discards whatever this
        // log had buffered before it. A delta sync closes both gaps in one
        // round trip.
        self.request_delta_sync(log_id, from);
    }
    /// Connect to known peers, then pull history from each new link.
    ///
    /// The pull is what makes a late joiner work. `Hello` travels dialer ->
    /// acceptor and the *acceptor* answers it with a `SyncRequest`, so without
    /// this the dialer pushes its history and receives none. A symmetric
    /// `PEERS` list hides that — both replicas are dialer and acceptor at once
    /// — but a node that starts after the others is only ever a dialer.
    pub fn connect(&mut self) {
        match self.transport.connect_to_peers() {
            Ok(new_peers) => {
                for peer in new_peers {
                    self.request_sync(&peer);
                }
            }
            Err(e) => {
                eprintln!("[{}] Some peer connections failed: {}", self.replica_id, e);
            }
        }
    }

    /// Apply an operation to the default log: send to the CRDT, then broadcast
    /// to peers.
    pub fn apply_op(&mut self, op: L::Update) -> OpResult {
        let default_log = self.default_log.clone();
        self.apply_op_to(&default_log, op)
    }

    /// The intake for operations submitted through an adapter: the guard,
    /// when one is installed, runs before a registered log applies anything,
    /// and is handed the descriptor that log was registered under. `None`
    /// names the default log, which is never guarded; neither is a log hosted
    /// with no binding. What only a migration writes is refused on every log
    /// (see [`Self::enable_migration`]).
    fn submit_op(&mut self, log_id: Option<LogId>, op: L::Update) -> OpResult {
        let log_id = log_id.unwrap_or_else(|| self.default_log.clone());
        if let Err(reason) = self.check_migration_only(&op) {
            return OpResult {
                success: false,
                message: reason,
            };
        }
        if let Some(reason) = self.copy_in_progress(&log_id) {
            return OpResult {
                success: false,
                message: reason,
            };
        }
        let checked = self.intake_guard(&log_id).and_then(|guard| match guard {
            Some((guard, descriptor)) => guard(&log_id, &descriptor, &op),
            None => Ok(()),
        });
        if let Err(reason) = checked {
            return OpResult {
                success: false,
                message: reason,
            };
        }
        self.apply_op_to(&log_id, op)
    }

    /// The guard an adapter-submitted operation on `log_id` must pass, with
    /// the descriptor it is handed: `Ok(None)` when nothing guards that log
    /// (no guard installed, the default log, a log hosted with no binding),
    /// and `Err` when the log is bound to a descriptor this node no longer
    /// holds, which refuses every operation.
    fn intake_guard(&self, log_id: &LogId) -> Result<Option<IntakeGuard<L::Update>>, String> {
        let Some(guard) = self.op_guard_fn else {
            return Ok(None);
        };
        let Some(key) = self
            .logs
            .get(log_id)
            .and_then(|log| log.binding.as_ref())
            .map(|binding| binding.key.clone())
        else {
            return Ok(None);
        };
        // Joined by id alone and not bound yet: there is no descriptor to
        // guard with, and the node picks none.
        let Some(key) = key else {
            return Err(format!(
                "model {log_id} was joined by its id alone and its metamodel has not arrived \
                 yet: a local write waits for it"
            ));
        };
        // The descriptor `register` matched for this log, looked up again by
        // its key rather than remembered by index, so the guard can never be
        // handed another descriptor's text.
        let held = self
            .descriptors()
            .iter()
            .find(|held| held.key == key)
            .cloned();
        match held {
            Some(descriptor) => Ok(Some((guard, descriptor))),
            None => Err(format!(
                "log {log_id} is bound to descriptor {key}, which this node no longer holds"
            )),
        }
    }

    /// The version of the log `log_id` as this node holds it now, or `None`
    /// when it does not host that log.
    ///
    /// An opaque string for a caller to hand back, not a clock to compare:
    /// the node's incarnation and the number of events the log has
    /// delivered, `3f9a0c1e.1742`. Every delivery, local or remote, adds one
    /// to the count and nothing else changes what the log holds, so two
    /// reads of one log served under one version served one state. The
    /// count only grows, and a state transfer is adopted only by a log that
    /// has delivered nothing, so a version is never served twice for two
    /// different states by one process; the incarnation keeps it so across
    /// a restart.
    ///
    /// It is what `GET /api/model/{id}/state` serves as its `ETag` and what
    /// a batch names as its `base`. See [`submit_batch`].
    ///
    /// [`submit_batch`]: GenericNode::submit_batch
    pub fn version_of(&self, log_id: &LogId) -> Option<String> {
        let log = self.logs.get(log_id)?;
        Some(format!(
            "{}.{}",
            self.incarnation,
            log.replica.stability().delivered
        ))
    }

    /// One log's state and the version it is at, taken together in one pass
    /// of the event loop; `None` when this node does not host the log.
    fn state_read(&self, log_id: &LogId) -> Option<StateRead> {
        self.read_with(log_id, self.query_fn)
    }

    /// One capture's reads, in this one call (DT.16): the state, the
    /// delivered frontier of the same log, the binding's rules digest, and the
    /// plane's session and heads. `None` when this node does not host the log.
    #[cfg(feature = "crypto")]
    fn capture_read(&self, log_id: &LogId) -> Option<CaptureRead> {
        let read = self.state_read(log_id)?;
        let log = self.logs.get(log_id)?;
        let frontier = log.replica.delivered_frontier();
        let rules_digest = match self.bound_descriptor(log_id)? {
            BoundDescriptor::Key(key) => Some(key),
            // A captured default log gets its rules from its Install rather
            // than registration, exactly as its history checkpoint does.
            BoundDescriptor::Unbound if self.histories.contains_key(log_id) => self
                .transfer_header_fn
                .and_then(|hook| hook(log.replica.log()).retained_rules_digest)
                .map(|rules| crate::version::hex(&rules)),
            _ => None,
        };
        let (session, heads) = match &self.plane {
            Some(plane) => {
                let plane = plane.read();
                (
                    Some(plane.session_id().as_hash().to_string()),
                    plane
                        .gref()
                        .heads()
                        .iter()
                        .map(ToString::to_string)
                        .collect(),
                )
            }
            None => (None, Vec::new()),
        };
        Some(CaptureRead {
            state: read.state,
            frontier,
            rules_digest,
            session,
            heads,
            signer: self.identity.clone(),
        })
    }

    /// The identified read of one log, taken as [`Self::state_read`] takes
    /// the default one.
    fn identified_state_read(&self, log_id: &LogId) -> Option<StateRead> {
        self.read_with(log_id, self.identified_query_fn)
    }

    fn read_with(
        &self,
        log_id: &LogId,
        query: Option<fn(&LogReplica<L>) -> serde_json::Value>,
    ) -> Option<StateRead> {
        let log = self.logs.get(log_id)?;
        let state = match &query {
            Some(f) => f(&log.replica),
            None => json!({ "error": "state query not enabled — implement QueryableLog" }),
        };
        Some(StateRead {
            state,
            version: self.version_of(log_id)?,
        })
    }

    /// The intake for a batch: the operations one edit produced, computed
    /// against one read of the model, applied in one step of the event loop.
    /// `None` names the default log, as for [`submit_op`].
    ///
    /// # Why a batch and not the operations one at a time
    ///
    /// An edit is often several operations, and a sequence operation names
    /// its target by position: a rename is one character per operation, a
    /// new element and the writes into it are a mint and then writes at its
    /// position. Submitted one at a time, the event loop may deliver a
    /// peer's operations between two of them, and when the peer inserted
    /// into the same list the positions the rest of the edit names now point
    /// at the peer's element, or at nothing. Measured in `ip10`: two
    /// replicas appending to one list while connected, 44 of 246 creates
    /// refused and 52 applied with their characters inside the peer's
    /// element. This function runs to the end without returning to the
    /// loop, so nothing is delivered between two of its operations.
    ///
    /// # Stale reads
    ///
    /// Nothing delivered *during* the batch is only half of it: the batch
    /// was computed against a read, and the loop may have delivered a peer's
    /// operation between that read and this step. `base`, when given, is the
    /// version that read was served at ([`version_of`]); if the log is no
    /// longer at it, nothing is applied and the answer is
    /// [`BatchOutcome::Stale`] with the version the log is at. The batch is
    /// refused rather than rebased because rebasing means moving positions
    /// over the operations that arrived, and what a position meant is the
    /// caller's: the caller holds the edit the batch was computed from, and
    /// computing it again against a fresh read is the rebase that knows what
    /// the edit meant.
    ///
    /// # A refused operation
    ///
    /// The guard, when one is installed, is asked about every operation
    /// before any is applied, so a batch it refuses leaves the log as it
    /// was. The log's own check is asked at each operation as it is
    /// applied, against the state the operations before it made, and that
    /// cannot be asked ahead without applying them: a replica cannot be
    /// copied to try the batch on. A refusal there stops the batch, and the
    /// answer says exactly which prefix was applied. With `base` given, the
    /// log is at the state the batch was computed against, so a refusal
    /// there is a batch its writer computed wrongly rather than a race.
    ///
    /// # At the peers
    ///
    /// What was applied goes to the peers as one frame, which a peer delivers
    /// in one step too, so the edit is never seen half applied anywhere (see
    /// `broadcast_batch` for the one exception, a batch too large for one
    /// frame).
    ///
    /// [`submit_op`]: GenericNode::submit_op
    /// [`version_of`]: GenericNode::version_of
    pub fn submit_batch(
        &mut self,
        log_id: Option<LogId>,
        ops: Vec<L::Update>,
        base: Option<&str>,
    ) -> BatchResult {
        let log_id = log_id.unwrap_or_else(|| self.default_log.clone());
        let of = ops.len();
        let answer = |outcome, applied, refused_at, message: String, version| BatchResult {
            outcome,
            applied,
            of,
            refused_at,
            message,
            version,
        };
        let Some(version) = self.version_of(&log_id) else {
            return answer(
                BatchOutcome::NotHosted,
                0,
                None,
                format!("log {log_id} is not hosted here"),
                None,
            );
        };
        if let Some(base) = base {
            if base != version {
                return answer(
                    BatchOutcome::Stale,
                    0,
                    None,
                    format!(
                        "the model moved since the read this batch was computed against: it \
                         was at {base} and is at {version}; nothing was applied"
                    ),
                    Some(version),
                );
            }
        }
        for (index, op) in ops.iter().enumerate() {
            if let Err(reason) = self.check_migration_only(op) {
                return answer(
                    BatchOutcome::Refused,
                    0,
                    Some(index),
                    format!(
                        "operation {} of {of} refused, so none was applied: {reason}",
                        index + 1
                    ),
                    Some(version),
                );
            }
        }
        if let Some(reason) = self.copy_in_progress(&log_id) {
            return answer(BatchOutcome::Refused, 0, Some(0), reason, Some(version));
        }
        let guard = match self.intake_guard(&log_id) {
            Ok(guard) => guard,
            Err(reason) => {
                return answer(BatchOutcome::Refused, 0, Some(0), reason, Some(version));
            }
        };
        if let Some((guard, descriptor)) = guard {
            for (index, op) in ops.iter().enumerate() {
                if let Err(reason) = guard(&log_id, &descriptor, op) {
                    return answer(
                        BatchOutcome::Refused,
                        0,
                        Some(index),
                        format!(
                            "operation {} of {of} refused, so none was applied: {reason}",
                            index + 1
                        ),
                        Some(version),
                    );
                }
            }
        }
        let mut events = Vec::with_capacity(of);
        for (index, op) in ops.into_iter().enumerate() {
            match self.apply_local(&log_id, op) {
                Ok(event) => events.push(event),
                Err(reason) => {
                    // What was applied is this node's history now, and goes
                    // to the peers like any other.
                    self.broadcast_batch(events);
                    return answer(
                        BatchOutcome::Refused,
                        index,
                        Some(index),
                        format!(
                            "operation {} of {of} refused after {index} applied: {reason}",
                            index + 1
                        ),
                        self.version_of(&log_id),
                    );
                }
            }
        }
        self.broadcast_batch(events);
        answer(
            BatchOutcome::Applied,
            of,
            None,
            format!("{of} operations applied in one step"),
            self.version_of(&log_id),
        )
    }

    /// Apply an operation to the log named `log_id`: send to the CRDT, then
    /// broadcast to peers. An id this node does not host is answered with a
    /// failed [`OpResult`] and applies nothing. This is the primitive under
    /// [`submit_op`] and the registration hook; the adapter intake is
    /// guarded, this is not.
    ///
    /// [`submit_op`]: GenericNode::submit_op
    pub fn apply_op_to(&mut self, log_id: &LogId, op: L::Update) -> OpResult {
        match self.apply_local(log_id, op) {
            Ok(event_msg) => {
                self.broadcast(TransportMessage::Event { event: event_msg });
                OpResult {
                    success: true,
                    message: "Applied and broadcasted".to_string(),
                }
            }
            Err(message) => OpResult {
                success: false,
                message,
            },
        }
    }

    /// Apply an operation to the log named `log_id` and record it, and hand
    /// back the event it became for the caller to broadcast; or the reason it
    /// was refused, in which case nothing was applied.
    ///
    /// On a governed node the operation declares both contexts it is issued
    /// under, as `eab1c73`'s `apply_op` did: the plane's current heads and the
    /// log's causal frontier. [`LogReplica::send`] stamps an empty governance
    /// cut, which a governed receiver can neither resolve nor fetch, and which
    /// reads as concurrent with every revocation. An ungoverned node keeps that
    /// path exactly.
    fn apply_local(
        &mut self,
        log_id: &LogId,
        op: L::Update,
    ) -> Result<EventMessage<L::Update>, String> {
        // Taken, and owned, before the log is borrowed, so the plane's read
        // lock is released before the gate this operation passes takes it.
        let cut = self.plane.as_ref().map(SharedPlane::gref);
        let Some(log) = self.logs.get_mut(log_id) else {
            return Err(format!("log {log_id} is not hosted here"));
        };
        let sent = match cut {
            Some(gref) => {
                let predecessors = log.replica.causal_frontier();
                log.replica.send_in_context(op.clone(), gref, predecessors)
            }
            None => log.replica.send(op.clone()),
        };
        let event_msg = match sent {
            Ok(event_msg) => event_msg,
            // DT.40, the readiness contract: this principal's first operation
            // in this log waits for a member's operation that counts it.
            Err(IssueError::NotReady(refused)) => {
                return Err(format!(
                    "model {log_id} is not ready for this node's first write: {refused}"
                ));
            }
            Err(IssueError::Rejected(rejection)) => {
                // A pending binding is the one refusal whose reason this node
                // knows without reading the log: it joined the model under a
                // metamodel it holds no descriptor for, and nothing can be
                // written into a log whose semantics have not arrived.
                let pending = log
                    .binding
                    .as_ref()
                    .filter(|binding| binding.state != BindingState::Held)
                    .map(|binding| binding.key.clone());
                return Err(match pending {
                    Some(None) => format!(
                        "model {log_id} was joined by its id alone and its metamodel has not \
                         arrived yet: a local write waits for it"
                    ),
                    Some(Some(key)) => format!(
                        "model {log_id} was joined under metamodel {key}, which this node \
                         holds no descriptor for: the model's metamodel has not arrived yet, \
                         and a local write waits for it"
                    ),
                    // Moirai v0.6 gives `IsLog` a rejection type, so the
                    // log now says why rather than only that it refused.
                    None => format!("Operation not enabled: {rejection}"),
                });
            }
        };
        // Record the operation
        log.operation_log.push(op);
        log.local_ops += 1;
        self.remember_op(event_msg.event());
        Ok(event_msg)
    }

    fn broadcast(&mut self, msg: TransportMessage<L::Update>) {
        if let Err(e) = self.transport.broadcast(msg) {
            eprintln!("[{}] Broadcast failed: {}", self.replica_id, e);
        }
    }

    /// Broadcast the events one batch became, as one frame when it can be.
    ///
    /// The batch was applied here in one step, and one `Batch` frame is
    /// delivered by a peer in one step too — [`handle_transport_message`]
    /// hands it to the log whole — so no read on a peer sees the edit half
    /// applied, and no batch a peer's writer computes is computed against
    /// half of it. The frame is the one a delta sync answers with, so a peer
    /// needs nothing new to read it.
    ///
    /// One frame per event instead when the batch frame would be larger than
    /// [`MAX_STATE_TRANSFER_BYTES`] (see there): delivered whole, a peer is
    /// only exposed again to a half-applied edit. A relay session would carry
    /// the larger frame as chunks; the bound is kept for the peers that read
    /// one frame per step.
    ///
    /// [`handle_transport_message`]: GenericNode::handle_transport_message
    fn broadcast_batch(&mut self, mut events: Vec<EventMessage<L::Update>>) {
        let Some(last) = events.last() else {
            return;
        };
        if events.len() == 1 {
            let event = events.pop().expect("one event");
            self.broadcast(TransportMessage::Event { event });
            return;
        }
        // The version a batch carries is its sender's, which is where the
        // receiver learns whose indices the events are written in; after the
        // last event it is the sender's version, as a pull would have sent.
        let version = last.event().version().clone();
        let resolver = last.resolver().clone();
        let log_id = last.log_id().clone();
        let batch = Batch::new(
            events.iter().map(|event| event.event().clone()).collect(),
            version,
        );
        let frame = TransportMessage::Batch {
            batch: BatchMessage::new(batch, resolver, log_id),
        };
        let fits = serde_json::to_vec(&frame)
            .map(|bytes| bytes.len() <= MAX_STATE_TRANSFER_BYTES)
            .unwrap_or(false);
        if fits {
            self.broadcast(frame);
        } else {
            for event in events {
                self.broadcast(TransportMessage::Event { event });
            }
        }
    }

    /// Handle an inbound transport message: hand it to the log whose id it
    /// carries, or filter it. The inbound primitive, the mirror of
    /// [`apply_op_to`]: what the event loop calls for every frame the
    /// transport yields, public so a harness can deliver frames by hand and
    /// time this path on its own.
    ///
    /// [`apply_op_to`]: GenericNode::apply_op_to
    pub fn handle_transport_message(&mut self, from: PeerId, msg: TransportMessage<L::Update>) {
        match msg {
            // A model frame's missing governance is asked before the frame is
            // handed over, because the log takes the message by value, and
            // asked of `from` because it is the one peer known to hold it: it
            // applied the declared cut before it could issue under it.
            TransportMessage::Event { event } => match self.logs.get_mut(event.log_id()) {
                Some(log) => {
                    let missing =
                        Self::missing_governance_for(self.plane.as_ref(), event.event().gref());
                    log.operation_log.push(event.event().op().clone());
                    log.replica.receive(event);
                    self.ask_for_governance(&from, missing);
                }
                None => {
                    self.frames_not_hosted += 1;
                    let log_id = event.log_id().clone();
                    self.note_not_hosted(&log_id);
                }
            },
            TransportMessage::Batch { batch } => match self.logs.get_mut(batch.log_id()) {
                Some(log) => {
                    let missing = Self::missing_governance_in(self.plane.as_ref(), &batch);
                    for event in batch.batch().events() {
                        log.operation_log.push(event.op().clone());
                    }
                    log.replica.receive_batch(batch);
                    self.ask_for_governance(&from, missing);
                }
                None => {
                    self.frames_not_hosted += 1;
                    let log_id = batch.log_id().clone();
                    self.note_not_hosted(&log_id);
                }
            },
            TransportMessage::SyncRequest { since } => {
                let log_id = since.log_id().clone();
                let Some(log) = self.logs.get_mut(since.log_id()) else {
                    self.frames_not_hosted += 1;
                    self.note_not_hosted(&log_id);
                    return;
                };
                // Compare by replica id before pull consumes the request:
                // the peer may hold a third party's events we have not delivered.
                let mut needs_sync = false;
                // Fresh joiners leave the choice of donor to state transfer,
                // just as request_sync does, instead of importing a delta.
                if self.import_log.is_none() || !log.has_no_history() {
                    let frontier: BTreeMap<_, _> =
                        log.replica.delivered_frontier().into_iter().collect();
                    let version = since.since().version();
                    for (idx, seq) in version.iter() {
                        let Some(id) = version.resolver().resolve(idx) else {
                            continue;
                        };
                        if seq > frontier.get(id.as_ref()).copied().unwrap_or(0) {
                            let asked = log.ask_back_frontiers.entry(from.clone()).or_default();
                            let last = asked.entry(id.to_string()).or_default();
                            if seq > *last {
                                *last = seq;
                                needs_sync = true;
                            }
                        }
                    }
                }
                let batch = log.replica.pull(since);
                let response = TransportMessage::Batch { batch };
                if let Err(e) = self.transport.send(&from, response) {
                    eprintln!(
                        "[{}] Failed to send batch to {}: {}",
                        self.replica_id, from, e
                    );
                }
                // Send the batch first so the peer catches up before deciding
                // whether it needs to ask back. Remembered leads also end the
                // exchange if pruned or held events cannot close the gap.
                if needs_sync {
                    self.request_delta_sync(&log_id, &from);
                }
            }
            TransportMessage::StateRequest { id, log_id } => {
                let nonce = [0; 32];
                self.handle_transport_message(
                    from,
                    TransportMessage::StateRequestFrame { id, log_id, nonce },
                );
            }
            TransportMessage::StateRequestFrame { id, log_id, nonce } => {
                if !self.logs.contains_key(&log_id) {
                    self.frames_not_hosted += 1;
                    self.note_not_hosted(&log_id);
                }
                let response = self.state_response_for(&id, &log_id, nonce);
                if let Err(e) = self.transport.send(&from, response) {
                    eprintln!(
                        "[{}] Failed to answer the state request from {}: {}",
                        self.replica_id, from, e
                    );
                }
            }
            TransportMessage::StateResponse {
                snapshot,
                log,
                log_id,
            } => {
                // The mirror of the donor-side refusal, because the donor is
                // not the only way a foreign snapshot can arrive: an old donor
                // that predates the check, or a misrouted frame, must not make
                // this node adopt a log it does not host.
                if self.logs.contains_key(&log_id) {
                    self.receive_unsigned_state(&log_id, &from, snapshot, log);
                } else {
                    self.frames_not_hosted += 1;
                    self.note_not_hosted(&log_id);
                }
            }
            TransportMessage::StateResponseFrame(frame) => {
                // As above.
                let log_id = frame.log_id.clone();
                if self.logs.contains_key(&log_id) {
                    self.receive_state(&log_id, &from, frame);
                } else {
                    self.frames_not_hosted += 1;
                    self.note_not_hosted(&log_id);
                }
            }
            TransportMessage::StateUnavailable { reason, log_id } => {
                eprintln!(
                    "[{}] {} will not serve a state transfer ({}); falling back to a delta sync",
                    self.replica_id, from, reason
                );
                // A refusal is an answer. Free the turn now rather than waiting
                // out the deadline, so cycling through peers that have nothing
                // to give costs a loop iteration each.
                //
                // The refusal is stamped with the log the donor answered for.
                // When this node hosts it, that log's turn with `from` is
                // over. When it does not, the donor turned the request away as
                // one for a log it lacks and stamped its own, so every log
                // here that was waiting on `from` is freed: the refused
                // request was one of theirs.
                let waiting: Vec<LogId> = if self.logs.contains_key(&log_id) {
                    vec![log_id]
                } else {
                    self.logs
                        .iter()
                        .filter(|(_, log)| log.transfer.donor.as_deref() == Some(from.as_str()))
                        .map(|(id, _)| id.clone())
                        .collect()
                };
                //
                // Not on a governed node, whose request ends only by adoption
                // or by its retry timer (DT.20, note 28 section 3.3): this
                // frame is unauthenticated, and any forwarder could send it to
                // cancel a join.
                let governed = self.plane.is_some();
                for log_id in &waiting {
                    if let Some(log) = self.logs.get_mut(log_id) {
                        if !governed && log.transfer.donor.as_deref() == Some(from.as_str()) {
                            log.transfer.retire(false);
                        }
                    }
                    self.request_delta_sync(log_id, &from);
                }
            }
            TransportMessage::Hello { id, .. } => {
                eprintln!("[{}] Peer connected: {}", self.replica_id, id);
                self.request_sync(&id);
            }
            TransportMessage::Goodbye { id } => {
                eprintln!("[{}] Peer disconnected: {}", self.replica_id, id);
            }
            // The three governance arms, written out rather than left to the
            // catch-all below: a variant that falls to it compiles clean and
            // does nothing.
            TransportMessage::Governance { op } => {
                self.absorb_governance(&from, vec![*op]);
            }
            TransportMessage::GovernanceResponse { ops } => {
                self.absorb_governance(&from, ops);
            }
            TransportMessage::GovernanceRequest { missing } => {
                self.serve_governance(&from, &missing);
            }
            _ => {}
        }
    }

    /// Take a peer's governance operations, once, for every hosted log
    /// (ported from `eab1c73`).
    ///
    /// One merge rather than one apply per operation: a peer's suffix arrives
    /// in whatever order it was gossiped in, and the merge parks what cannot
    /// be placed yet instead of refusing it. Then one drain of every hosted
    /// log, since applying is what lifts a hold. Whatever the merge still names
    /// as missing goes back to the peer that sent the frame, the only peer
    /// known to hold it.
    ///
    /// A frame above [`MAX_GOVERNANCE_BATCH`] is refused whole before anything
    /// is merged. Nothing at all on an ungoverned node.
    fn absorb_governance(&mut self, from: &PeerId, ops: Vec<SignedGovOp>) {
        let Some(plane) = self.plane.clone() else {
            return;
        };
        if ops.len() > MAX_GOVERNANCE_BATCH {
            eprintln!(
                "[{}] {} sent {} governance operations in one frame; the bound is {}",
                self.replica_id,
                from,
                ops.len(),
                MAX_GOVERNANCE_BATCH
            );
            return;
        }
        let merged = plane.merge(ops);
        if !merged.refused().is_empty() {
            eprintln!(
                "[{}] {} sent {} governance operations that can never be placed",
                self.replica_id,
                from,
                merged.refused().len()
            );
        }
        self.follow_governance();
        self.ask_for_governance(from, merged.missing().to_vec());
    }

    /// Answer a peer's governance fetch with the operations this node's plane
    /// holds (ported from `eab1c73`).
    ///
    /// Silence for the ones it does not: a node cannot serve what it has not
    /// applied, and the requester asks the next peer rather than being told a
    /// hash does not exist, which would be a claim about the whole cluster made
    /// from one node's cut.
    fn serve_governance(&mut self, from: &PeerId, wanted: &[GovHash]) {
        let Some(plane) = &self.plane else {
            return;
        };
        if wanted.len() > MAX_GOVERNANCE_BATCH {
            eprintln!(
                "[{}] {} asked for {} governance operations; the bound is {}",
                self.replica_id,
                from,
                wanted.len(),
                MAX_GOVERNANCE_BATCH
            );
            return;
        }
        let ops = plane.hold_of(wanted);
        if ops.is_empty() {
            return;
        }
        if let Err(e) = self
            .transport
            .send(from, TransportMessage::GovernanceResponse { ops })
        {
            eprintln!(
                "[{}] Failed to answer the governance request from {}: {}",
                self.replica_id, from, e
            );
        }
    }

    /// Ask one peer for governance operations this node is missing. A no-op on
    /// the empty list, which is the common path.
    fn ask_for_governance(&mut self, from: &PeerId, missing: Vec<GovHash>) {
        if missing.is_empty() {
            return;
        }
        if let Err(e) = self
            .transport
            .send(from, TransportMessage::GovernanceRequest { missing })
        {
            eprintln!(
                "[{}] Failed to ask {} for the governance a held operation names: {}",
                self.replica_id, from, e
            );
        }
    }

    /// `POST /api/governance` (DT.21; note 28 section 4.3): one result per
    /// operation, in input order, each from [`governance_api::submit`]. An
    /// operation this submission inserted drains every hosted log and is
    /// broadcast once, as `Governance { op }`, to every connected peer; the
    /// hashes parked operations wait for are asked of every connected peer,
    /// once per submission. `None` on a node without a plane.
    pub(crate) fn submit_governance(&mut self, ops: Vec<Submitted>) -> Option<serde_json::Value> {
        let plane = self.plane.clone()?;
        let mut results = Vec::with_capacity(ops.len());
        let mut wanted: BTreeSet<GovHash> = BTreeSet::new();
        for submitted in ops {
            let door = governance_api::submit(&plane, submitted);
            if let Some(op) = door.inserted {
                self.follow_governance();
                if let Err(e) = self
                    .transport
                    .broadcast(TransportMessage::Governance { op: Box::new(op) })
                {
                    eprintln!(
                        "[{}] Failed to broadcast a governance operation: {}",
                        self.replica_id, e
                    );
                }
            }
            wanted.extend(door.missing);
            results.push(door.result);
        }
        if !wanted.is_empty() {
            let wanted: Vec<GovHash> = wanted.into_iter().collect();
            let connected: Vec<PeerId> = self
                .transport
                .peers()
                .into_iter()
                .filter(|peer| peer.status == crate::transport::PeerStatus::Connected)
                .map(|peer| peer.id)
                .collect();
            for peer in &connected {
                for chunk in wanted.chunks(MAX_GOVERNANCE_BATCH) {
                    self.ask_for_governance(peer, chunk.to_vec());
                }
            }
        }
        Some(json!({ "results": results }))
    }

    /// Sign only after the loop has claimed the request, at its current heads.
    /// Keep the door's result intact and add the signed operation's hash.
    #[cfg(feature = "crypto")]
    fn admin_governance(&mut self, op: GovOp) -> Result<Option<serde_json::Value>, &'static str> {
        let key = self
            .governance_admin
            .as_ref()
            .ok_or("admin-key-not-configured")?;
        let Some(plane) = &self.plane else {
            return Ok(None);
        };
        let op = SignedGovOp::sign(op, plane.gref().heads().to_vec(), key);
        let hash = op.hash().to_string();
        Ok(self.submit_governance(vec![Ok(op)]).map(|mut submission| {
            let mut result = submission["results"][0].take();
            result["hash"] = json!(hash);
            result
        }))
    }

    /// `GET /api/governance` (DT.21; note 28 section 4.4), from one pass of
    /// the event loop: the plane's view, and per hosted log what its gate
    /// holds and how many operations it refused as refuted. `None` on a node
    /// without a plane.
    fn governance_view(&self) -> Option<serde_json::Value> {
        let plane = self.plane.as_ref()?;
        let mut held = serde_json::Map::new();
        let mut refuted = serde_json::Map::new();
        for (log_id, log) in &self.logs {
            let counts: Vec<serde_json::Value> = log
                .replica
                .held_by_origin()
                .into_iter()
                .map(|(principal, count)| json!({ "principal": principal, "count": count }))
                .collect();
            held.insert(log_id.as_str().to_owned(), json!(counts));
            refuted.insert(
                log_id.as_str().to_owned(),
                json!(log.replica.refuted_refusals()),
            );
        }
        Some(governance_api::view(
            &plane.read(),
            &self.replica_id,
            serde_json::Value::Object(held),
            serde_json::Value::Object(refuted),
        ))
    }

    /// What a declared governance cut names that `plane` lacks: empty for an
    /// ungoverned node and for a cut that resolves.
    fn missing_governance_for(plane: Option<&SharedPlane>, gref: &Gref) -> Vec<GovHash> {
        plane.map_or_else(Vec::new, |plane| plane.missing(gref))
    }

    /// The same question over a batch, answered once for the whole frame and
    /// deduplicated: a batch is usually one writer's suffix, every operation in
    /// it declaring the same cut, and a peer is asked for each hash once.
    fn missing_governance_in(
        plane: Option<&SharedPlane>,
        batch: &BatchMessage<L::Update>,
    ) -> Vec<GovHash> {
        let Some(plane) = plane else {
            return Vec::new();
        };
        let mut missing: Vec<GovHash> = batch
            .batch()
            .events()
            .iter()
            .flat_map(|event| plane.missing(event.gref()))
            .collect();
        missing.sort_unstable();
        missing.dedup();
        missing
    }

    /// Keep the operation behind `event`, so a delivery record can be joined
    /// with what was actually applied. Local operations only — see
    /// [`OpsByEvent`]. No-op unless a dashboard is attached.
    fn remember_op(&mut self, event: &moirai_protocol::event::Event<L::Update>) {
        if self.dashboard.is_none() {
            return;
        }
        let id = event.id();
        self.ops_by_event.remember(
            format!("{}:{}", id.origin_id(), id.seq()),
            event.op().clone(),
        );
    }

    /// Hand everything the CRDT decided since the last pass to the sender
    /// thread.
    ///
    /// The whole cost paid here is: drain a `Vec`, build one small owned struct
    /// per delivery, and `try_send` it. No JSON is encoded, no HTTP happens,
    /// and the operation is *moved* out of the pending map rather than cloned.
    /// Called once per event-loop iteration, so a record's timestamp trails the
    /// delivery by at most one iteration — 10 ms, which is the resolution of
    /// any propagation time computed from these and is stated rather than
    /// papered over.
    fn collect_deliveries(&mut self) {
        let Some(sink) = &self.dashboard else {
            return;
        };
        let deliveries = moirai_protocol::state::trace::drain();
        if deliveries.is_empty() {
            return;
        }
        let ts_ms = now_ms();
        for delivery in deliveries {
            let origin = delivery.id.origin_id().to_string();
            let seq = delivery.id.seq();
            let id = format!("{origin}:{seq}");
            let local = origin == self.replica_id;
            // Only a local delivery has a payload to attach; see `OpsByEvent`.
            let op = if local {
                self.ops_by_event.take(&id)
            } else {
                None
            };
            sink.offer_event(EventRecord {
                local,
                superseded: delivery
                    .superseded
                    .into_iter()
                    .map(|s| (format!("{}:{}", s.id.origin_id(), s.id.seq()), s.concurrent))
                    .collect(),
                id,
                origin,
                seq,
                lamport: delivery.lamport,
                ts_ms,
                applied: delivery.applied,
                redundant_on_arrival: delivery.redundant_on_arrival,
                reset: delivery.reset,
                op,
            });
        }
    }

    /// Hand over a fresh view of this node's default log, if one is due.
    ///
    /// Two clocks, not one. The counters are a handful of integers and go out
    /// every `interval`; rendering the model is `O(state)` on a state that
    /// grows for as long as the session runs, and goes out every
    /// `state_interval`, which is several times slower. That split is the
    /// difference between reporting costing 13% of sustained throughput and
    /// costing nothing measurable — see `experiments/t-dashboard-overhead/`.
    fn report_to_dashboard(&mut self) {
        let Some(sink) = &self.dashboard else {
            return;
        };
        let interval = sink.interval();
        let state_interval = sink.state_interval();
        let now = Instant::now();
        if self
            .last_report
            .is_some_and(|last| now.duration_since(last) < interval)
        {
            return;
        }
        self.last_report = Some(now);

        let render_due = self
            .last_state_render
            .is_none_or(|last| now.duration_since(last) >= state_interval);
        let state = match (&self.query_fn, render_due, self.logs.get(&self.default_log)) {
            (Some(f), true, Some(log)) => {
                self.last_state_render = Some(now);
                Some(f(&log.replica))
            }
            _ => None,
        };
        let peers = self
            .transport
            .peers()
            .into_iter()
            .map(|p| (p.id, format!("{:?}", p.status)))
            .collect();
        let snapshot = SnapshotRecord {
            uptime_ms: now.duration_since(self.started_at).as_millis() as u64,
            metrics: self.metrics(),
            state,
            peers,
        };
        // Borrow again: `metrics()` needs `&self`, so the sink reference above
        // cannot still be alive.
        if let Some(sink) = &self.dashboard {
            sink.offer_snapshot(snapshot);
        }
    }

    /// Run the main event loop.
    pub fn run(&mut self) {
        self.run_until(&AtomicBool::new(false));
    }

    /// Run until a host requests a clean stop; the caller only sets the flag.
    pub fn run_until(&mut self, stop: &AtomicBool) {
        // The delivery trace is thread-local and delivery happens on this
        // thread, so it can only be switched on from here.
        if self.dashboard.is_some() {
            moirai_protocol::state::trace::set_enabled(true);
        }
        eprintln!("[{}] Entering main event loop", self.replica_id);
        loop {
            if stop.load(AtomicOrdering::Relaxed) {
                #[cfg(feature = "crypto")]
                self.checkpoint_histories(true);
                return;
            }
            // --- Adapter-submitted operations and batches ---
            //
            // A submission its adapter abandoned is skipped: its caller has
            // been told it was not applied, and that must stay true.
            while let Ok(intake) = self.adapter_op_rx.try_recv() {
                match intake {
                    Intake::Op(OpEnvelope {
                        op,
                        log_id,
                        claim,
                        reply,
                    }) => {
                        if claim.take() {
                            let _ = reply.send(self.submit_op(log_id, op));
                        }
                    }
                    Intake::Batch(BatchEnvelope {
                        ops,
                        log_id,
                        base,
                        claim,
                        reply,
                    }) => {
                        if claim.take() {
                            let _ = reply.send(self.submit_batch(log_id, ops, base.as_deref()));
                        }
                    }
                }
            }

            // --- Control commands (pause/resume/peers) ---
            while let Ok(cmd) = self.ctrl_rx.try_recv() {
                self.handle_control_cmd(cmd);
            }

            // --- A migration's copy, one short step at a time ---
            self.advance_copies();

            // --- Governance moved by a hand other than this loop's ---
            self.follow_governance();

            // --- Peers the bootnode has told us about since the last pass ---
            self.reconcile_discovered_peers();

            // --- Still nothing? Ask again. ---
            self.poll_state_transfer();

            // --- A model may have brought its own metamodel by now, and
            //     either it is the one the log was bound under or the
            //     binding is wrong. ---
            self.resolve_bindings();

            // --- Accept new inbound TCP connections ---
            self.transport.accept_connections().ok();

            // --- Inbound network messages ---
            while let Ok(Some((from, msg))) = self.transport.try_recv() {
                self.handle_transport_message(from, msg);
            }

            // --- Monitoring, if anyone asked for it ---
            self.collect_deliveries();
            self.report_to_dashboard();

            #[cfg(feature = "crypto")]
            self.checkpoint_histories(false);

            thread::sleep(Duration::from_millis(10));
        }
    }

    /// For every hosted log that still has nothing, ask *one* peer for a state
    /// transfer, and move on if it does not deliver.
    ///
    /// This used to ask every connected peer on every round, on the grounds
    /// that a refusal is cheap and that a donor dying mid-transfer must not
    /// strand the joiner. The first half of that is true; the second half does
    /// not need it. A peer that *can* serve sends its whole log, so asking all
    /// of them costs N transfers where one would do — measured on containers, a
    /// joiner at 2 735 operations pulled 3.1 MB across 2 x N answers and threw
    /// all but one away, after decoding each.
    ///
    /// So: one donor at a time per log, with [`STATE_TRANSFER_RETRY`] as its
    /// deadline. Silence past the deadline, or an explicit refusal, passes the
    /// turn to the next peer that has not been asked this round — which is the
    /// T5 property the old comment defended, at one transfer instead of N.
    /// Once everybody has been asked the round restarts, no faster than the
    /// interval, so a session where nobody yet has history does not spin.
    ///
    /// Stops by itself for each log: the moment anything is delivered —
    /// adopted, replayed or locally applied — `has_no_history` goes false and
    /// this becomes one comparison per loop iteration for that log.
    ///
    /// On a governed node (DT.20, note 28 section 3.3) rotation passes over
    /// every peer that is not a writer at this node's current heads, each
    /// request carries a fresh nonce, and the timer is the only thing that
    /// retires one: its nonce is kept, so that a late answer to it is named
    /// `stale_nonce`, until the next adoption.
    ///
    /// One pass of the state-transfer step the event loop runs, public so that
    /// a harness can drive the lifecycle by hand.
    pub fn poll_state_transfer(&mut self) {
        if self.import_log.is_none() {
            // This node cannot adopt. Nothing below is meaningful in that
            // state and it must not be carried into a later one.
            for log in self.logs.values_mut() {
                log.transfer = TransferState::default();
            }
            return;
        }
        let mut peers: Option<Vec<PeerId>> = None;
        let now = Instant::now();
        let governed = self.plane.is_some();
        let log_ids: Vec<LogId> = self.logs.keys().cloned().collect();
        for log_id in log_ids {
            let Some(log) = self.logs.get_mut(&log_id) else {
                continue;
            };
            if !log.has_no_history() {
                // This log no longer needs a transfer. On an ungoverned node
                // its state is dropped, as before DT.20. On a governed one the
                // round is over but the nonces stay as they are: only adoption
                // consumes a request, only the timer retires one, and the last
                // consumed nonce is kept for as long as the log is hosted.
                if !governed {
                    log.transfer = TransferState::default();
                } else {
                    log.transfer.donors_tried.clear();
                }
                continue;
            }
            let peers = peers
                .get_or_insert_with(|| Self::transfer_donors(&self.transport, self.plane.as_ref()));
            if peers.is_empty() {
                return;
            }

            let transfer = &mut log.transfer;
            let waited = transfer
                .last_request
                .map(|last| now.duration_since(last))
                .unwrap_or(STATE_TRANSFER_RETRY);
            if transfer.donor.is_some() {
                if waited < STATE_TRANSFER_RETRY {
                    // A request is outstanding and still within its deadline.
                    continue;
                }
                // It is not coming. `donors_tried` already holds this peer,
                // so the next choice below is somebody else.
                transfer.retire(governed);
            }

            let next = match peers
                .iter()
                .find(|peer| !transfer.donors_tried.contains(peer))
            {
                Some(peer) => peer.clone(),
                None => {
                    // Everybody connected has been asked. Start again — a peer
                    // that had nothing a moment ago may have something now —
                    // but not faster than the interval, or a session in which
                    // nobody yet has history would spin on refusals.
                    if waited < STATE_TRANSFER_RETRY {
                        continue;
                    }
                    transfer.donors_tried.clear();
                    peers[0].clone()
                }
            };

            let Some(nonce) = fresh_nonce() else {
                eprintln!(
                    "[{}] no fresh nonce for a state request for log {}; not asking",
                    self.replica_id, log_id
                );
                continue;
            };
            transfer.donors_tried.push(next.clone());
            transfer.ask(next.clone(), nonce, now);
            self.request_state_transfer(&log_id, &next, nonce);
        }
    }

    /// The connected peers a log with no history may ask, in the transport's
    /// order: every one on an ungoverned node, and on a governed node only the
    /// writers at its current heads (note 28 section 3.2), so a stranger is
    /// never asked.
    fn transfer_donors(transport: &T, plane: Option<&SharedPlane>) -> Vec<PeerId> {
        transport
            .peers()
            .into_iter()
            .filter(|p| p.status == crate::transport::PeerStatus::Connected)
            .map(|p| p.id)
            .filter(|id| plane.is_none_or(|plane| plane.read().admits_principal(id)))
            .collect()
    }

    /// Ask `peer` for `log_id` now, with a fresh nonce, making it the asked
    /// donor; a request outstanding for the log is retired as the retry timer
    /// would retire it. The harness's stand-in for the timer (DT.20), which
    /// asks whomever it is told to.
    pub fn request_state_from(&mut self, log_id: &LogId, peer: &PeerId) {
        let Some(nonce) = fresh_nonce() else {
            eprintln!(
                "[{}] no fresh nonce for a state request for log {}; not asking",
                self.replica_id, log_id
            );
            return;
        };
        let governed = self.plane.is_some();
        let Some(log) = self.logs.get_mut(log_id) else {
            return;
        };
        let transfer = &mut log.transfer;
        if transfer.donor.is_some() {
            transfer.retire(governed);
        }
        if !transfer.donors_tried.contains(peer) {
            transfer.donors_tried.push(peer.clone());
        }
        transfer.ask(peer.clone(), nonce, Instant::now());
        self.request_state_transfer(log_id, peer, nonce);
    }

    /// The asked donor and the nonce of the state request outstanding for
    /// `log_id`; `None` when there is none or the log is not hosted.
    pub fn outstanding_state_request(&self, log_id: &LogId) -> Option<(PeerId, [u8; 32])> {
        self.logs.get(log_id)?.transfer.outstanding()
    }

    /// The state transfers `log_id` refused, by reason, spelled as note 28
    /// section 3.6 spells them; empty for a log this node does not host.
    pub fn transfer_refusals(&self, log_id: &LogId) -> BTreeMap<String, u64> {
        self.logs
            .get(log_id)
            .map(|log| {
                log.transfer_refused
                    .iter()
                    .map(|(reason, count)| ((*reason).to_owned(), *count))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Fold the newest bootnode roster into the transport's address book and
    /// dial whatever is new.
    ///
    /// Cheap when nothing arrived, which is every iteration but one per
    /// interval: the poll thread does the waiting, this only drains a channel.
    /// `connect()` skips peers already connected, so a roster that has not
    /// changed costs one `HashMap` lookup per member.
    fn reconcile_discovered_peers(&mut self) {
        let Some(discovery) = &self.discovery else {
            return;
        };
        let Some(roster) = discovery.latest_roster() else {
            return;
        };
        let session = discovery.session().to_string();

        // Where a pair that cannot dial each other can meet. The transport
        // decides whether it needs one; a `DirectTransport` ignores this
        // entirely, which is what keeps the whole path additive.
        if let Some(relay) = &roster.relay {
            self.transport.set_relay(&session, relay);
        }

        for peer in roster.peers {
            self.transport.add_peer(peer.id, peer.addr);
        }

        // Dial on *every* roster, not only when the roster changed. A first
        // dial can fail because the peer is not listening yet, and gating the
        // retry on a membership change would reintroduce dial-once for exactly
        // the peers that need retrying. `connect_to_peers()` skips anything
        // already connected, so a settled mesh costs one map lookup per member
        // per interval, and `connect()` carries the `SyncRequest` that gives a
        // newly dialled peer our history and asks for theirs.
        self.connect();
    }

    /// Process a control command from the HTTP thread.
    fn handle_control_cmd(&mut self, cmd: ControlCmd) {
        match cmd {
            ControlCmd::Pause { peer_id, reply } => {
                if !reply.take() {
                    return;
                }
                let result = Self::unit_result_to_op_result(
                    self.transport.pause_peer(&peer_id),
                    format!("Paused peer '{}'", peer_id),
                    format!("Failed to pause '{}'", peer_id),
                );
                let _ = reply.send(result);
            }
            ControlCmd::Resume { peer_id, reply } => {
                if !reply.take() {
                    return;
                }
                let result = match self.transport.resume_peer(&peer_id) {
                    Ok(()) => {
                        let buffered = self.transport.drain_buffer(&peer_id);
                        let count = buffered.len();
                        for msg in buffered {
                            self.handle_transport_message(peer_id.clone(), msg);
                        }
                        // Request delta sync from the peer
                        self.request_sync(&peer_id);
                        OpResult {
                            success: true,
                            message: format!(
                                "Resumed peer '{}', delivered {} buffered msgs, requested sync",
                                peer_id, count
                            ),
                        }
                    }
                    Err(e) => OpResult {
                        success: false,
                        message: format!("Failed to resume '{}': {}", peer_id, e),
                    },
                };
                let _ = reply.send(result);
            }
            ControlCmd::PauseAll { reply } => {
                if !reply.take() {
                    return;
                }
                let result = Self::unit_result_to_op_result(
                    self.transport.pause_all(),
                    "All peers paused".to_string(),
                    "Failed".to_string(),
                );
                let _ = reply.send(result);
            }
            ControlCmd::ResumeAll { reply } => {
                if !reply.take() {
                    return;
                }
                // Collect paused peer IDs first
                let paused: Vec<String> = self
                    .transport
                    .peers()
                    .into_iter()
                    .filter(|p| p.status == crate::transport::PeerStatus::Paused)
                    .map(|p| p.id)
                    .collect();
                let _ = self.transport.resume_all();
                // Drain buffers and sync for each
                let mut total_buffered = 0;
                for peer_id in &paused {
                    let buffered = self.transport.drain_buffer(peer_id);
                    total_buffered += buffered.len();
                    for msg in buffered {
                        self.handle_transport_message(peer_id.clone(), msg);
                    }
                    self.request_sync(peer_id);
                }
                let _ = reply.send(OpResult {
                    success: true,
                    message: format!(
                        "Resumed {} peers, delivered {} buffered msgs",
                        paused.len(),
                        total_buffered
                    ),
                });
            }
            ControlCmd::Peers { reply } => {
                let peers: Vec<serde_json::Value> = self
                    .transport
                    .peers()
                    .into_iter()
                    .map(|p| {
                        json!({
                            "id": p.id,
                            "status": format!("{:?}", p.status),
                            "buffered": self.transport.buffered_count(&p.id),
                        })
                    })
                    .collect();
                let _ = reply.send(json!({ "peers": peers }));
            }
            ControlCmd::Query { reply } => {
                let default_log = self.default_log.clone();
                let read = self.state_read(&default_log).unwrap_or_else(|| StateRead {
                    state: json!({ "error": "the default log is not hosted" }),
                    version: String::new(),
                });
                let _ = reply.send(read);
            }
            ControlCmd::Operations { reply } => {
                // Serialize all logged operations of the default log
                let operations: Vec<serde_json::Value> = self
                    .logs
                    .get(&self.default_log)
                    .into_iter()
                    .flat_map(|log| log.operation_log.iter())
                    .filter_map(|op| serde_json::to_value(op).ok())
                    .collect();

                let _ = reply.send(json!({
                    "operations": operations,
                    "count": operations.len()
                }));
            }
            ControlCmd::Metrics { reply } => {
                let _ = reply.send(self.metrics());
            }
            ControlCmd::Models { reply } => {
                let _ = reply.send(self.models());
            }
            ControlCmd::Register {
                model_id,
                metamodel_id,
                reply,
            } => {
                if reply.take() {
                    let _ = reply.send(self.register(model_id, metamodel_id));
                }
            }
            ControlCmd::QueryLog { log_id, reply } => {
                let _ = reply.send(self.state_read(&log_id));
            }
            ControlCmd::QueryLogIdentified { log_id, reply } => {
                let _ = reply.send(self.identified_state_read(&log_id));
            }
            ControlCmd::LogMetrics { log_id, reply } => {
                let metrics = self.logs.get(&log_id).map(|log| self.log_metrics(log));
                let _ = reply.send(metrics);
            }
            ControlCmd::LogFrontier { log_id, reply } => {
                let frontier = self
                    .logs
                    .get(&log_id)
                    .map(|log| log.replica.delivered_frontier());
                let _ = reply.send(frontier);
            }
            #[cfg(feature = "crypto")]
            ControlCmd::Capture { log_id, reply } => {
                let _ = reply.send(self.capture_read(&log_id));
            }
            ControlCmd::Binding { log_id, reply } => {
                let _ = reply.send(self.bound_descriptor(&log_id));
            }
            ControlCmd::AddMetamodel { text, reply } => {
                if reply.take() {
                    let _ = reply.send(self.add_metamodel(text));
                }
            }
            ControlCmd::GovernanceSubmit { ops, reply } => {
                if reply.take() {
                    let _ = reply.send(self.submit_governance(ops));
                }
            }
            #[cfg(feature = "crypto")]
            ControlCmd::GovernanceAdmin { op, reply } => {
                if reply.take() {
                    let _ = reply.send(self.admin_governance(*op));
                }
            }
            ControlCmd::GovernanceView { reply } => {
                let _ = reply.send(self.governance_view());
            }
            ControlCmd::GovernanceExport { reply } => {
                let answer = self
                    .plane
                    .as_ref()
                    .map(|plane| governance_api::export(&plane.read()));
                let _ = reply.send(answer);
            }
            ControlCmd::GovernanceOp { hash, reply } => {
                let answer = self
                    .plane
                    .as_ref()
                    .map(|plane| governance_api::lookup(&plane.read(), &hash));
                let _ = reply.send(answer);
            }
            ControlCmd::Hosts { log_id, reply } => {
                let _ = reply.send(self.logs.contains_key(&log_id));
            }
            ControlCmd::Migrate {
                log_id,
                metamodel_id,
                deadline,
                reply,
            } => {
                // Planned before it is taken, since a plan writes nothing,
                // and taken only while what remains of the route's deadline
                // still holds as long again: writing the cut reads the model
                // as planning did, so the answer comes inside the route's
                // bound (SI.13, M8). A migration not taken is dropped
                // unanswered, which the route answers 504, and is never
                // carried out.
                if Instant::now() >= deadline {
                    return;
                }
                let plan = match self.plan_migration(&log_id, metamodel_id) {
                    Ok(plan) => plan,
                    Err(refused) => {
                        if reply.take() {
                            let _ = reply.send(Err(refused));
                        }
                        return;
                    }
                };
                if Instant::now() + plan.planned > deadline {
                    eprintln!(
                        "[{}] not taking the migration of model {}: planning it took {} ms, \
                         more than is left of its deadline",
                        self.replica_id,
                        log_id,
                        plan.planned.as_millis()
                    );
                    return;
                }
                if reply.take() {
                    let _ = reply.send(self.carry_out_migration(&log_id, plan, deadline));
                }
            }
            ControlCmd::Rebase {
                log_id,
                metamodel_id,
                drops,
                reply,
            } => {
                // One loop step, as a cut is: taken before it is carried
                // out, and dropped unanswered when its route gave up first.
                if reply.take() {
                    let _ = reply.send(self.rebase(&log_id, metamodel_id, &drops));
                }
            }
            ControlCmd::Migration { log_id, reply } => {
                let _ = reply.send(self.migration_status(&log_id));
            }
            ControlCmd::Leave { reply } => {
                if !reply.take() {
                    return;
                }
                // A replica has no shutdown path — `run()` never returns and
                // the process is killed from outside — so departure cannot be
                // announced on the way out. This is the announcement: stop
                // re-registering and tell the directory to drop us, while the
                // replica keeps running and keeps answering its peers.
                //
                // It is deliberately *only* a directory departure. Every peer
                // still has this replica in its matrix clock, so causal
                // stability keeps waiting for it exactly as it would for a
                // crash. Making a leave advance stability is phase 2.
                let result = match &self.discovery {
                    Some(discovery) => {
                        discovery.leave();
                        self.discovery = None;
                        OpResult {
                            success: true,
                            message: "deregistered from the bootnode session".to_string(),
                        }
                    }
                    None => OpResult {
                        success: false,
                        message: "discovery is not enabled; nothing to leave".to_string(),
                    },
                };
                let _ = reply.send(result);
            }
        }
    }

    /// Everything an observer needs to plot causal stability over time: the
    /// default log's counters ([`log_metrics`]) beside the node's.
    ///
    /// Field notes, because the names are easy to misread:
    ///
    /// - `stable_prefix` only advances when *every* known replica has
    ///   acknowledged. One silent member freezes it, and that freeze is the
    ///   phenomenon the phase-1 rig exists to measure.
    /// - `retained_ops` is the replication buffer, pruned only as
    ///   `stable_prefix` advances. It is the growth curve, and the closest
    ///   observable proxy for PO-Log length — the Arachne-generated composite
    ///   logs do not expose their unstable length through `IsLog`.
    /// - `ops_applied` counts operations *originated* here. Use it, never
    ///   `/api/operations`, which double-counts remote deliveries.
    /// - `routes` says how each peer is reached — `direct`, `relayed`, or
    ///   `unreachable`. Additive: it is `{}` for a transport with one way of
    ///   reaching a peer, and no other field changed to make room for it.
    /// - `hosted_logs` and `frames_not_hosted` are the node's, not any log's:
    ///   how many logs it hosts, and how many frames it filtered for carrying
    ///   an id it hosts nothing under. Additive, like `routes`.
    ///
    /// [`log_metrics`]: GenericNode::log_metrics
    fn metrics(&self) -> serde_json::Value {
        let mut metrics = self
            .logs
            .get(&self.default_log)
            .map(|log| self.log_metrics(log))
            .unwrap_or_else(|| json!({ "replica_id": self.replica_id }));
        let peers = self.transport.peers();
        let routes: serde_json::Map<String, serde_json::Value> = self
            .transport
            .routes()
            .into_iter()
            .map(|(peer, route)| (peer, json!(route)))
            .collect();
        if let Some(fields) = metrics.as_object_mut() {
            fields.insert(
                "peer_count".to_string(),
                json!(peers
                    .iter()
                    .filter(|p| p.status == crate::transport::PeerStatus::Connected)
                    .count()),
            );
            fields.insert("peers_known".to_string(), json!(peers.len()));
            fields.insert("routes".to_string(), json!(routes));
            fields.insert("hosted_logs".to_string(), json!(self.logs.len()));
            fields.insert(
                "frames_not_hosted".to_string(),
                json!(self.frames_not_hosted),
            );
        }
        metrics
    }

    /// One hosted log's counters. `foreign_log_refusals` is the per-log
    /// counter that must stay at zero once frames route by id — see
    /// `frames_not_hosted` on the node for the one that is expected to move.
    /// `held_ops` is the number of operations the log's admission gate holds
    /// (the stability report's `held`), and `transfer_refused` the state
    /// transfers it refused, by reason as note 28 section 3.6 spells them,
    /// `{}` when there is none (DT.14).
    fn log_metrics(&self, log: &HostedLog<L>) -> serde_json::Value {
        let stability = log.replica.stability();
        let stable_version: serde_json::Map<String, serde_json::Value> = stability
            .stable_version
            .iter()
            .map(|(id, seq)| (id.clone(), json!(seq)))
            .collect();
        let metrics = json!({
            "replica_id": self.replica_id,
            "log_id": log.replica.log_id().as_str(),
            "stable_prefix": stability.stable_prefix,
            "stable_version": stable_version,
            "delivered_ops": stability.delivered,
            "retained_ops": stability.retained,
            "pending_ops": stability.pending,
            "known_replicas": stability.known_replicas,
            "ops_applied": log.local_ops,
            "foreign_log_refusals": log.replica.foreign_log_refusals(),
            "held_ops": stability.held,
            "transfer_refused": log.transfer_refused,
        });
        #[cfg(feature = "crypto")]
        let metrics = {
            let mut metrics = metrics;
            let broken = self
                .histories
                .get(log.replica.log_id())
                .is_some_and(|writer| writer.lock().unwrap_or_else(|e| e.into_inner()).is_broken());
            metrics["capture_invariant_broken"] = json!(broken);
            metrics
        };
        metrics
    }
}

// =============================================================================
// Convenience constructor
// =============================================================================

impl<L: IsLog<Command = <L as IsLog>::Update>> GenericNode<L, AnyTransport<L::Update>>
where
    L::Update: NetworkOp,
{
    /// Create a node over the transport `MOIRAI_TRANSPORT` names, Zenoh when
    /// it is unset (convenience wrapper around [`with_transport`]). Panics if
    /// the transport variables are refused.
    ///
    /// * `replica_id` — unique identifier for this replica.
    /// * `members` — all replica IDs in the cluster (including self).
    /// * `listen_port` — TCP port for peer connections.
    /// * `peer_addresses` — map of `peer_id → "host:port"` for outbound connections.
    ///
    /// [`with_transport`]: GenericNode::with_transport
    pub fn new(
        replica_id: String,
        members: &[&str],
        listen_port: u16,
        peer_addresses: HashMap<String, String>,
    ) -> Self {
        let transport = AnyTransport::from_env(replica_id.clone(), listen_port, peer_addresses)
            .expect("Failed to create the transport");
        Self::with_transport(replica_id, members, transport)
    }

    /// [`new`], except the node hosts the log named `log_id` as its default
    /// log instead of minting a fresh one (convenience wrapper around
    /// [`with_transport_and_log_id`]).
    ///
    /// [`new`]: GenericNode::new
    /// [`with_transport_and_log_id`]: GenericNode::with_transport_and_log_id
    pub fn new_with_log_id(
        replica_id: String,
        members: &[&str],
        listen_port: u16,
        peer_addresses: HashMap<String, String>,
        log_id: LogId,
    ) -> Self {
        let transport = AnyTransport::from_env(replica_id.clone(), listen_port, peer_addresses)
            .expect("Failed to create the transport");
        Self::with_transport_and_log_id(replica_id, members, transport, log_id)
    }

    /// [`new_with_log_id`], over a replication listener the caller has
    /// already bound (convenience wrapper around
    /// [`with_transport_and_log_id`]).
    ///
    /// For a node started on port 0 (NW.02): the caller binds, reads the port
    /// the kernel chose, reports it, and only then learns its peers and
    /// builds the node, so the members are the peers it was given, exactly
    /// as with [`new_with_log_id`].
    ///
    /// [`new_with_log_id`]: GenericNode::new_with_log_id
    /// [`with_transport_and_log_id`]: GenericNode::with_transport_and_log_id
    pub fn with_listener_and_log_id(
        replica_id: String,
        members: &[&str],
        listener: TcpListener,
        peer_addresses: HashMap<String, String>,
        log_id: LogId,
    ) -> Self {
        let transport =
            AnyTransport::from_env_with_listener(replica_id.clone(), listener, peer_addresses)
                .expect("Failed to create the transport");
        Self::with_transport_and_log_id(replica_id, members, transport, log_id)
    }
}

impl<L: IsLog + QueryableLog, T: CrdtTransport<Op = L::Update>> GenericNode<L, T>
where
    L::Update: NetworkOp,
{
    /// Enable the `GET /api/state` endpoint by wiring up the query function.
    /// Call this after `new()` and before `run()`.
    pub fn enable_state_query(&mut self) {
        self.query_fn = Some(|replica| L::query_state_json(replica.inner()));
        self.identified_query_fn = Some(|replica| L::query_identified_state_json(replica.inner()));
    }
}

impl<L: IsLog + TransferableLog, T: CrdtTransport<Op = L::Update>> GenericNode<L, T>
where
    L::Update: NetworkOp,
{
    /// Allow this replica to serve and to accept a state transfer.
    ///
    /// Opt-in, like [`enable_state_query`], and for the same reason: a
    /// hand-written log that is not serialisable must keep working. Without it
    /// a joiner can still catch up — but only on the events its peers have not
    /// yet compacted away, which is the phase-1 behaviour and the gap this
    /// phase closes.
    ///
    /// [`enable_state_query`]: GenericNode::enable_state_query
    pub fn enable_state_transfer(&mut self) {
        self.export_log = Some(L::export_log);
        self.import_log = Some(L::import_log);
    }

    /// Install the application's header hook beside its import function
    /// (DT.20, note 28 section 3.6 step 9). A governed joiner hands it the
    /// detached log a transfer imported and compares what it reads with the
    /// request and the donor's statement; a governed donor names the rules
    /// digest it reads from its own log. Without it a governed joiner refuses
    /// every transfer rather than skip the check.
    pub fn enable_transfer_header(&mut self, hook: TransferHeaderFn<L>) {
        self.transfer_header_fn = Some(hook);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Mutex;

    use super::*;
    use crate::transport::{PeerInfo, TransportResult};
    use crate::workload::Rng;
    use moirai_crdt::set::ewflag_set::EWFlagSetLog;
    use moirai_crdt::set::update::SetUpdate as EWFlagSet;
    use moirai_protocol::data_type::query::Read;

    type Op = EWFlagSet<String>;
    type Log = EWFlagSetLog<String>;
    type TestNode = GenericNode<Log, RecordingTransport>;

    /// Records everything sent and broadcast, and receives nothing: enough
    /// transport to feed `handle_transport_message` and inspect the node's
    /// answer, or to carry one node's frames to another by hand.
    ///
    /// Generic over the operation so the batch tests can run a list, whose
    /// operations name positions, beside the set every other test runs.
    struct RecordingTransport<O: NetworkOp = Op> {
        id: PeerId,
        sent: Vec<(PeerId, TransportMessage<O>)>,
        broadcast: Vec<TransportMessage<O>>,
    }

    impl<O: NetworkOp> RecordingTransport<O> {
        fn new(id: &str) -> Self {
            Self {
                id: id.to_string(),
                sent: Vec::new(),
                broadcast: Vec::new(),
            }
        }
    }

    impl<O: NetworkOp> CrdtTransport for RecordingTransport<O> {
        type Op = O;

        fn local_id(&self) -> &PeerId {
            &self.id
        }

        fn send(&mut self, peer: &PeerId, msg: TransportMessage<O>) -> TransportResult<()> {
            self.sent.push((peer.clone(), msg));
            Ok(())
        }

        fn broadcast(&mut self, msg: TransportMessage<O>) -> TransportResult<()> {
            self.broadcast.push(msg);
            Ok(())
        }

        fn try_recv(&mut self) -> TransportResult<Option<(PeerId, TransportMessage<O>)>> {
            Ok(None)
        }

        fn peers(&self) -> Vec<PeerInfo> {
            Vec::new()
        }

        fn is_connected(&self, _peer: &PeerId) -> bool {
            false
        }

        fn pause_peer(&mut self, _peer: &PeerId) -> TransportResult<()> {
            Ok(())
        }

        fn resume_peer(&mut self, _peer: &PeerId) -> TransportResult<()> {
            Ok(())
        }

        fn pause_all(&mut self) -> TransportResult<()> {
            Ok(())
        }

        fn resume_all(&mut self) -> TransportResult<()> {
            Ok(())
        }

        fn buffered_count(&self, _peer: &PeerId) -> usize {
            0
        }

        fn accept_connections(&mut self) -> TransportResult<Vec<PeerId>> {
            Ok(Vec::new())
        }
    }

    /// The behaviour-tree model of the validation plan, `a1b2…`.
    fn bt() -> LogId {
        LogId::parse("a1b2a1b2a1b2a1b2a1b2a1b2a1b2a1b2").unwrap()
    }

    /// The SimpleUML model of the validation plan, `c3d4…`.
    fn uml() -> LogId {
        LogId::parse("c3d4c3d4c3d4c3d4c3d4c3d4c3d4c3d4").unwrap()
    }

    /// A node hosting `logs`, the first of them as its default log, over a
    /// recording transport, able to serve and accept a state transfer.
    fn node(id: &str, logs: &[LogId]) -> TestNode {
        let (first, rest) = logs.split_first().expect("a node hosts at least one log");
        let mut node = TestNode::with_transport_and_log_id(
            id.to_string(),
            &[id],
            RecordingTransport::new(id),
            first.clone(),
        );
        for log in rest {
            node.host_log(log.clone()).expect("a fresh id");
        }
        node.enable_state_transfer();
        node
    }

    /// The members of the set a hosted log holds, sorted.
    fn members(node: &TestNode, log_id: &LogId) -> BTreeSet<String> {
        node.hosted(log_id)
            .unwrap_or_else(|| panic!("{} is hosted", log_id))
            .query(&Read::new())
            .into_iter()
            .collect()
    }

    /// A bare peer hosting one log, for frames that come from outside a node.
    fn peer(id: &str, log_id: LogId) -> LogReplica<Log> {
        LogReplica::bootstrap_with_log_id(id.to_string(), &[id], log_id)
    }

    fn add(value: &str) -> Op {
        EWFlagSet::Add(value.to_string())
    }

    /// Every frame `node` broadcast since the last call, in order.
    fn take_broadcast(node: &mut TestNode) -> Vec<TransportMessage<Op>> {
        std::mem::take(&mut node.transport.broadcast)
    }

    /// The key the `bt` descriptor is served under in these tests. Any opaque
    /// string does: the node compares it with what `key_of` answers and reads
    /// nothing inside it.
    const BT_KEY: &str = "sha256:bt";

    /// The set member a header occupies in this set-valued log.
    const HEADER_PREFIX: &str = "__model:";

    fn key_of(metamodel_id: &serde_json::Value) -> Option<String> {
        metamodel_id
            .get("digest")
            .and_then(serde_json::Value::as_str)
            .map(str::to_string)
    }

    /// The header as a set can carry one: a member naming the model and the
    /// descriptor it is bound to, written by the creator alone.
    fn header(model_id: &LogId, descriptor: &ServedDescriptor) -> Vec<Op> {
        vec![add(&format!(
            "{HEADER_PREFIX}{model_id}:{}",
            descriptor.key
        ))]
    }

    /// An intake guard in the shape the node binary installs: the header is
    /// written once, so a local operation that touches it is refused. The
    /// log and its descriptor are handed over and not needed for this rule.
    fn refuse_header_writes(_: &LogId, _: &ServedDescriptor, op: &Op) -> Result<(), String> {
        match op {
            EWFlagSet::Add(member) | EWFlagSet::Remove(member)
                if member.starts_with(HEADER_PREFIX) =>
            {
                Err(format!(
                    "`{member}` is the model header, written once at creation"
                ))
            }
            EWFlagSet::Clear => Err("clearing the log would erase the model header".into()),
            _ => Ok(()),
        }
    }

    /// A node able to register models under the `bt` descriptor, hosting a
    /// default log of its own beside them.
    fn registering(id: &str) -> TestNode {
        let mut node = node(id, &[LogId::generate()]);
        node.serve_metamodels(vec![ServedDescriptor {
            key: BT_KEY.to_string(),
            listing: json!({ "nsURI": "http://www.example.org/behaviortree", "digest": BT_KEY }),
            text: bt_descriptor_text(),
        }]);
        node.enable_registration(key_of, header);
        node
    }

    /// The `bt` descriptor's text, in the shape [`describe`] reads: the
    /// served text has to describe back to the key it is served under, or
    /// the node's own round trip through the application could not be
    /// exercised at all.
    fn bt_descriptor_text() -> String {
        json!({ "digest": BT_KEY, "nsURI": "http://www.example.org/behaviortree" }).to_string()
    }

    /// Where a log keeps the descriptor it was opened with, in this toy
    /// log: one set member with the text behind a prefix. The interpreted
    /// node keeps it in `ModelLog::descriptor`, written by the opening
    /// `Install`; what matters to the node below is only that the
    /// application can hand it back.
    const DESCRIPTOR_PREFIX: &str = "__descriptor:";

    /// An [`AdoptFn`] in miniature: the descriptor this log carries, if it
    /// carries one.
    fn carried(replica: &LogReplica<Log>) -> Option<String> {
        replica
            .query(&Read::new())
            .into_iter()
            .find_map(|member| member.strip_prefix(DESCRIPTOR_PREFIX).map(str::to_string))
    }

    /// The operation that puts a descriptor into a model's own history.
    fn opened_with(text: &str) -> Op {
        add(&format!("{DESCRIPTOR_PREFIX}{text}"))
    }

    fn bt_id() -> serde_json::Value {
        json!({ "digest": BT_KEY })
    }

    /// The key a descriptor posted while the node runs is served under, in
    /// this test's toy description rule.
    const UML_KEY: &str = "sha256:uml";

    /// An application's [`DescribeFn`] in miniature: the text is a JSON
    /// object carrying its own `digest` and `nsURI`, and anything else is
    /// refused with the reason. The real one parses a descriptor; the point
    /// here is that the node calls it and reads nothing itself.
    fn describe(text: &str) -> Result<ServedDescriptor, String> {
        let parsed: serde_json::Value =
            serde_json::from_str(text).map_err(|err| format!("not JSON: {err}"))?;
        let digest = parsed
            .get("digest")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| "no `digest`".to_string())?;
        let ns_uri = parsed
            .get("nsURI")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default();
        Ok(ServedDescriptor {
            key: digest.to_string(),
            listing: json!({ "nsURI": ns_uri, "digest": digest }),
            text: text.to_string(),
        })
    }

    fn uml_descriptor_text() -> String {
        json!({ "digest": UML_KEY, "nsURI": "http://www.example.org/simpleuml" }).to_string()
    }

    /// `ip19`, at the level below the containers: a descriptor the node did
    /// not hold at startup is served while it runs, and a model registers
    /// under it immediately — with nothing restarted and no second list.
    #[test]
    fn a_descriptor_added_while_the_node_runs_is_served_and_registered_under() {
        let mut node = registering("n");
        let uml_id = json!({ "digest": UML_KEY });

        assert_eq!(
            node.register(None, uml_id.clone()),
            Err(RegisterRefused::UnknownMetamodel(uml_id.clone())),
            "the node holds no such descriptor yet"
        );
        assert_eq!(
            node.add_metamodel(uml_descriptor_text()),
            Err(ServeRefused::NotEnabled),
            "and it was started without the hook that could take one"
        );

        node.enable_metamodel_upload(describe);
        let served = node
            .add_metamodel(uml_descriptor_text())
            .expect("the description hook read it");
        assert_eq!(served.key, UML_KEY);
        assert!(served.added);
        assert_eq!(
            node.descriptors()
                .iter()
                .map(|held| held.key.clone())
                .collect::<Vec<_>>(),
            vec![BT_KEY.to_string(), UML_KEY.to_string()],
            "the descriptor the node started with is still served beside it"
        );

        let registered = node
            .register(None, uml_id)
            .expect("a model registers under the new key with nothing restarted");
        assert!(registered.created);
        assert!(node.hosts(&registered.model_id));
        // And the model the node could already host still can be.
        assert!(node.register(None, bt_id()).is_ok());
    }

    #[test]
    fn the_same_descriptor_posted_twice_changes_nothing() {
        let mut node = registering("n");
        node.enable_metamodel_upload(describe);

        assert!(node.add_metamodel(uml_descriptor_text()).unwrap().added);
        let again = node.add_metamodel(uml_descriptor_text()).unwrap();
        assert!(!again.added, "the second post added a second copy");
        assert_eq!(node.descriptors().len(), 2);
    }

    #[test]
    fn a_body_the_application_cannot_describe_is_refused_with_its_reason() {
        let mut node = registering("n");
        node.enable_metamodel_upload(describe);

        match node.add_metamodel("not a descriptor at all".to_string()) {
            Err(ServeRefused::Unreadable(why)) => assert!(why.contains("not JSON"), "{why}"),
            other => panic!("{other:?}"),
        }
        match node.add_metamodel(json!({ "nsURI": "u" }).to_string()) {
            Err(ServeRefused::Unreadable(why)) => assert!(why.contains("digest"), "{why}"),
            other => panic!("{other:?}"),
        }
        assert_eq!(
            node.descriptors().len(),
            1,
            "a refused body left the list as it was"
        );
    }

    #[test]
    fn a_state_request_for_a_foreign_log_is_refused_naming_both_ids() {
        let ours = LogId::parse("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa").unwrap();
        let theirs = LogId::parse("ffffffffffffffffffffffffffffffff").unwrap();
        let mut node = GenericNode::<Log, RecordingTransport>::with_transport_and_log_id(
            "a".to_string(),
            &["a"],
            RecordingTransport::new("a"),
            ours.clone(),
        );
        assert_eq!(node.log_id(), &ours, "the node hosts the log it was given");

        node.handle_transport_message(
            "b".to_string(),
            TransportMessage::StateRequest {
                id: "b".to_string(),
                log_id: theirs.clone(),
            },
        );

        let (to, answer) = node.transport.sent.pop().expect("the request was answered");
        assert_eq!(to, "b");
        match answer {
            TransportMessage::StateUnavailable { reason, log_id } => {
                assert_eq!(log_id, ours, "the refusal is stamped with the donor's log");
                // Both ids, because the reason line is the only symptom an
                // operator gets and either id alone is ungreppable on the
                // other side.
                assert!(
                    reason.contains(ours.as_str()) && reason.contains(theirs.as_str()),
                    "the refusal must name both logs, got: {reason}"
                );
            }
            other => panic!("expected StateUnavailable, got {other:?}"),
        }
    }

    /// M-E2's member-table assertion, at the two points the validation plan
    /// reads it: a node hosting sixteen and sixty-four logs holds one
    /// `str_to_int` map and one `Translator`, the ones inside the single
    /// `Interner` every log's handle points at, and not one per log.
    #[cfg(feature = "test_utils")]
    #[test]
    fn at_sixteen_and_sixty_four_hosted_logs_the_node_holds_one_member_table() {
        for n in [16usize, 64] {
            let logs: Vec<LogId> = (0..n).map(|i| LogId::from_bytes([i as u8; 16])).collect();
            let node = node("n", &logs);
            assert_eq!(node.hosted_logs().count(), n);

            assert_eq!(
                node.member_tables(),
                1,
                "at {n} hosted logs the node holds more than one member table"
            );
        }
    }

    #[test]
    fn mp1_dispatch_hands_a_frame_to_the_log_whose_id_matches() {
        let mut node = node("n", &[bt(), uml()]);
        let mut editor = peer("editor", uml());
        // The state and what was delivered into it — not the whole stability
        // snapshot, whose member list is the node's and grows when any
        // hosted log hears from a peer.
        let bt_before = (
            members(&node, &bt()),
            node.hosted(&bt()).unwrap().stability().delivered,
        );

        let event = editor.send(add("Class")).expect("an enabled operation");
        node.handle_transport_message("editor".to_string(), TransportMessage::Event { event });

        assert_eq!(
            members(&node, &uml()),
            BTreeSet::from(["Class".to_string()]),
            "the Class did not land in the UML model"
        );
        assert_eq!(
            members(&node, &bt()),
            BTreeSet::new(),
            "the Class landed in the behaviour tree"
        );
        assert_eq!(
            (
                members(&node, &bt()),
                node.hosted(&bt()).unwrap().stability().delivered
            ),
            bt_before,
            "the behaviour tree changed"
        );
        assert_eq!(node.hosted(&bt()).unwrap().foreign_log_refusals(), 0);
        assert_eq!(node.hosted(&uml()).unwrap().foreign_log_refusals(), 0);
        assert_eq!(node.frames_not_hosted(), 0);
    }

    #[test]
    fn mp2_a_frame_for_an_unhosted_log_is_filtered_and_counted() {
        let mut node = node("n", &[bt()]);
        let bt_before = node.hosted(&bt()).unwrap().stability();
        let frames = frames_for_an_unhosted_log();
        let expected = frames.len() as u64;

        for frame in frames {
            node.handle_transport_message("writer".to_string(), frame);
        }

        assert!(!node.hosts(&uml()), "a frame made the node host a log");
        assert_eq!(
            node.hosted(&bt()).unwrap().stability(),
            bt_before,
            "the behaviour tree changed"
        );
        assert_eq!(members(&node, &bt()), BTreeSet::new());
        assert_eq!(
            node.frames_not_hosted(),
            expected,
            "the filter did not count once per frame"
        );
        assert_eq!(node.hosted(&bt()).unwrap().foreign_log_refusals(), 0);
    }

    /// The filter counts and now also remembers. The id is in hand when the
    /// frame is dropped, and a second editor wanting to join that model would
    /// otherwise have to be told it by hand.
    #[test]
    fn a_frame_for_an_unhosted_log_leaves_its_id_behind_and_hosting_takes_it_back() {
        let mut node = node("n", &[bt()]);
        assert_eq!(
            node.seen_not_hosted().count(),
            0,
            "a node that has seen nothing listed something"
        );
        assert_eq!(
            node.models()["seen"],
            json!([]),
            "the empty case is not an empty list"
        );

        for frame in frames_for_an_unhosted_log() {
            node.handle_transport_message("writer".to_string(), frame);
        }

        assert_eq!(
            node.seen_not_hosted().cloned().collect::<Vec<_>>(),
            vec![uml()],
            "the filter dropped the id with the frame"
        );
        assert_eq!(node.models()["seen"], json!([uml().as_str()]));
        assert!(!node.hosts(&uml()), "a frame made the node host a log");

        node.host_log(uml()).expect("the node did not host it yet");

        assert_eq!(
            node.seen_not_hosted().count(),
            0,
            "a model the node now hosts is still offered as one it could join"
        );
        assert_eq!(node.models()["seen"], json!([]));
        let hosted: Vec<String> = node
            .hosted_logs()
            .map(|id| id.as_str().to_string())
            .collect();
        assert!(
            hosted.contains(&uml().as_str().to_string()),
            "the id left the seen list without joining the hosted one"
        );
    }

    /// Every id is remembered: past the old cap of sixty-four the list keeps growing.
    #[test]
    fn the_seen_list_keeps_every_id_and_the_counter_counts_every_frame() {
        let mut node = node("n", &[bt()]);
        let wanted = 72;
        for i in 0..wanted {
            let id = LogId::parse(&format!("{:032x}", i + 1)).expect("32 hex characters");
            let mut writer = peer("writer", id);
            let event = writer.send(add("Class")).expect("an enabled operation");
            node.handle_transport_message("writer".to_string(), TransportMessage::Event { event });
        }

        assert_eq!(
            node.seen_not_hosted().count(),
            wanted,
            "an id seen was not remembered"
        );
        assert_eq!(
            node.frames_not_hosted(),
            wanted as u64,
            "a frame went uncounted"
        );
    }

    #[test]
    fn mp16_a_state_request_for_an_unhosted_log_is_answered_unavailable_naming_the_id() {
        let mut node = node("donor", &[bt(), uml()]);
        node.apply_op(add("Sequence"));
        node.apply_op_to(&uml(), add("Class"));
        let third = LogId::parse("e5f6e5f6e5f6e5f6e5f6e5f6e5f6e5f6").unwrap();
        let before = (
            node.hosted(&bt()).unwrap().stability(),
            node.hosted(&uml()).unwrap().stability(),
        );

        node.handle_transport_message(
            "joiner".to_string(),
            TransportMessage::StateRequest {
                id: "joiner".to_string(),
                log_id: third.clone(),
            },
        );

        let (to, answer) = node.transport.sent.pop().expect("the request was answered");
        assert_eq!(to, "joiner");
        match answer {
            TransportMessage::StateUnavailable { reason, .. } => assert!(
                reason.contains(third.as_str()),
                "the refusal must name the id asked for, got: {reason}"
            ),
            other => panic!("a snapshot was served for a log the donor does not have: {other:?}"),
        }
        assert_eq!(node.frames_not_hosted(), 1);
        assert_eq!(
            (
                node.hosted(&bt()).unwrap().stability(),
                node.hosted(&uml()).unwrap().stability()
            ),
            before,
            "a hosted model changed"
        );
    }

    #[test]
    fn mp17_held_back_frames_for_one_model_do_not_stall_the_other() {
        let mut a = node("a", &[bt(), uml()]);
        let mut b = node("b", &[bt(), uml()]);
        a.apply_op(add("Sequence"));
        a.apply_op_to(&uml(), add("Class"));
        a.apply_op(add("Fallback"));
        a.apply_op_to(&uml(), add("Property"));
        let (held, flowing): (Vec<_>, Vec<_>) = take_broadcast(&mut a).into_iter().partition(
            |frame| matches!(frame, TransportMessage::Event { event } if *event.log_id() == bt()),
        );
        assert_eq!((held.len(), flowing.len()), (2, 2));

        for frame in flowing {
            b.handle_transport_message("a".to_string(), frame);
        }
        assert_eq!(
            members(&b, &uml()),
            members(&a, &uml()),
            "the UML model waited on frames for a model nobody is touching"
        );
        assert_eq!(
            members(&b, &bt()),
            BTreeSet::new(),
            "held frames were delivered"
        );

        for frame in held {
            b.handle_transport_message("a".to_string(), frame);
        }
        assert_eq!(members(&b, &bt()), members(&a, &bt()));
        assert_eq!(members(&b, &uml()), members(&a, &uml()));
        for log in [bt(), uml()] {
            assert_eq!(b.hosted(&log).unwrap().foreign_log_refusals(), 0);
        }
    }

    /// Two nodes, four models, a seeded workload tagged with a model, and
    /// frames delivered in an interleaved order drawn from the seed.
    ///
    /// The single-model reference runs are bare peers that host one model
    /// each and see only that model's frames: what a node hosting the four
    /// ends with must equal what a node hosting only one would have.
    #[test]
    fn mp14_two_nodes_four_models_converge_per_model_with_no_cross_talk() {
        let seed = std::env::var("MP14_SEED")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0x5eed_0000_0000_0014u64);
        let mut rng = Rng::new(seed);
        let models = [
            bt(),
            LogId::parse("a1b2a1b2a1b2a1b2a1b2a1b2a1b2a1b3").unwrap(),
            uml(),
            LogId::parse("c3d4c3d4c3d4c3d4c3d4c3d4c3d4c3d5").unwrap(),
        ];
        let vocabulary = [
            ["Sequence", "Fallback", "Action", "Condition"],
            ["Sequence", "Fallback", "Action", "Condition"],
            ["Class", "Property", "Operation", "Package"],
            ["Class", "Property", "Operation", "Package"],
        ];
        let mut nodes = [node("a", &models), node("b", &models)];
        let mut references: Vec<[LogReplica<Log>; 2]> = models
            .iter()
            .map(|log| [peer("a", log.clone()), peer("b", log.clone())])
            .collect();

        // Rounds. Within a round every step is applied on one node and on
        // that node's bare twin for the same model with nothing delivered,
        // so both runs give each operation the same causal past — enable
        // wins between concurrent operations and not between sequential
        // ones, so the two runs must agree on which is which. At the end of
        // the round everything pending is delivered: to the nodes in an
        // interleaving drawn from the seed, in which frames of different
        // models cross and a model's own frames arrive out of order, and to
        // the twins in order. Both are then caught up, and the next round
        // starts from equal states.
        for _round in 0..4 {
            let mut frames: Vec<(usize, TransportMessage<Op>)> = Vec::new();
            let mut reference_frames: Vec<(usize, usize, _)> = Vec::new();
            for _ in 0..10 {
                let model = rng.below(models.len());
                let writer = rng.below(2);
                let word = vocabulary[model][rng.below(4)];
                let op = if rng.below(4) == 0 {
                    EWFlagSet::Remove(word.to_string())
                } else {
                    add(word)
                };
                let result = nodes[writer].apply_op_to(&models[model], op.clone());
                assert!(result.success, "seed {seed}: {}", result.message);
                let event = references[model][writer]
                    .send(op)
                    .expect("the reference accepts what the node accepted");
                reference_frames.push((model, 1 - writer, event));
                for frame in take_broadcast(&mut nodes[writer]) {
                    frames.push((1 - writer, frame));
                }
            }

            for i in (1..frames.len()).rev() {
                frames.swap(i, rng.below(i + 1));
            }
            for (receiver, frame) in frames {
                let from = if receiver == 0 { "b" } else { "a" };
                nodes[receiver].handle_transport_message(from.to_string(), frame);
            }
            for (model, receiver, event) in reference_frames {
                references[model][receiver].receive(event);
            }
        }

        for (model, log) in models.iter().enumerate() {
            let on_a = members(&nodes[0], log);
            let on_b = members(&nodes[1], log);
            let expected: BTreeSet<String> = references[model][0]
                .query(&Read::new())
                .into_iter()
                .collect();
            assert_eq!(
                on_a, on_b,
                "seed {seed}: model {log} differs between the nodes"
            );
            assert_eq!(
                on_a, expected,
                "seed {seed}: model {log} differs from its single-model run"
            );
            for node in &nodes {
                assert_eq!(
                    node.hosted(log).unwrap().foreign_log_refusals(),
                    0,
                    "seed {seed}: a frame was handed to a log that does not own it"
                );
            }
        }
        for node in &nodes {
            assert_eq!(node.frames_not_hosted(), 0, "seed {seed}");
        }
    }

    /// mp2's frames: one of every id-carrying variant, all stamped with a log
    /// the node under test does not host.
    /// The creator registers the model and writes into it; the joiner
    /// registers the same id and writes nothing; one transfer, driven by hand,
    /// carries the header across.
    #[test]
    fn mp18_the_header_written_by_the_creator_arrives_intact_at_a_joiner() {
        let mut creator = registering("creator");
        let mut joiner = registering("joiner");
        let Registered { model_id, created } = creator
            .register(None, bt_id())
            .expect("the creator holds the bt descriptor");
        assert!(created);
        creator.apply_op_to(&model_id, add("Sequence"));

        let joined = joiner
            .register(Some(model_id.clone()), bt_id())
            .expect("the joiner holds the bt descriptor");
        assert!(!joined.created);
        assert_eq!(
            joiner.hosted(&model_id).unwrap().stability().delivered,
            0,
            "a joiner wrote something at registration"
        );

        creator.handle_transport_message(
            "joiner".to_string(),
            TransportMessage::StateRequest {
                id: "joiner".to_string(),
                log_id: model_id.clone(),
            },
        );
        let (to, response) = creator
            .transport
            .sent
            .pop()
            .expect("the request was answered");
        assert_eq!(to, "joiner");
        assert!(
            matches!(response, TransportMessage::StateResponse { .. }),
            "the creator did not serve its log: {response:?}"
        );
        joiner.handle_transport_message("creator".to_string(), response);

        let creators = members(&creator, &model_id);
        assert_eq!(members(&joiner, &model_id), creators);
        let headers: Vec<&String> = creators
            .iter()
            .filter(|member| member.starts_with(HEADER_PREFIX))
            .collect();
        assert_eq!(
            headers,
            vec![&format!("{HEADER_PREFIX}{model_id}:{BT_KEY}")],
            "one header, the creator's, naming the model and its metamodel"
        );
        let joiners_log = &joiner.logs[&model_id];
        assert_eq!(
            joiners_log.local_ops, 0,
            "the joiner originated an operation"
        );
        assert!(
            !joiners_log.operation_log.iter().any(
                |op| matches!(op, EWFlagSet::Add(member) if member.starts_with(HEADER_PREFIX))
            ),
            "the joiner's own operation log holds a header write"
        );
    }

    /// The guard runs on the adapter intake of a registered log and nowhere
    /// else: the opening operations went through, the default log stays as
    /// it was.
    #[test]
    fn the_intake_guard_refuses_on_a_registered_log_and_not_on_the_default_log() {
        let mut node = registering("n");
        node.enable_op_guard(refuse_header_writes);
        let Registered { model_id, .. } = node.register(None, bt_id()).expect("created");
        let before = members(&node, &model_id);
        assert_eq!(before.len(), 1, "the header was not written at creation");

        let refused = node.submit_op(
            Some(model_id.clone()),
            add(&format!("{HEADER_PREFIX}rewritten")),
        );
        assert!(!refused.success, "{}", refused.message);
        assert_eq!(members(&node, &model_id), before, "the header moved");
        assert!(
            node.submit_op(Some(model_id.clone()), add("Sequence"))
                .success,
            "an ordinary operation on the registered log was refused"
        );
        let default_log = node.log_id().clone();
        assert!(
            node.submit_op(None, add(&format!("{HEADER_PREFIX}unbound")))
                .success,
            "the default log is unbound and must stay unguarded"
        );
        assert_eq!(members(&node, &default_log).len(), 1);
    }

    /// **MP33**, the Moirai half — the guard is consulted for a registered
    /// log and for nothing else: not the default log, and not a log hosted
    /// with no binding. The generated crate holds the other half, over HTTP
    /// with the real descriptor.
    #[test]
    fn mp33_the_default_log_and_a_log_with_no_binding_are_never_checked() {
        static CALLS: Mutex<Vec<LogId>> = Mutex::new(Vec::new());
        fn counting(log_id: &LogId, descriptor: &ServedDescriptor, _: &Op) -> Result<(), String> {
            assert_eq!(
                descriptor.key, BT_KEY,
                "the guard was handed a descriptor the log was not registered under"
            );
            CALLS.lock().unwrap().push(log_id.clone());
            Ok(())
        }
        let mut node = registering("n");
        node.host_log(uml()).expect("a fresh id");
        node.enable_op_guard(counting);
        let Registered { model_id, .. } = node.register(None, bt_id()).expect("created");

        assert!(
            node.submit_op(Some(model_id.clone()), add("Sequence"))
                .success
        );
        assert!(node.submit_op(None, add("anything")).success);
        assert!(node.submit_op(Some(uml()), add("Class")).success);
        assert_eq!(
            *CALLS.lock().unwrap(),
            vec![model_id],
            "the guard ran for the default log or for the unbound log"
        );
    }

    /// **MP35** — the guard runs at the intake only, and two operations that
    /// each pass it survive on both nodes. `a` submits one malformed
    /// operation and a `Sequence` named `patrol`, `b` a `Fallback` named
    /// `patrol`; every frame is delivered both ways by hand. The guard saw
    /// exactly the three submissions and no received frame, the refused
    /// operation left no frame on the transport, and both `patrol` members
    /// are on both nodes with the two states equal.
    #[test]
    fn mp35_the_guard_runs_at_the_intake_only_and_two_conforming_writes_both_survive() {
        static CALLS: Mutex<Vec<String>> = Mutex::new(Vec::new());
        fn refuse_malformed(_: &LogId, _: &ServedDescriptor, op: &Op) -> Result<(), String> {
            let member = match op {
                EWFlagSet::Add(member) | EWFlagSet::Remove(member) => member.as_str(),
                EWFlagSet::Clear => "",
            };
            CALLS.lock().unwrap().push(member.to_string());
            if member.starts_with("malformed:") {
                Err(format!("`{member}` is malformed"))
            } else {
                Ok(())
            }
        }
        let mut a = registering("a");
        let mut b = registering("b");
        a.enable_op_guard(refuse_malformed);
        b.enable_op_guard(refuse_malformed);
        let Registered { model_id, .. } = a.register(None, bt_id()).expect("created");
        b.register(Some(model_id.clone()), bt_id()).expect("joined");
        for frame in take_broadcast(&mut a) {
            b.handle_transport_message("a".to_string(), frame);
        }
        assert_eq!(
            members(&a, &model_id),
            members(&b, &model_id),
            "the header did not arrive"
        );

        let refused = a.submit_op(
            Some(model_id.clone()),
            add("malformed:Class under BehaviorTree.child"),
        );
        assert!(!refused.success, "the malformed operation was applied");
        assert!(
            take_broadcast(&mut a).is_empty(),
            "a frame was recorded for the refused operation"
        );
        assert!(
            a.submit_op(Some(model_id.clone()), add("Sequence:patrol"))
                .success
        );
        assert!(
            b.submit_op(Some(model_id.clone()), add("Fallback:patrol"))
                .success
        );
        for frame in take_broadcast(&mut a) {
            b.handle_transport_message("a".to_string(), frame);
        }
        for frame in take_broadcast(&mut b) {
            a.handle_transport_message("b".to_string(), frame);
        }

        assert_eq!(
            *CALLS.lock().unwrap(),
            vec![
                "malformed:Class under BehaviorTree.child".to_string(),
                "Sequence:patrol".to_string(),
                "Fallback:patrol".to_string(),
            ],
            "the guard ran for something other than the three submissions"
        );
        let on_a = members(&a, &model_id);
        assert_eq!(on_a, members(&b, &model_id), "the two nodes disagree");
        assert!(on_a.contains("Sequence:patrol") && on_a.contains("Fallback:patrol"));
        assert!(!on_a.iter().any(|member| member.starts_with("malformed:")));
        assert_eq!(
            a.hosted(&model_id).unwrap().stability().delivered,
            b.hosted(&model_id).unwrap().stability().delivered,
        );
    }

    fn frames_for_an_unhosted_log() -> Vec<TransportMessage<Op>> {
        let mut writer = peer("writer", uml());
        let reader = peer("reader", uml());
        writer.send(add("Class")).expect("an enabled operation");
        let event = writer.send(add("Property")).expect("an enabled operation");
        let batch = writer.pull(reader.since());
        vec![
            TransportMessage::Event { event },
            TransportMessage::Batch { batch },
            TransportMessage::SyncRequest {
                since: reader.since(),
            },
            TransportMessage::StateRequest {
                id: "reader".to_string(),
                log_id: uml(),
            },
            TransportMessage::StateResponse {
                snapshot: writer.snapshot(),
                log: LogPayload::Plain(serde_json::Value::Null),
                log_id: uml(),
            },
        ]
    }

    /// A sibling that has received a frame it cannot yet deliver holds no
    /// history by the `delivered` count and still cannot survive the member
    /// table being rebuilt under it: `Tcsb::follow_shared_interner` re-seats
    /// a clock only while its inbox and outbox are empty. Found by M-E3's
    /// first run, where two of five replicas died at that assertion while
    /// joining sixteen models. The node refuses the transfer for the
    /// sibling's sake, asks for a delta sync instead, and the held frame
    /// still delivers once its predecessor arrives.
    #[test]
    fn a_reordering_transfer_is_refused_while_a_sibling_holds_an_undelivered_frame() {
        // `n` joined both models empty; its table orders itself first.
        let mut n = node("n", &[bt(), uml()]);
        // A writer of the UML model `n` has never met: its first event is
        // withheld, its second arrives and waits in the inbox.
        let mut writer = peer("writer", uml());
        let first = writer.send(add("Class")).expect("an enabled operation");
        let second = writer.send(add("Property")).expect("an enabled operation");
        n.handle_transport_message(
            "writer".to_string(),
            TransportMessage::Event { event: second },
        );
        let waiting = n.hosted(&uml()).unwrap().stability();
        assert_eq!(
            (waiting.delivered, waiting.pending),
            (0, 1),
            "the second event should wait for the first"
        );

        // A donor of the behaviour tree with history, ordering [donor]: it
        // disagrees with `n`'s at index 0, so adopting would rebuild the table.
        let mut donor = node("donor", &[bt()]);
        donor.apply_op(add("Sequence"));
        donor.handle_transport_message(
            "n".to_string(),
            TransportMessage::StateRequest {
                id: "n".to_string(),
                log_id: bt(),
            },
        );
        let (_, response) = donor
            .transport
            .sent
            .pop()
            .expect("the request was answered");
        assert!(matches!(response, TransportMessage::StateResponse { .. }));
        n.handle_transport_message("donor".to_string(), response);

        // The held frame's predecessor arrives. Under a table rebuilt by the
        // adoption this is where the UML log dies (`follow_shared_interner`'s
        // assertion), which is the symptom the rig showed.
        n.handle_transport_message(
            "writer".to_string(),
            TransportMessage::Event { event: first },
        );

        assert_eq!(
            members(&n, &bt()),
            BTreeSet::new(),
            "the snapshot was adopted over a sibling holding an undelivered frame"
        );
        assert!(
            n.transport.sent.iter().any(|(to, msg)| to == "donor"
                && matches!(msg, TransportMessage::SyncRequest { since } if *since.log_id() == bt())),
            "the refusal did not fall back to a delta sync: {:?}",
            n.transport.sent
        );
        assert_eq!(
            members(&n, &uml()),
            BTreeSet::from(["Class".to_string(), "Property".to_string()]),
            "the held frame and its predecessor did not both deliver"
        );
        assert_eq!(n.hosted(&uml()).unwrap().stability().delivered, 2);
    }

    /// **IP33** — a binding a node happens to hold is a claim about the
    /// model, and the model's own history is what checks it.
    ///
    /// Found in the browser, rehearsing the demo. `a` holds two languages
    /// and creates a model in `uml`. `b` holds only `bt`, and joins that
    /// model naming `bt`, because `bt` is what `b`'s dropdown could offer.
    /// Nothing refuses it and nothing can: the log is empty at that moment,
    /// so there is nothing to check the key against. The binding went
    /// straight to `Held` — no pending state, no adoption, no comparison —
    /// and `GET /api/model/{id}/metamodel` then answered `bt` for a `uml`
    /// model, which is what an editor types the document against, and it
    /// reports the model's own classes as unknown.
    ///
    /// So: once `a`'s history lands, `b` must stop answering for that model.
    /// The control is the model beside it, joined under the same key and
    /// genuinely written in it, whose route must go on answering exactly as
    /// it did — the fix is a check, not a refusal to serve.
    ///
    /// Both assertions are made through the real event loop and the real
    /// route, because the route's answer is the defect.
    #[test]
    fn ip33_a_held_binding_the_model_contradicts_stops_serving_its_descriptor() {
        use crate::http_api::testing::{free_port, request};

        let mut a = registering("a");
        a.enable_metamodel_upload(describe);
        a.add_metamodel(uml_descriptor_text()).expect("uml is read");

        let mut b = registering("b");
        b.enable_metamodel_upload(describe);
        b.enable_descriptor_adoption(carried);

        // `a` opens one model in each language, each carrying the
        // descriptor it was opened with, as an `Install` does.
        let Registered {
            model_id: wrong, ..
        } = a
            .register(None, json!({ "digest": UML_KEY }))
            .expect("a holds uml");
        assert!(
            a.apply_op_to(&wrong, opened_with(&uml_descriptor_text()))
                .success
        );
        let Registered {
            model_id: right, ..
        } = a.register(None, bt_id()).expect("a holds bt");
        assert!(
            a.apply_op_to(&right, opened_with(&bt_descriptor_text()))
                .success
        );

        // `b` joins both naming `bt`, the one language it holds. The second
        // is true, the first is not, and nothing here can tell them apart.
        b.register(Some(wrong.clone()), bt_id()).expect("joined");
        b.register(Some(right.clone()), bt_id()).expect("joined");
        for log_id in [&wrong, &right] {
            assert_eq!(
                b.bound_descriptor(log_id),
                Some(BoundDescriptor::Key(BT_KEY.to_string())),
                "a join under a key this node holds binds straight to it, unchecked"
            );
        }

        for frame in take_broadcast(&mut a) {
            b.handle_transport_message("a".to_string(), frame);
        }

        let port = free_port();
        b.start_http(port);
        std::thread::spawn(move || b.run());

        // The loop resolves on its first pass; poll so the test does not
        // race the thread that owns the node now.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let (mut status, mut body) = (0u16, String::new());
        while std::time::Instant::now() < deadline {
            (status, body) = request(port, &format!("GET /api/model/{wrong}/metamodel"), None);
            if status == 404 {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(
            status, 404,
            "the node went on serving a descriptor for a model it cannot say the language of: \
             {body}"
        );

        let (status, body) = request(port, &format!("GET /api/model/{right}/metamodel"), None);
        assert_eq!(status, 200, "the model that really is a bt model: {body}");
        assert_eq!(
            body,
            bt_descriptor_text(),
            "the control model stopped being served, so this is a refusal and not a check"
        );

        // The language `b` could not read is served by `b` now, listed
        // beside the one it started with: a wrong binding is a fact about
        // one model, not about the descriptor it turned out to carry.
        let (status, body) = request(port, "GET /api/metamodels", None);
        assert_eq!(status, 200);
        assert!(
            body.contains(UML_KEY) && body.contains(BT_KEY),
            "b should serve both descriptors by now: {body}"
        );

        // And the model is still hosted and still converging: the binding is
        // wrong, the log is not.
        let (status, _) = request(port, &format!("GET /api/model/{wrong}/state"), None);
        assert_eq!(status, 200, "the mis-bound model stopped reading out");
    }

    /// mp2's setup, read back through the real HTTP adapter and the real
    /// event loop: the per-log counter on the model route, the node's two on
    /// the unscoped one.
    #[test]
    fn mp4_the_metrics_expose_the_filter_and_the_refusal_counters() {
        use crate::http_api::testing::{free_port, request};

        let mut node = node("n", &[bt()]);
        let frames = frames_for_an_unhosted_log();
        let filtered = frames.len() as u64;
        for frame in frames {
            node.handle_transport_message("writer".to_string(), frame);
        }
        let port = free_port();
        node.start_http(port);
        std::thread::spawn(move || node.run());
        let parse =
            |body: &str| serde_json::from_str::<serde_json::Value>(body).expect("json body");

        let (status, body) = request(port, &format!("GET /api/model/{}/metrics", bt()), None);
        let per_log = parse(&body);
        assert_eq!(status, 200, "{body}");
        assert_eq!(
            per_log["foreign_log_refusals"].as_u64(),
            Some(0),
            "{per_log}"
        );
        assert_eq!(per_log["log_id"].as_str(), Some(bt().as_str()));

        let (status, body) = request(port, "GET /api/metrics", None);
        let node_wide = parse(&body);
        assert_eq!(status, 200, "{body}");
        assert_eq!(
            node_wide["frames_not_hosted"].as_u64(),
            Some(filtered),
            "{node_wide}"
        );
        assert_eq!(node_wide["hosted_logs"].as_u64(), Some(1), "{node_wide}");
        assert_eq!(
            node_wide["foreign_log_refusals"].as_u64(),
            Some(0),
            "{node_wide}"
        );

        let (status, body) = request(port, &format!("GET /api/model/{}/metrics", uml()), None);
        assert_eq!(
            status, 404,
            "metrics were served for a log the node does not host: {body}"
        );
    }

    // ------------------------------------------------------------- batches

    /// The members of a set log as `GET /api/model/{id}/state` would serve
    /// them in these tests, sorted.
    fn members_json(replica: &LogReplica<Log>) -> serde_json::Value {
        let mut members: Vec<String> = replica.query(&Read::new()).into_iter().collect();
        members.sort();
        json!(members)
    }

    #[test]
    fn a_batch_is_applied_in_one_step_and_moves_the_version_by_its_length() {
        let mut node = node("n", &[bt()]);
        let before = node.version_of(&bt()).expect("hosted");

        let result = node.submit_batch(
            Some(bt()),
            vec![add("a"), add("b"), add("c")],
            Some(&before),
        );

        assert_eq!(result.outcome, BatchOutcome::Applied, "{}", result.message);
        assert_eq!((result.applied, result.of, result.refused_at), (3, 3, None));
        assert_eq!(
            members(&node, &bt()),
            BTreeSet::from(["a".to_string(), "b".to_string(), "c".to_string()])
        );
        let frames = take_broadcast(&mut node);
        assert!(
            matches!(frames.as_slice(), [TransportMessage::Batch { batch }] if batch.batch().events().len() == 3),
            "a batch goes to the peers as one frame holding its three events"
        );
        let after = node.version_of(&bt()).expect("hosted");
        assert_eq!(result.version.as_deref(), Some(after.as_str()));
        let count =
            |version: &str| -> usize { version.rsplit('.').next().unwrap().parse().unwrap() };
        assert_eq!(count(&after), count(&before) + 3);
        assert_eq!(
            before.split('.').next(),
            after.split('.').next(),
            "one process, one incarnation"
        );
    }

    #[test]
    fn a_batch_computed_before_a_delivery_is_stale_and_applies_nothing() {
        let mut node = node("n", &[bt()]);
        let read = node.version_of(&bt()).expect("hosted");
        // A peer's operation is delivered between the read and the batch.
        let mut writer = peer("writer", bt());
        let event = writer.send(add("x")).expect("enabled");
        node.handle_transport_message("writer".to_string(), TransportMessage::Event { event });
        let moved = node.version_of(&bt()).expect("hosted");
        assert_ne!(read, moved, "a delivery must move the version");

        let stale = node.submit_batch(Some(bt()), vec![add("a"), add("b")], Some(&read));

        assert_eq!(stale.outcome, BatchOutcome::Stale, "{}", stale.message);
        assert_eq!((stale.applied, stale.of), (0, 2));
        assert_eq!(stale.version.as_deref(), Some(moved.as_str()));
        assert_eq!(members(&node, &bt()), BTreeSet::from(["x".to_string()]));
        assert!(
            take_broadcast(&mut node).is_empty(),
            "a stale batch sent a frame"
        );

        // Computed again against the version the refusal named, it applies.
        let again = node.submit_batch(Some(bt()), vec![add("a"), add("b")], Some(&moved));
        assert_eq!(again.outcome, BatchOutcome::Applied, "{}", again.message);
        assert_eq!(members(&node, &bt()).len(), 3);
    }

    #[test]
    fn the_guard_is_asked_about_the_whole_batch_before_anything_is_applied() {
        let mut node = registering("n");
        node.enable_op_guard(refuse_header_writes);
        let Registered { model_id, .. } = node.register(None, bt_id()).expect("created");
        let before = members(&node, &model_id);
        take_broadcast(&mut node);

        let result = node.submit_batch(
            Some(model_id.clone()),
            vec![
                add("Sequence"),
                add(&format!("{HEADER_PREFIX}rewritten")),
                add("Fallback"),
            ],
            None,
        );

        assert_eq!(result.outcome, BatchOutcome::Refused, "{}", result.message);
        assert_eq!((result.applied, result.refused_at), (0, Some(1)));
        assert_eq!(
            members(&node, &model_id),
            before,
            "an operation before the refused one was applied"
        );
        assert!(take_broadcast(&mut node).is_empty());
    }

    #[test]
    fn a_batch_for_a_log_the_node_does_not_host_is_answered_as_such() {
        let mut node = node("n", &[bt()]);
        let result = node.submit_batch(Some(uml()), vec![add("a")], None);
        assert_eq!(result.outcome, BatchOutcome::NotHosted);
        assert_eq!((result.applied, result.version), (0, None));
    }

    type ListOp = moirai_crdt::list::update::ListUpdate<char>;
    type ListLog =
        moirai_protocol::state::po_log::GraphLog<moirai_crdt::list::eg_walker::List<char>>;
    type ListNode = GenericNode<ListLog, RecordingTransport<ListOp>>;

    fn list_node(id: &str, log_id: LogId) -> ListNode {
        ListNode::with_transport_and_log_id(
            id.to_string(),
            &[id],
            RecordingTransport::new(id),
            log_id,
        )
    }

    fn insert(ch: char, pos: usize) -> ListOp {
        ListOp::insert(ch, pos)
    }

    fn text(replica: &LogReplica<ListLog>) -> String {
        replica.query(&Read::<String>::new())
    }

    /// Carry every frame `node` broadcast since the last call to `peer`.
    fn carry(node: &mut ListNode, peer: &mut LogReplica<ListLog>) {
        for frame in std::mem::take(&mut node.transport.broadcast) {
            match frame {
                TransportMessage::Event { event } => peer.receive(event),
                TransportMessage::Batch { batch } => peer.receive_batch(batch),
                _ => {}
            }
        }
    }

    #[test]
    fn a_log_refusal_inside_a_batch_reports_exactly_the_prefix_applied() {
        let mut node = list_node("n", bt());
        let result = node.submit_batch(
            None,
            vec![
                insert('a', 0),
                insert('b', 1),
                insert('c', 9),
                insert('d', 3),
            ],
            None,
        );

        assert_eq!(result.outcome, BatchOutcome::Refused, "{}", result.message);
        assert_eq!(
            (result.applied, result.of, result.refused_at),
            (2, 4, Some(2))
        );
        assert!(
            result.message.contains("out of bounds"),
            "{}",
            result.message
        );
        assert_eq!(text(node.hosted(&bt()).unwrap()), "ab");
        let frames = std::mem::take(&mut node.transport.broadcast);
        assert!(
            matches!(frames.as_slice(), [TransportMessage::Batch { batch }] if batch.batch().events().len() == 2),
            "the applied prefix goes to the peers, and nothing after it"
        );
        assert_eq!(result.version, node.version_of(&bt()));
    }

    /// The ip10 race, at the node: an edit computed against `ab` appends
    /// `c` then `d`, positions 2 and 3, while a peer puts `X` at the front.
    ///
    /// Submitted one operation at a time, the peer's `X` can be delivered
    /// between the two, and `d` then lands at position 3 of `Xabc`, before
    /// `c`: the edit is split. As one batch, the delivery is either before
    /// the batch, which is then stale and applies nothing, or after it; the
    /// edit is computed again against `Xab` in the first case, and in both
    /// `cd` arrives whole, on both replicas.
    #[test]
    fn a_peer_delivery_cannot_land_inside_a_batch() {
        // One at a time, the peer's delivery between the two operations.
        let (mut node, mut writer) = (list_node("n", bt()), peer_list("w"));
        seed_ab(&mut node, &mut writer);
        let front = writer.send(insert('X', 0)).expect("enabled");
        assert!(node.submit_op(None, insert('c', 2)).success);
        node.handle_transport_message("w".into(), TransportMessage::Event { event: front });
        assert!(node.submit_op(None, insert('d', 3)).success);
        assert_eq!(
            text(node.hosted(&bt()).unwrap()),
            "Xabdc",
            "the race this test is about no longer shows one operation at a time"
        );

        // As a batch, the delivery first: the batch is stale, and computed
        // again against the new read it applies whole.
        let (mut node, mut writer) = (list_node("n", bt()), peer_list("w"));
        seed_ab(&mut node, &mut writer);
        let read = node.version_of(&bt()).unwrap();
        let front = writer.send(insert('X', 0)).expect("enabled");
        node.handle_transport_message("w".into(), TransportMessage::Event { event: front });
        let stale = node.submit_batch(None, vec![insert('c', 2), insert('d', 3)], Some(&read));
        assert_eq!(stale.outcome, BatchOutcome::Stale);
        assert_eq!(
            text(node.hosted(&bt()).unwrap()),
            "Xab",
            "a stale batch wrote"
        );
        let reread = node.version_of(&bt()).unwrap();
        let applied = node.submit_batch(None, vec![insert('c', 3), insert('d', 4)], Some(&reread));
        assert_eq!(
            applied.outcome,
            BatchOutcome::Applied,
            "{}",
            applied.message
        );
        carry(&mut node, &mut writer);
        assert_eq!(text(node.hosted(&bt()).unwrap()), "Xabcd");
        assert_eq!(text(&writer), "Xabcd", "the replicas disagree");

        // As a batch, the delivery after: the batch applies against the
        // read it was computed from, and the peer's insert merges around it.
        let (mut node, mut writer) = (list_node("n", bt()), peer_list("w"));
        seed_ab(&mut node, &mut writer);
        let read = node.version_of(&bt()).unwrap();
        let front = writer.send(insert('X', 0)).expect("enabled");
        let applied = node.submit_batch(None, vec![insert('c', 2), insert('d', 3)], Some(&read));
        assert_eq!(
            applied.outcome,
            BatchOutcome::Applied,
            "{}",
            applied.message
        );
        node.handle_transport_message("w".into(), TransportMessage::Event { event: front });
        carry(&mut node, &mut writer);
        assert_eq!(text(node.hosted(&bt()).unwrap()), "Xabcd");
        assert_eq!(text(&writer), "Xabcd", "the replicas disagree");
    }

    /// A batch reaches a peer node as one frame, which the peer delivers in
    /// one step: no read on the peer can land between two of its operations,
    /// just as none could on the node that applied it.
    #[test]
    fn a_batch_reaches_a_peer_as_one_frame_delivered_in_one_step() {
        let mut node = list_node("n", bt());
        let mut peer = list_node("p", bt());
        let applied = node.submit_batch(
            None,
            vec![insert('a', 0), insert('b', 1), insert('c', 2)],
            None,
        );
        assert_eq!(
            applied.outcome,
            BatchOutcome::Applied,
            "{}",
            applied.message
        );
        let frames = std::mem::take(&mut node.transport.broadcast);
        assert_eq!(frames.len(), 1, "one frame for the whole batch");
        let before = peer.version_of(&bt()).unwrap();
        for frame in frames {
            peer.handle_transport_message("n".into(), frame);
        }
        assert_eq!(text(peer.hosted(&bt()).unwrap()), "abc");
        let count =
            |version: &str| -> usize { version.rsplit('.').next().unwrap().parse().unwrap() };
        assert_eq!(count(&peer.version_of(&bt()).unwrap()), count(&before) + 3);
    }

    /// A batch whose frame would be larger than a relay takes in one frame
    /// goes out one frame per operation, as every operation did before.
    #[test]
    fn a_batch_too_large_for_one_frame_goes_out_one_frame_per_operation() {
        let mut node = node("n", &[bt()]);
        let big = "x".repeat(MAX_STATE_TRANSFER_BYTES / 2);
        let result = node.submit_batch(
            None,
            vec![add(&format!("a{big}")), add(&format!("b{big}")), add("c")],
            None,
        );
        assert_eq!(result.outcome, BatchOutcome::Applied, "{}", result.message);
        let frames = take_broadcast(&mut node);
        assert_eq!(frames.len(), 3);
        assert!(frames
            .iter()
            .all(|frame| matches!(frame, TransportMessage::Event { .. })));
    }

    fn peer_list(id: &str) -> LogReplica<ListLog> {
        LogReplica::bootstrap_with_log_id(id.to_string(), &[id], bt())
    }

    /// `ab`, written on the node and delivered to the peer.
    fn seed_ab(node: &mut ListNode, writer: &mut LogReplica<ListLog>) {
        let seeded = node.submit_batch(None, vec![insert('a', 0), insert('b', 1)], None);
        assert_eq!(seeded.outcome, BatchOutcome::Applied, "{}", seeded.message);
        carry(node, writer);
        assert_eq!(text(writer), "ab");
    }

    /// The route, through the real event loop: a batch names the `ETag` of
    /// the read it was computed from, is applied against it, and is refused
    /// whole once the model has moved past it.
    #[test]
    fn the_batch_route_applies_against_the_etag_it_was_read_at_and_refuses_it_once_moved() {
        use crate::http_api::testing::{exchange, free_port, header, request};

        let mut node = node("n", &[bt()]);
        node.query_fn = Some(members_json);
        let port = free_port();
        node.start_http(port);
        std::thread::spawn(move || node.run());
        let state = format!("GET /api/model/{}/state", bt());
        let ops = format!("POST /api/model/{}/ops", bt());
        let etag = |headers: &str| -> String {
            header(headers, "ETag")
                .expect("the state route serves its version")
                .trim_matches('"')
                .to_string()
        };
        let parse =
            |body: &str| serde_json::from_str::<serde_json::Value>(body).expect("json body");

        let (status, headers, body) = exchange(port, &state, None);
        assert_eq!((status, parse(&body)), (200, json!([])));
        let read = etag(&headers);

        let batch = |base: &str, values: &[&str]| {
            let ops: Vec<Op> = values.iter().map(|value| add(value)).collect();
            json!({ "ops": ops, "base": base }).to_string()
        };
        let (status, body) = request(port, &ops, Some(&batch(&read, &["a", "b"])));
        let applied = parse(&body);
        assert_eq!(
            (status, applied["applied"].as_u64()),
            (200, Some(2)),
            "{body}"
        );
        let after = applied["version"].as_str().expect("a version").to_string();

        let (status, body) = request(port, &ops, Some(&batch(&read, &["c"])));
        let stale = parse(&body);
        assert_eq!(
            (status, stale["outcome"].as_str(), stale["applied"].as_u64()),
            (409, Some("stale"), Some(0)),
            "{body}"
        );
        assert_eq!(stale["version"].as_str(), Some(after.as_str()));

        let (status, headers, body) = exchange(port, &state, None);
        assert_eq!(
            (status, parse(&body)),
            (200, json!(["a", "b"])),
            "the stale batch wrote"
        );
        assert_eq!(
            etag(&headers),
            after,
            "the read and the batch answer disagree"
        );

        let (status, body) = request(port, &ops, Some(&batch(&after, &["c"])));
        assert_eq!(status, 200, "{body}");

        // The single-operation route still answers as it always has.
        let (status, body) = request(
            port,
            &format!("POST /api/model/{}/op", bt()),
            Some(&serde_json::to_string(&add("d")).unwrap()),
        );
        assert_eq!(
            (status, parse(&body)["success"].as_bool()),
            (200, Some(true))
        );
        let (_, body) = request(port, &state, None);
        assert_eq!(parse(&body), json!(["a", "b", "c", "d"]));
    }
}
