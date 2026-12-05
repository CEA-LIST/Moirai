//! moirai-netstack's replica port over moirai-governance's plane (plan D3,
//! steps S2 and S4): the governance log G, hosted by the netstack node as one
//! more log and carried in ordinary frames under its own log id, and the hooks
//! by which every model log of the node is gated by G's fold.

use std::cell::{Cell, Ref, RefCell};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::rc::{Rc, Weak};
use std::sync::{Arc, Mutex, PoisonError};

use moirai_governance::seam::hash::Hash;
use moirai_governance::{
    GenesisCertificate, GovOp, Principal, SessionId, SharedPlane, SignedGovOp,
};
use moirai_governance::{ModelSigner, ReplicaKeypair};
use moirai_netstack::{LogId, Opaque, Progress, ReplicaFactory, ReplicaPort};
use serde::Deserialize;
use serde_json::{Value, json};

/// The log id G travels under: the session's first sixteen bytes, named.
pub fn log_id(session: &SessionId) -> LogId {
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&session.as_hash().as_bytes()[..16]);
    LogId::from_bytes_named(bytes, "governance")
}

/// One thing a node saves, in the order the node did them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Row {
    /// A model op this node delivered.
    Op(OpRow),
    /// A member of the node's member table.
    Member { id: String },
    /// A governance op G placed, as JSON.
    Gov { hash: String, op: Vec<u8> },
    /// A log's saved state.
    State { log: String, body: Vec<u8> },
}

/// A delivered model op. Governance off, `heads` is empty, `name` none, `survived` false.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpRow {
    pub log: String,
    pub author: String,
    pub seq: u64,
    /// Whether this node made it.
    pub local: bool,
    /// Whether a survivor's op lifted its fence.
    pub survived: bool,
    /// This node's governance heads when it delivered the op.
    pub heads: Vec<String>,
    /// The hash by which the predecessors of a later cut name it.
    pub name: Option<String>,
    /// The frame of this one op, as JSON.
    pub frame: Vec<u8>,
}

/// Takes the rows of a node, in order, in the call that did what they say.
pub trait Recorder {
    fn record(&self, row: Row);
    /// How far the saving is; `None` when every row is saved once it is recorded.
    fn saving(&self) -> Option<Saving> {
        None
    }
}

/// How far a recorder's saving is.
pub struct Saving {
    /// The rows recorded, and how many of them, from the first, need no more saving.
    pub recorded: u64,
    pub saved: u64,
    /// The limit that the unsaved rows have passed: ops of others are not taken meanwhile.
    pub full: Option<String>,
}

/// One recorder, shared by a node's logs.
pub type SharedRecorder = Rc<dyn Recorder>;

/// Every G body, event, batch answer or transfer: governance ops in any order,
/// each decoded (and, signed, verified) on its own.
#[derive(Deserialize)]
struct Ops {
    ops: Vec<Value>,
}

/// A frontier: the heads of the asker's G.
#[derive(Deserialize)]
struct Heads {
    heads: Vec<Hash>,
}

/// How many of the latest gate decisions G's read-out keeps.
const DECISIONS_KEPT: usize = 256;

/// What the model logs' gates decided, for G's read-out, and the peers a hold
/// wants G synced from.
#[derive(Default)]
pub struct Journal {
    admission: BTreeMap<String, Value>,
    /// Per log that holds ops, how many of each author.
    held: BTreeMap<String, Value>,
    decisions: VecDeque<Value>,
    wanted: BTreeSet<String>,
    recorder: Option<SharedRecorder>,
    /// The governance ops recorded.
    recorded: BTreeSet<Hash>,
}

/// One node's journal, shared by G and its model logs.
pub type SharedJournal = Rc<RefCell<Journal>>;

impl Journal {
    /// A decision other than admit, kept and logged with its cause.
    pub fn record(&mut self, me: &str, log: &str, origin: &str, decision: &str, cause: &str) {
        eprintln!("[{me}] log {log} {decision} an op from {origin}: {cause}");
        if self.decisions.len() == DECISIONS_KEPT {
            self.decisions.pop_front();
        }
        self.decisions.push_back(
            json!({ "log": log, "origin": origin, "decision": decision, "cause": cause }),
        );
    }

    /// `log`'s ops held now per author, of those fenced, refused since start, dropped
    /// since start past the per-origin and per-log hold caps, and the latest drop.
    pub fn count(
        &mut self,
        log: &str,
        held: &BTreeMap<&str, usize>,
        fenced: usize,
        refused: u64,
        [per_origin, per_log]: [u64; 2],
        last_drop: Option<&str>,
    ) {
        let rows: Vec<Value> = held
            .iter()
            .filter(|(_, count)| **count > 0)
            .map(|(id, count)| json!({ "id": id, "count": count }))
            .collect();
        if rows.is_empty() {
            self.held.remove(log);
        } else {
            self.held.insert(log.to_string(), json!(rows));
        }
        self.admission.insert(
            log.to_string(),
            json!({
                "held": held.values().sum::<usize>(),
                "fenced": fenced,
                "refused": refused,
                "dropped": { "per_origin": per_origin, "per_log": per_log },
                "last_drop": last_drop,
            }),
        );
    }

    /// `log`'s state transfers refused since start, and the latest refusal.
    pub fn count_transfers(&mut self, log: &str, refused: u64, last: Option<&str>) {
        if let Some(entry) = self.admission.get_mut(log) {
            entry["transfers"] = json!({ "refused": refused, "last": last });
        }
    }

    /// `log`'s lost ops, once there are any.
    pub fn count_lost(&mut self, log: &str, lost: Value) {
        if let Some(entry) = self.admission.get_mut(log)
            && lost["total"] != 0
        {
            entry["lost_ops"] = lost;
        }
    }

    /// `log`'s warning that this replica lost its data, once there is one.
    pub fn warn_data_lost(&mut self, log: &str, warning: Value) {
        if let Some(entry) = self.admission.get_mut(log)
            && !warning.is_null()
        {
            entry["data_lost"] = warning;
        }
    }

    /// Records the governance ops of `plane` that are not recorded yet.
    fn record_placed(&mut self, plane: &SharedPlane) {
        let Some(recorder) = &self.recorder else {
            return;
        };
        let plane = plane.read();
        if plane.dag().operation_count() == self.recorded.len() {
            return;
        }
        for op in plane.dag().ordered() {
            if self.recorded.insert(*op.hash()) {
                recorder.record(Row::Gov {
                    hash: op.hash().to_string(),
                    op: serde_json::to_vec(op).expect("a governance op serializes"),
                });
            }
        }
    }

    /// Ask `peer` for G: it sent an op naming governance ops this node lacks.
    pub fn want_sync(&mut self, peer: &str) {
        self.wanted.insert(peer.to_string());
    }

    /// Whether a model log holds an op that is not fenced, which G may still lift.
    fn awaiting(&self) -> bool {
        self.admission
            .values()
            .any(|log| log["held"].as_u64() > log["fenced"].as_u64())
    }
}

/// A model log the node gates by G's fold (governance on).
pub trait Gated: ReplicaPort {
    /// Puts this log under `plane`'s gate, its decisions to `journal`.
    fn govern(&mut self, plane: SharedPlane, journal: SharedJournal);
    /// Re-reads the fold after G moved: the member table (reordered only while
    /// neither this log nor, when `others_hold`, a sibling holds anything), the
    /// mask, then the held ops the fold now admits.
    fn refold(&mut self, others_hold: bool);
    /// Signs this log's writes and verifies its remote ops with `signer` (signed mode).
    /// Required, not defaulted: a model log that cannot sign must not build into a signed node.
    fn sign_as(&mut self, signer: ModelSigner);
    /// Adopts from now on only a transferred log opened with the descriptor of
    /// `digest`; under governance only.
    fn expect_rules_digest(&mut self, digest: &str);
}

/// Every model log a factory opened, for G to refold.
type Models = Rc<RefCell<Vec<(String, Weak<RefCell<dyn Gated>>)>>>;

/// One replica's G behind the port.
pub struct GovLog {
    me: String,
    log: String,
    plane: SharedPlane,
    journal: SharedJournal,
    models: Models,
    holding: Holding,
    /// Governance ops refused at receive since start.
    refused: Cell<u64>,
    /// Ops the door took, parked or placed, that are still to be broadcast.
    unsent: RefCell<BTreeSet<Hash>>,
    /// The key G's ops are signed with: the admin key when one is given, else the node's.
    /// Boxed: a signing key would make every hosted log as large as G.
    keypair: Option<Box<ReplicaKeypair>>,
}

impl GovLog {
    pub fn plane(&self) -> &SharedPlane {
        &self.plane
    }

    /// The peers holds asked G to be synced from since the last call.
    pub fn take_wanted(&self) -> Vec<String> {
        std::mem::take(&mut self.journal.borrow_mut().wanted)
            .into_iter()
            .collect()
    }

    /// The ops the door took that G has placed since the last call, for the caller
    /// to broadcast: one parked here may have been released by a peer's op, which no
    /// other node sends on.
    pub fn take_unsent(&self) -> Vec<SignedGovOp> {
        let mut unsent = self.unsent.borrow_mut();
        if unsent.is_empty() {
            return Vec::new();
        }
        let plane = self.plane.read();
        let (placed, parked): (Vec<Hash>, Vec<Hash>) = std::mem::take(&mut *unsent)
            .into_iter()
            .partition(|hash| plane.dag().contains(hash));
        unsent.extend(parked);
        drop(plane);
        self.plane.hold_of(&placed)
    }

    /// Whether a model log still holds an op that is not fenced.
    pub fn awaiting(&self) -> bool {
        self.forget_dropped();
        self.journal.borrow().awaiting()
    }

    /// Drops the logs no longer hosted and their admission and held entries, so a dropped
    /// log's hold neither stays counted nor keeps G re-asked.
    fn forget_dropped(&self) {
        let mut models = self.models.borrow_mut();
        models.retain(|(_, model)| model.strong_count() > 0);
        let hosted = |log: &String, _: &mut Value| models.iter().any(|(live, _)| live == log);
        let mut journal = self.journal.borrow_mut();
        journal.admission.retain(hosted);
        journal.held.retain(hosted);
    }

    /// After G moved: what it placed is recorded, then every model log rereads the fold and
    /// delivers what it admits.
    fn refold_models(&self) {
        self.journal.borrow_mut().record_placed(&self.plane);
        self.forget_dropped();
        let models: Vec<(String, Rc<RefCell<dyn Gated>>)> = self
            .models
            .borrow()
            .iter()
            .filter_map(|(log, model)| Some((log.clone(), model.upgrade()?)))
            .collect();
        for (log, model) in models {
            let others_hold = lock(&self.holding).iter().any(|held| *held != log);
            let mut model = model.borrow_mut();
            model.refold(others_hold);
            note(&self.holding, &log, model.progress());
        }
    }

    /// A governance op from `from` refused at receive, counted and logged with its cause.
    fn refuse(&self, from: &str, cause: &str) {
        self.refused.set(self.refused.get() + 1);
        self.journal
            .borrow_mut()
            .record(&self.me, &self.log, from, "refused", cause);
    }

    /// The author and cause of each op placed in G (by this merge or apply, or
    /// released from the parked ones) whose author held no authority for it at
    /// its own cut; it stays in the DAG, where the fold gives it no effect.
    fn unauthorized(&self, placed: &[Hash]) -> Vec<(String, String)> {
        let mut plane = self.plane.write();
        let mut found = Vec::new();
        for hash in placed {
            let author = plane
                .get(hash)
                .map_or_else(String::new, |op| op.author().display_id());
            let cause = match plane.authorized(hash) {
                Ok(true) => continue,
                Ok(false) => format!(
                    "governance op {hash} by {author} refused: its author holds no authority for it at its own cut"
                ),
                Err(e) => format!(
                    "governance op {hash} by {author} refused: its authority does not fold: {e}"
                ),
            };
            found.push((author, cause));
        }
        found
    }

    /// Merges an op signed elsewhere (the governance door) and answers its result;
    /// [`GovLog::take_unsent`] has what to broadcast. Unlike an op from a peer, one
    /// whose author could not cast it at its own predecessors is refused before G
    /// stores it.
    pub fn import(&self, op: SignedGovOp) -> Value {
        let hash = *op.hash();
        let answer = |receipt: &str| json!({ "receipt": receipt, "hash": hash.to_string() });
        let refused = |cause: String| {
            let mut result = answer("refused");
            result["step"] = json!("fold");
            result["cause"] = json!(cause);
            result
        };
        let mut plane = self.plane.write();
        if plane.dag().contains(&hash) {
            return answer("already_present");
        }
        let missing: Vec<String> = op
            .predecessors()
            .iter()
            .filter(|pred| !plane.dag().contains(pred))
            .map(ToString::to_string)
            .collect();
        if !missing.is_empty() {
            let why = if op.is_signed() != plane.dag().is_signed() {
                "it is not of the session's mode"
            } else if op.op().is_genesis() {
                "it is a second genesis"
            } else {
                "too many are held already, post it again later"
            };
            if plane.merge([op]).refused().contains(&hash) {
                return refused(format!(
                    "operation {hash} is not held for its absent predecessors: {why}"
                ));
            }
            self.unsent.borrow_mut().insert(hash);
            let mut result = answer("parked");
            result["missing"] = json!(missing);
            return result;
        }
        // An op without predecessors is the apply's to refuse, by its own cause.
        if !op.predecessors().is_empty() {
            match plane.may_cast(&op) {
                Ok(true) => {}
                Ok(false) => {
                    return refused(format!(
                        "operation {hash}: its author {} holds no authority for it at its own cut",
                        op.author().display_id()
                    ));
                }
                Err(e) => return refused(e.to_string()),
            }
        }
        let released = match plane.apply_settling(op) {
            Ok(released) => released,
            Err(e) => return refused(e.to_string()),
        };
        drop(plane);
        for (author, cause) in self.unauthorized(&released) {
            self.refuse(&author, &cause);
        }
        self.refold_models();
        let mut unsent = self.unsent.borrow_mut();
        unsent.insert(hash);
        unsent.extend(released);
        answer("inserted")
    }

    /// The session, the heads, the members and roles of the fold, its standing
    /// invitations, the ops parked for a predecessor, the governance ops refused
    /// and the fold's equivocators, and the model logs' gate counts, what they
    /// hold per author, and decisions.
    pub fn describe(&self) -> Value {
        let plane = self.plane.read();
        let heads: Vec<String> = plane
            .gref()
            .heads()
            .iter()
            .map(ToString::to_string)
            .collect();
        let members: Vec<Value> = plane
            .view()
            .members()
            .iter()
            .map(|(id, membership)| json!({ "id": id.display_id(), "role": membership.role() }))
            .collect();
        let invited: Vec<Value> = plane
            .view()
            .invitations()
            .iter()
            .map(|(id, invitation)| json!({ "id": id.display_id(), "role": invitation.role() }))
            .collect();
        let equivocators: Vec<String> = plane
            .view()
            .equivocators()
            .iter()
            .map(Principal::display_id)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let journal = self.journal.borrow();
        json!({
            "session": plane.session_id().to_string(),
            "heads": heads,
            "members": members,
            "invited": invited,
            "parked": plane.pending(),
            "gov_refused": self.refused.get(),
            "equivocators": equivocators,
            "admission": journal.admission,
            "held": journal.held,
            "decisions": journal.decisions,
        })
    }

    /// The ops of this G outside the cut of `heads`: what an asker holding
    /// `heads` lacks. Heads unknown here are skipped, so their ancestors held
    /// here are sent and the asker's merge drops what it has.
    fn beyond(&self, heads: &[Hash]) -> Vec<SignedGovOp> {
        let lacking: Vec<Hash> = {
            let plane = self.plane.read();
            let dag = plane.dag();
            let known: Vec<Hash> = heads.iter().filter(|h| dag.contains(h)).copied().collect();
            let cut = |heads: &[Hash]| dag.cut(heads).unwrap_or_default();
            let held: BTreeSet<Hash> = cut(&known);
            cut(plane.gref().heads())
                .difference(&held)
                .copied()
                .collect()
        };
        self.plane.hold_of(&lacking)
    }
}

impl ReplicaPort for GovLog {
    fn replica_id(&self) -> &str {
        &self.me
    }

    /// A `GovOp` in its serde form, on this replica's heads, signed with the admin
    /// key if it has one, else its own.
    fn submit(&mut self, op: Value) -> Result<Opaque, String> {
        let op: GovOp =
            serde_json::from_value(op).map_err(|e| format!("not a governance op: {e}"))?;
        let heads = self.plane.gref().heads().to_vec();
        // The session's mode decides: a signed G never writes an unsigned op.
        let signed = if self.plane.read().dag().is_signed() {
            match &self.keypair {
                Some(keypair) => SignedGovOp::sign(op, heads, keypair),
                None => return Err("this replica holds no signing key".to_string()),
            }
        } else {
            let author = Principal::new(self.me.clone())
                .ok_or_else(|| "an empty replica id is not a principal".to_string())?;
            SignedGovOp::from_parts_unsigned(op, heads, author)
        };
        if !signed
            .op()
            .may_be_cast_by(self.plane.read().view().role_of(signed.author()))
        {
            return Err(format!(
                "governance op refused at intake: {} holds no authority for it at its heads",
                signed.author().display_id()
            ));
        }
        let settled = self
            .plane
            .write()
            .apply_settling(signed.clone())
            .map_err(|e| format!("governance op refused: {e}"))?;
        for (author, cause) in self.unauthorized(&settled) {
            self.refuse(&author, &cause);
        }
        self.refold_models();
        Ok(json!({ "ops": [signed] }))
    }

    /// Merges the ops that decode as one batch: parked before their
    /// predecessors, refolded once. An op that does not decode (signed: whose
    /// signature does not verify), one the merge refuses and one whose author
    /// could not cast it is refused visibly; the last stays in the DAG, where
    /// the fold gives it no effect.
    fn apply_remote(&mut self, from: &str, ops: Opaque) -> Result<(), String> {
        let Ops { ops } = serde_json::from_value(ops)
            .map_err(|e| format!("a malformed governance payload from {from}: {e}"))?;
        let mut causes = Vec::new();
        let mut decoded = Vec::with_capacity(ops.len());
        for op in ops {
            match serde_json::from_value::<SignedGovOp>(op) {
                Ok(op) => decoded.push(op),
                Err(e) => causes.push(format!(
                    "a governance op that does not decode or verify: {e}"
                )),
            }
        }
        let merged = self.plane.merge(decoded);
        causes.extend(
            merged
                .refused()
                .iter()
                .map(|hash| format!("governance op {hash} refused by the merge")),
        );
        // Merged, an unauthorized op is refused under its author and the frame goes on.
        for (author, cause) in self.unauthorized(merged.applied()) {
            self.refuse(&author, &cause);
        }
        for cause in &causes {
            self.refuse(from, cause);
        }
        self.refold_models();
        match causes.as_slice() {
            [] => Ok(()),
            causes => Err(format!(
                "governance ops from {from} refused: {}",
                causes.join("; ")
            )),
        }
    }

    fn frontier(&self) -> Opaque {
        json!({ "heads": self.plane.gref().heads() })
    }

    fn ops_since(&mut self, frontier: Opaque) -> Result<Opaque, String> {
        let Heads { heads } = serde_json::from_value(frontier)
            .map_err(|e| format!("a malformed governance frontier: {e}"))?;
        Ok(json!({ "ops": self.beyond(&heads) }))
    }

    /// Each of the asker's heads this G has not placed, as a lead of its own, so the
    /// node asks the asker back once per head it lacks.
    fn undelivered(&self, frontier: &Opaque) -> Result<Vec<(String, u64)>, String> {
        let Heads { heads } = serde_json::from_value(frontier.clone())
            .map_err(|e| format!("a malformed governance frontier: {e}"))?;
        let plane = self.plane.read();
        Ok(heads
            .iter()
            .filter(|hash| !plane.dag().contains(hash))
            .map(|hash| (hash.to_string(), 1))
            .collect())
    }

    /// Delivered counts the genesis, so G always holds something; the model
    /// logs' [`Governed::reorders_members`] leaves G out, as it shares no
    /// member table with them.
    fn progress(&self) -> Progress {
        let plane = self.plane.read();
        Progress {
            delivered: plane.dag().operation_count() as u64,
            pending: plane.pending() as u64,
            retained: 0,
        }
    }

    fn members(&self) -> Vec<String> {
        let plane = self.plane.read();
        plane
            .view()
            .members()
            .keys()
            .map(Principal::display_id)
            .collect()
    }

    /// Merging a DAG discards nothing, so no peer is ever a returning one.
    fn has_history_from(&self, _peer: &str) -> bool {
        false
    }

    fn read_state(&self) -> Value {
        self.describe()
    }

    /// An asker with no history lacks every op.
    fn snapshot_for(&mut self, _requester: &str) -> Option<Result<Opaque, String>> {
        Some(Ok(json!({ "ops": self.beyond(&[]) })))
    }
}

/// The node's model logs that hold anything: they share one member table.
type Holding = Arc<Mutex<BTreeSet<String>>>;

fn lock(holding: &Holding) -> std::sync::MutexGuard<'_, BTreeSet<String>> {
    holding.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Records whether model log `log` holds anything.
fn note(holding: &Holding, log: &str, progress: Progress) {
    let mut holding = lock(holding);
    if progress == Progress::default() {
        holding.remove(log);
    } else {
        holding.insert(log.to_string());
    }
}

/// A hosted log: a model log of the inner factory, or G. A model log is shared
/// with G, which delivers its held ops when the fold moves.
pub enum Governed<R> {
    Model {
        replica: Rc<RefCell<R>>,
        id: String,
        log: String,
        holding: Holding,
    },
    Gov(GovLog),
}

impl<R> Governed<R> {
    pub fn model(&self) -> Option<Ref<'_, R>> {
        match self {
            Self::Model { replica, .. } => Some(replica.borrow()),
            Self::Gov(_) => None,
        }
    }

    pub fn gov(&self) -> Option<&GovLog> {
        match self {
            Self::Model { .. } => None,
            Self::Gov(gov) => Some(gov),
        }
    }
}

impl<R: Gated> Governed<R> {
    /// [`Gated::expect_rules_digest`] on a model log; nothing on G.
    pub fn expect_rules_digest(&self, digest: &str) {
        if let Self::Model { replica, .. } = self {
            replica.borrow_mut().expect_rules_digest(digest);
        }
    }
}

/// Every call goes to the hosted replica, its own defaults included.
macro_rules! either {
    ($self:ident, $r:ident => $call:expr) => {
        match $self {
            Governed::Model { replica, .. } => {
                let $r = &*replica.borrow();
                $call
            }
            Governed::Gov($r) => $call,
        }
    };
}

/// [`either!`] for the calls that change the replica.
macro_rules! either_mut {
    ($self:ident, $r:ident => $call:expr) => {
        match $self {
            Governed::Model { replica, .. } => {
                let $r = &mut *replica.borrow_mut();
                $call
            }
            Governed::Gov($r) => $call,
        }
    };
}

impl<R: ReplicaPort> Governed<R> {
    /// Records whether this model log holds anything, after a call that may
    /// have changed it.
    fn noted<T>(&self, result: T) -> T {
        if let Self::Model {
            replica,
            log,
            holding,
            ..
        } = self
        {
            note(holding, log, replica.borrow().progress());
        }
        result
    }
}

impl<R: ReplicaPort> ReplicaPort for Governed<R> {
    fn replica_id(&self) -> &str {
        match self {
            Self::Model { id, .. } => id,
            Self::Gov(gov) => gov.replica_id(),
        }
    }
    fn submit(&mut self, op: Value) -> Result<Opaque, String> {
        let result = either_mut!(self, r => r.submit(op));
        self.noted(result)
    }
    fn apply_remote(&mut self, from: &str, ops: Opaque) -> Result<(), String> {
        let result = either_mut!(self, r => r.apply_remote(from, ops));
        self.noted(result)
    }
    fn frontier(&self) -> Opaque {
        either!(self, r => r.frontier())
    }
    fn ops_since(&mut self, frontier: Opaque) -> Result<Opaque, String> {
        either_mut!(self, r => r.ops_since(frontier))
    }
    fn undelivered(&self, frontier: &Opaque) -> Result<Vec<(String, u64)>, String> {
        either!(self, r => r.undelivered(frontier))
    }
    fn progress(&self) -> Progress {
        either!(self, r => r.progress())
    }
    fn members(&self) -> Vec<String> {
        either!(self, r => r.members())
    }
    fn has_history_from(&self, peer: &str) -> bool {
        either!(self, r => r.has_history_from(peer))
    }
    fn read_state(&self) -> Value {
        either!(self, r => r.read_state())
    }
    fn read_identified(&self) -> Value {
        either!(self, r => r.read_identified())
    }
    fn snapshot_for(&mut self, requester: &str) -> Option<Result<Opaque, String>> {
        either_mut!(self, r => r.snapshot_for(requester))
    }
    fn sync_body(&self, log_id: &LogId) -> Opaque {
        either!(self, r => r.sync_body(log_id))
    }
    fn frontier_in(&self, since: &Opaque) -> Opaque {
        either!(self, r => r.frontier_in(since))
    }
    fn batch_body(&self, log_id: &LogId, payloads: &[Opaque]) -> Opaque {
        either!(self, r => r.batch_body(log_id, payloads))
    }
    fn batch_payloads(&self, batch: Opaque) -> Vec<Opaque> {
        either!(self, r => r.batch_payloads(batch))
    }
    fn state_transfer(
        &mut self,
        requester: &str,
    ) -> Option<Result<(Opaque, moirai_netstack::LogPayload), String>> {
        either_mut!(self, r => r.state_transfer(requester))
    }
    /// For a model log, only while another model log holds anything: the node
    /// counts G among the siblings, but adopting reorders no table of G's.
    fn reorders_members(&self, snapshot: &Opaque) -> bool {
        match self {
            Self::Model {
                replica,
                log,
                holding,
                ..
            } => {
                let others_hold = lock(holding).iter().any(|held| held != log);
                others_hold && replica.borrow().reorders_members(snapshot)
            }
            Self::Gov(gov) => gov.reorders_members(snapshot),
        }
    }
    fn adopt_transfer(
        &mut self,
        from: &str,
        snapshot: Opaque,
        log: moirai_netstack::LogPayload,
    ) -> Result<(), String> {
        let result = either_mut!(self, r => r.adopt_transfer(from, snapshot, log));
        self.noted(result)
    }
    fn submit_batch(&mut self, ops: Vec<Value>) -> (usize, Option<String>, Vec<Opaque>) {
        let result = either_mut!(self, r => r.submit_batch(ops));
        self.noted(result)
    }
}

/// G's log id, its plane, and what G shares with the model logs it gates.
struct Governance {
    id: LogId,
    plane: SharedPlane,
    journal: SharedJournal,
    models: Models,
    keypair: Option<ReplicaKeypair>,
}

/// Opens G for its log id when a genesis is given, and every other log from
/// `inner`, gated by G's fold when G is.
pub struct GovernedFactory<F> {
    inner: F,
    governance: Option<Governance>,
    holding: Holding,
    /// The model logs' signer, in a signed session only: the node's key, or none
    /// to verify only. `None` under lite and off.
    signer: Option<ModelSigner>,
}

impl<F> GovernedFactory<F> {
    /// G's plane when governance is on: ops merged here before a log opens are in its fold.
    pub fn plane(&self) -> Option<&SharedPlane> {
        self.governance.as_ref().map(|governance| &governance.plane)
    }

    /// Hands every op G places to `recorder`, the genesis included; before any log is opened.
    pub fn record_to(&mut self, recorder: SharedRecorder) {
        if let Some(governance) = &self.governance {
            governance.journal.borrow_mut().recorder = Some(recorder);
        }
    }

    /// Signs the G ops written here with `admin` and no longer with the node's key,
    /// which still signs the model ops.
    pub fn decide_as(&mut self, admin: ReplicaKeypair) {
        if let Some(governance) = &mut self.governance {
            governance.keypair = Some(admin);
        }
    }
}

/// `inner`'s logs, and G when `genesis` is given (governance on; for a signed
/// genesis, with no key: G ops are not written, model ops verified only).
pub fn governed<F>(inner: F, genesis: Option<GenesisCertificate>) -> GovernedFactory<F> {
    let signed = genesis
        .as_ref()
        .is_some_and(|genesis| genesis.signed().is_signed());
    GovernedFactory {
        inner,
        governance: genesis.map(|genesis| Governance {
            id: log_id(&genesis.session_id()),
            plane: SharedPlane::from_genesis(genesis),
            journal: SharedJournal::default(),
            models: Models::default(),
            keypair: None,
        }),
        holding: Holding::default(),
        signer: signed.then(ModelSigner::verifier),
    }
}

/// `inner`'s logs and G under signed mode: G ops and model ops signed with
/// `keypair`, whose display id is the replica id, and every remote one verified.
/// `genesis` must be signed (model_node refuses any other).
pub fn signed<F>(
    inner: F,
    genesis: GenesisCertificate,
    keypair: ReplicaKeypair,
) -> GovernedFactory<F> {
    let mut factory = governed(inner, Some(genesis));
    factory.signer = Some(ModelSigner::new(keypair.clone()));
    if let Some(governance) = &mut factory.governance {
        governance.keypair = Some(keypair);
    }
    factory
}

impl<F: ReplicaFactory> ReplicaFactory for GovernedFactory<F>
where
    F::Replica: Gated + 'static,
{
    type Replica = Governed<F::Replica>;

    fn open(&mut self, log: &str, self_id: &str, members: &[String]) -> Self::Replica {
        if let Some(governance) = &self.governance {
            let mut journal = governance.journal.borrow_mut();
            journal.record_placed(&governance.plane);
        }
        match &self.governance {
            Some(governance) if governance.id.as_str() == log => Governed::Gov(GovLog {
                me: self_id.to_string(),
                log: log.to_string(),
                plane: governance.plane.clone(),
                journal: governance.journal.clone(),
                models: governance.models.clone(),
                holding: self.holding.clone(),
                refused: Cell::new(0),
                unsent: RefCell::default(),
                keypair: governance.keypair.clone().map(Box::new),
            }),
            _ => {
                let replica = Rc::new(RefCell::new(self.inner.open(log, self_id, members)));
                if let Some(governance) = &self.governance {
                    let mut gated = replica.borrow_mut();
                    gated.govern(governance.plane.clone(), governance.journal.clone());
                    if let Some(signer) = &self.signer {
                        gated.sign_as(signer.clone());
                    }
                    gated.refold(lock(&self.holding).iter().any(|held| held != log));
                    let model: Weak<RefCell<dyn Gated>> = Rc::downgrade(&replica) as _;
                    governance
                        .models
                        .borrow_mut()
                        .push((log.to_string(), model));
                }
                let model = Governed::Model {
                    replica,
                    id: self_id.to_string(),
                    log: log.to_string(),
                    holding: self.holding.clone(),
                };
                model.noted(());
                model
            }
        }
    }
}
