//! moirai-netstack's replica port over moirai-governance's plane (plan D3,
//! steps S2 and S4): the governance log G, hosted by the netstack node as one
//! more log and carried in ordinary frames under its own log id, and the hooks
//! by which every model log of the node is gated by G's fold.

use std::cell::{Ref, RefCell};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::rc::{Rc, Weak};
use std::sync::{Arc, Mutex, PoisonError};

use moirai_governance::seam::hash::Hash;
use moirai_governance::{
    GenesisCertificate, GovOp, Principal, SessionId, SharedPlane, SignedGovOp,
};
use moirai_netstack::{LogId, Opaque, Progress, ReplicaFactory, ReplicaPort};
use serde::Deserialize;
use serde_json::{Value, json};

/// The log id G travels under: the session's first sixteen bytes, named.
pub fn log_id(session: &SessionId) -> LogId {
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&session.as_hash().as_bytes()[..16]);
    LogId::from_bytes_named(bytes, "governance")
}

/// Every G body, event, batch answer or transfer: governance ops in any order.
#[derive(Deserialize)]
struct Ops {
    ops: Vec<SignedGovOp>,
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
    decisions: VecDeque<Value>,
    wanted: BTreeSet<String>,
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

    /// `log`'s ops held now, of those fenced, and refused since start.
    pub fn count(&mut self, log: &str, held: usize, fenced: usize, refused: u64) {
        self.admission.insert(
            log.to_string(),
            json!({ "held": held, "fenced": fenced, "refused": refused }),
        );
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
}

/// Every model log a factory opened, for G to refold.
type Models = Rc<RefCell<Vec<(String, Weak<RefCell<dyn Gated>>)>>>;

/// One replica's G behind the port.
pub struct GovLog {
    me: String,
    plane: SharedPlane,
    journal: SharedJournal,
    models: Models,
    holding: Holding,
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

    /// Whether a model log still holds an op that is not fenced.
    pub fn awaiting(&self) -> bool {
        self.forget_dropped();
        self.journal.borrow().awaiting()
    }

    /// Drops the logs no longer hosted and their admission entries, so a dropped
    /// log's hold neither stays counted nor keeps G re-asked.
    fn forget_dropped(&self) {
        let mut models = self.models.borrow_mut();
        models.retain(|(_, model)| model.strong_count() > 0);
        self.journal
            .borrow_mut()
            .admission
            .retain(|log, _| models.iter().any(|(live, _)| live == log));
    }

    /// After G moved: every model log rereads the fold and delivers what it admits.
    fn refold_models(&self) {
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

    /// The session, the heads, the members and roles of the fold, the ops
    /// parked for a predecessor, and the model logs' gate counts and decisions.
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
        let journal = self.journal.borrow();
        json!({
            "session": plane.session_id().to_string(),
            "heads": heads,
            "members": members,
            "parked": plane.pending(),
            "admission": journal.admission,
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

    /// A `GovOp` in its serde form, written by this replica on its heads.
    fn submit(&mut self, op: Value) -> Result<Opaque, String> {
        let op: GovOp =
            serde_json::from_value(op).map_err(|e| format!("not a governance op: {e}"))?;
        let author = Principal::new(self.me.clone())
            .ok_or_else(|| "an empty replica id is not a principal".to_string())?;
        // shortcut: lite only (an unsigned op), S6 signs under gov-crypto.
        let signed =
            SignedGovOp::from_parts_unsigned(op, self.plane.gref().heads().to_vec(), author);
        self.plane
            .apply(signed.clone())
            .map_err(|e| format!("governance op refused: {e}"))?;
        self.refold_models();
        Ok(json!({ "ops": [signed] }))
    }

    /// Merges the ops as one batch: parked before their predecessors, refolded once.
    fn apply_remote(&mut self, from: &str, ops: Opaque) -> Result<(), String> {
        let Ops { ops } = serde_json::from_value(ops)
            .map_err(|e| format!("a malformed governance payload from {from}: {e}"))?;
        let merged = self.plane.merge(ops);
        self.refold_models();
        match merged.refused() {
            [] => Ok(()),
            refused => Err(format!(
                "governance ops from {from} refused: {}",
                refused
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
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
}

/// Opens G for its log id when a genesis is given, and every other log from
/// `inner`, gated by G's fold when G is.
pub struct GovernedFactory<F> {
    inner: F,
    governance: Option<Governance>,
    holding: Holding,
}

impl<F> GovernedFactory<F> {
    /// G's plane when governance is on: ops merged here before a log opens are in its fold.
    pub fn plane(&self) -> Option<&SharedPlane> {
        self.governance.as_ref().map(|governance| &governance.plane)
    }
}

/// `inner`'s logs, and G when `genesis` is given (governance on).
pub fn governed<F>(inner: F, genesis: Option<GenesisCertificate>) -> GovernedFactory<F> {
    GovernedFactory {
        inner,
        governance: genesis.map(|genesis| Governance {
            id: log_id(&genesis.session_id()),
            plane: SharedPlane::from_genesis(genesis),
            journal: SharedJournal::default(),
            models: Models::default(),
        }),
        holding: Holding::default(),
    }
}

impl<F: ReplicaFactory> ReplicaFactory for GovernedFactory<F>
where
    F::Replica: Gated + 'static,
{
    type Replica = Governed<F::Replica>;

    fn open(&mut self, log: &str, self_id: &str, members: &[String]) -> Self::Replica {
        match &self.governance {
            Some(governance) if governance.id.as_str() == log => Governed::Gov(GovLog {
                me: self_id.to_string(),
                plane: governance.plane.clone(),
                journal: governance.journal.clone(),
                models: governance.models.clone(),
                holding: self.holding.clone(),
            }),
            _ => {
                let replica = Rc::new(RefCell::new(self.inner.open(log, self_id, members)));
                if let Some(governance) = &self.governance {
                    let mut gated = replica.borrow_mut();
                    gated.govern(governance.plane.clone(), governance.journal.clone());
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
