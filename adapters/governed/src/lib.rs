//! moirai-netstack's replica port over moirai-governance's plane (plan D3,
//! step S2): the governance log G, hosted by the netstack node as one more log
//! and carried in ordinary frames under its own log id. No admission yet: model
//! logs do not read the fold (S4).

use std::collections::BTreeSet;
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

/// One replica's G behind the port.
pub struct GovLog {
    me: String,
    plane: SharedPlane,
}

impl GovLog {
    /// G holding only `genesis`, for the replica `me`.
    pub fn new(genesis: GenesisCertificate, me: &str) -> Self {
        Self {
            me: me.to_string(),
            plane: SharedPlane::from_genesis(genesis),
        }
    }

    pub fn plane(&self) -> &SharedPlane {
        &self.plane
    }

    /// The session, the heads, the members and roles of the fold, and the ops
    /// parked for a predecessor.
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
        json!({
            "session": plane.session_id().to_string(),
            "heads": heads,
            "members": members,
            "parked": plane.pending(),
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
        Ok(json!({ "ops": [signed] }))
    }

    /// Merges the ops as one batch: parked before their predecessors, refolded once.
    fn apply_remote(&mut self, from: &str, ops: Opaque) -> Result<(), String> {
        let Ops { ops } = serde_json::from_value(ops)
            .map_err(|e| format!("a malformed governance payload from {from}: {e}"))?;
        let merged = self.plane.merge(ops);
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

/// A hosted log: a model log of the inner factory, or G.
pub enum Governed<R> {
    Model {
        replica: R,
        log: String,
        holding: Holding,
    },
    Gov(GovLog),
}

impl<R> Governed<R> {
    pub fn model(&self) -> Option<&R> {
        match self {
            Self::Model { replica, .. } => Some(replica),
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
            Governed::Model { replica: $r, .. } => $call,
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
        } = self
        {
            let mut holding = holding.lock().unwrap_or_else(PoisonError::into_inner);
            if replica.progress() == Progress::default() {
                holding.remove(log);
            } else {
                holding.insert(log.clone());
            }
        }
        result
    }
}

impl<R: ReplicaPort> ReplicaPort for Governed<R> {
    fn replica_id(&self) -> &str {
        either!(self, r => r.replica_id())
    }
    fn submit(&mut self, op: Value) -> Result<Opaque, String> {
        let result = either!(self, r => r.submit(op));
        self.noted(result)
    }
    fn apply_remote(&mut self, from: &str, ops: Opaque) -> Result<(), String> {
        let result = either!(self, r => r.apply_remote(from, ops));
        self.noted(result)
    }
    fn frontier(&self) -> Opaque {
        either!(self, r => r.frontier())
    }
    fn ops_since(&mut self, frontier: Opaque) -> Result<Opaque, String> {
        either!(self, r => r.ops_since(frontier))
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
        either!(self, r => r.snapshot_for(requester))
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
        either!(self, r => r.state_transfer(requester))
    }
    /// For a model log, only while another model log holds anything: the node
    /// counts G among the siblings, but adopting reorders no table of G's.
    fn reorders_members(&self, snapshot: &Opaque) -> bool {
        match self {
            Self::Model {
                replica,
                log,
                holding,
            } => {
                let others_hold = holding
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .iter()
                    .any(|held| held != log);
                others_hold && replica.reorders_members(snapshot)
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
        let result = either!(self, r => r.adopt_transfer(from, snapshot, log));
        self.noted(result)
    }
    fn submit_batch(&mut self, ops: Vec<Value>) -> (usize, Option<String>, Vec<Opaque>) {
        let result = either!(self, r => r.submit_batch(ops));
        self.noted(result)
    }
}

/// Opens G for its log id when a genesis is given, and every other log from
/// `inner`.
pub struct GovernedFactory<F> {
    inner: F,
    governance: Option<(LogId, GenesisCertificate)>,
    holding: Holding,
}

/// `inner`'s logs, and G when `genesis` is given (governance on).
pub fn governed<F>(inner: F, genesis: Option<GenesisCertificate>) -> GovernedFactory<F> {
    GovernedFactory {
        inner,
        governance: genesis.map(|genesis| (log_id(&genesis.session_id()), genesis)),
        holding: Holding::default(),
    }
}

impl<F: ReplicaFactory> ReplicaFactory for GovernedFactory<F> {
    type Replica = Governed<F::Replica>;

    fn open(&mut self, log: &str, self_id: &str, members: &[String]) -> Self::Replica {
        match &self.governance {
            Some((id, genesis)) if id.as_str() == log => {
                Governed::Gov(GovLog::new(genesis.clone(), self_id))
            }
            _ => {
                let model = Governed::Model {
                    replica: self.inner.open(log, self_id, members),
                    log: log.to_string(),
                    holding: self.holding.clone(),
                };
                model.noted(());
                model
            }
        }
    }
}
