//! moirai-netstack's replica port over moirai-interp's `ModelLog` (NW.31
//! design, step S9). Bodies are moirai-network's messages (payload, resolver,
//! log id), so a node on the library sends the frames model_node's node sends.

use std::collections::BTreeMap;

use moirai_interp::{ModelLog, ModelOp};
use moirai_netstack::{
    LogId, LogPayload, Opaque, Progress, ReplicaFactory, ReplicaPort, decode_json,
};
use moirai_network::query::QueryableLog;
use moirai_protocol::broadcast::{
    batch::Batch,
    internalizer::{Interner, Resolver, SharedInterner, lock_interner},
    message::{BatchMessage, EventMessage, SinceMessage},
    since::Since,
    tcsb::{StateSnapshot, Tcsb},
};
use moirai_protocol::event::Event;
use moirai_protocol::replica::{IsReplica, Replica, ReplicaId, with_network_id_validation};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;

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

/// Opens model logs: empty ones whose replicas of one id share one member
/// table, as model_node's logs share their node's, or ones starting from an
/// installed state, each with its own table.
pub struct Factory {
    state: Option<ModelLog>,
    tables: BTreeMap<String, SharedInterner>,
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
        InterpReplica {
            replica,
            log: log.to_string(),
            operations: Vec::new(),
        }
    }
}

/// Empty logs, as model_node hosts one before its `Install` arrives, with
/// one member table for every log a replica id hosts (NW.31x).
pub fn factory() -> Factory {
    Factory {
        state: None,
        tables: BTreeMap::new(),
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
    }
}

/// One model log behind the port.
pub struct InterpReplica {
    replica: Model,
    log: String,
    /// Every operation submitted here or received, as model_node lists them.
    operations: Vec<ModelOp>,
}

impl InterpReplica {
    /// The replica itself, for what the port does not read.
    pub fn model(&self) -> &Model {
        &self.replica
    }

    /// Every operation submitted here or received, in arrival order: display
    /// only, a remote one counts once per copy received.
    pub fn operations(&self) -> &[ModelOp] {
        &self.operations
    }

    fn message(&self, payload: Payload, resolver: &Resolver) -> Value {
        to_json(Message {
            payload,
            resolver: resolver.clone(),
            log_id: self.log.clone(),
        })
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
        let message = self
            .replica
            .send(op.clone())
            .map_err(|refusal| format!("Operation not enabled: {refusal}"))?;
        self.operations.push(op);
        Ok(self.message(Payload::Event(message.event().clone()), message.resolver()))
    }

    fn apply_remote(&mut self, from: &str, ops: Opaque) -> Result<(), String> {
        let Message {
            payload, resolver, ..
        } = self.read(ops).map_err(|e| format!("from {from}: {e}"))?;
        match payload {
            Payload::Event(event) => {
                self.operations.push(event.op().clone());
                self.replica.receive(EventMessage::new(event, resolver))
            }
            Payload::Batch(batch) => {
                self.operations
                    .extend(batch.events().iter().map(|event| event.op().clone()));
                self.replica
                    .receive_batch(BatchMessage::new(batch, resolver))
            }
            Payload::Since(_) => return Err(format!("a frontier from {from} is not an event")),
        }
        Ok(())
    }

    fn frontier(&self) -> Opaque {
        let message = self.replica.since();
        self.message(Payload::Since(message.since().clone()), message.resolver())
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
        let answer = self.replica.pull(SinceMessage::new(since, resolver));
        Ok(self.message(Payload::Batch(answer.batch().clone()), answer.resolver()))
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
    /// snapshot's member table and every later message name the joiner.
    fn snapshot_for(&mut self, requester: &str) -> Option<Result<Opaque, String>> {
        lock_interner(self.replica.tcsb().shared_interner()).intern(&ReplicaId::from(requester));
        Some(
            serde_json::to_value(self.replica.snapshot())
                .map_err(|e| format!("the snapshot does not serialize: {e}")),
        )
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
        for payload in payloads {
            if let Ok(Message {
                payload: Payload::Event(event),
                resolver,
                ..
            }) = serde_json::from_value(payload.clone())
            {
                last = (event.version().clone(), resolver);
                events.push(event);
            }
        }
        let (version, resolver) = last;
        self.message(Payload::Batch(Batch::new(events, version)), &resolver)
    }

    fn batch_payloads(&self, batch: Opaque) -> Vec<Opaque> {
        vec![batch]
    }

    /// The log is exported before the requester is admitted, as model_node does.
    fn state_transfer(&mut self, requester: &str) -> Option<Result<(Opaque, LogPayload), String>> {
        let exported = match serde_json::to_value(self.replica.log()) {
            Ok(exported) => exported,
            Err(e) => {
                return Some(Err(format!(
                    "this replica's log could not be serialised: {e}"
                )));
            }
        };
        let raw = serde_json::to_vec(&exported).expect("a JSON value serializes");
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
        let snapshot = self.snapshot_for(requester)?;
        Some(snapshot.map(|snapshot| (snapshot, LogPayload::encode(exported, &raw))))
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
        let snapshot: StateSnapshot<ModelOp> = decode_remote(&snapshot)
            .map_err(|e| format!("a malformed snapshot from {from}: {e}"))?;
        // Every member list must be the snapshot's, or adopting panics.
        snapshot.validate_members().map_err(|member| {
            format!("a snapshot from {from} refused: unknown snapshot member {member}")
        })?;
        let refused = |why: String| format!("a snapshot from {from} refused: its log {why}");
        let value = log
            .decode_within(MAX_STATE_TRANSFER_LOG_BYTES as u64)
            .ok_or_else(|| refused("does not decode".to_string()))?;
        // Event ids and versions in the log decode against the snapshot's members.
        let state: ModelLog = snapshot
            .resolver()
            .with_members(|| decode_remote(&value))
            .map_err(|e| refused(format!("does not decode: {e}")))?;
        self.replica.adopt(snapshot, state);
        Ok(())
    }
}
