//! DT.13 oracle harness: the governed multi-log node (vault
//! `spec/items/DT.13.md`; note 25 row DT.13, note 28 section 4.1, note 33).
//!
//! Oracle code, written by the validator before any implementation. Unlike
//! DT.12a, DT.12b and DT.18, whose nodes were a `PlaneHost` and a member table
//! assembled by the harness, the node under test here is `GenericNode` itself:
//! every node of a scenario is a `GenericNode<NRec, LineTransport>`, governed
//! through the registered seam `subscribe_to_plane(plane, identity)`, and every
//! frame between two nodes is the line its transport wrote, decoded the way a
//! transport decodes it and handed to `GenericNode::handle_transport_message`
//! with the sender's peer id. Nothing is handed to a hosted log directly.
//!
//! What the harness adds to DT.18's (`dt18_lines`, included unchanged, which
//! includes DT.18's and DT.12a's harnesses):
//!
//! - `NRec`, DT.12a's recording log made transferable: it serializes the
//!   register log alone, as a donor exports it, and records every delivery at
//!   `IsLog::effect` exactly as `Rec` does.
//! - `LineTransport`, a transport that writes every frame a node sends or
//!   broadcasts as the line the real transports write (`serde_json::to_string`
//!   and a newline) into a shared wire the test reads, and receives nothing by
//!   itself: the test hands lines over.
//! - `Peer`, one node with its wire, its plane and its principal.
//! - Governance frames written as text in `eab1c73`'s wire form
//!   (`{"type":"Governance","op":…}`, `GovernanceRequest`, `GovernanceResponse`),
//!   so that the oracle names the wire, not a Rust type.
//!
//! Adversaries (dt-xavier's signed write, an unsigned impostor) are DT.12a's
//! `Node`s, which are not under test: their frames cross as lines.
//!
//! A setup step that fails is a harness error (`DT.13 HARNESS ERROR`, or the
//! included harnesses' `DT.18`/`DT.12a HARNESS ERROR`), never a counted check.

#![allow(dead_code)]

#[path = "../dt18_lines/mod.rs"]
mod dt18_lines;
pub use dt18_lines::*;

use std::{
    convert::Infallible,
    fmt::Display,
    io::{BufRead, BufReader, Read as _, Write as _},
    net::TcpListener,
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

use moirai_governance::{GovOp, SharedPlane, SignedGovOp};
use moirai_network::{
    generic::{BatchOutcome, BatchResult, GenericNode, LogReplica, ServedDescriptor},
    transport::{CrdtTransport, PeerId, PeerInfo, TransportMessage, TransportResult},
};
use moirai_protocol::{
    broadcast::{internalizer::lock_interner, message::EventMessage, tcsb::IsTcsbTest},
    clock::version_vector::Version,
    crdt::query::Read,
    event::Event,
    governance::{hash::Hash, signature::Authorship},
    log_id::LogId,
    state::{effect_context::EffectContext, log::IsLog, po_log::VecLog},
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{json, Value};

// -----------------------------------------------------------------------------
// Harness errors and checks, with DT.13's prefix
// -----------------------------------------------------------------------------

/// Stop the test: the scenario did not set up what it says it sets up. Never a
/// counted check.
pub fn harness_error(context: &str, detail: impl Display) -> ! {
    panic!("DT.13 HARNESS ERROR {context}: {detail}")
}

/// The checks of one case. Every check prints one line
/// `DT.13 CHECK <case> <id> PASS|FAIL <detail>`; `finish` prints the case
/// verdict and fails the test if any check failed.
pub struct Checks {
    case: String,
    failed: Vec<String>,
    passed: usize,
}

impl Checks {
    pub fn new(case: &str) -> Self {
        println!("DT.13 CASE {case}: begin");
        Self {
            case: case.to_owned(),
            failed: Vec::new(),
            passed: 0,
        }
    }

    pub fn check(&mut self, id: &str, ok: bool, detail: impl Display) -> bool {
        if ok {
            self.passed += 1;
            println!("DT.13 CHECK {} {id} PASS {detail}", self.case);
        } else {
            self.failed.push(id.to_owned());
            println!("DT.13 CHECK {} {id} FAIL {detail}", self.case);
        }
        ok
    }

    /// A line for the record that is not a pass or fail criterion.
    pub fn report(&self, id: &str, detail: impl Display) {
        println!("DT.13 REPORT {} {id} {detail}", self.case);
    }

    pub fn finish(self) {
        if self.failed.is_empty() {
            println!("DT.13 CASE {}: PASS ({} checks)", self.case, self.passed);
        } else {
            println!(
                "DT.13 CASE {}: FAIL ({} of {} checks failed: {})",
                self.case,
                self.failed.len(),
                self.failed.len() + self.passed,
                self.failed.join(" ")
            );
            panic!("DT.13 case {} failed: {}", self.case, self.failed.join(" "));
        }
    }
}

// -----------------------------------------------------------------------------
// The log: DT.12a's recording log, transferable
// -----------------------------------------------------------------------------

/// DT.12a's `Rec` behind a node: every delivery recorded at `IsLog::effect`.
/// It travels as the register log alone (`VecLog<Reg>`), which is what a donor
/// exports; a joiner's copy starts with an empty recording.
#[derive(Clone, Debug, Default)]
pub struct NRec(pub Rec);

impl IsLog for NRec {
    type Command = Reg;
    type Op = Reg;
    type Rejection = Infallible;

    fn prepare(&self, command: Reg) -> Reg {
        self.0.prepare(command)
    }

    fn effect(&mut self, event: Event<Reg>, ctx: &mut EffectContext<'_>) {
        self.0.effect(event, ctx);
    }

    fn stabilize(&mut self, version: &Version) {
        self.0.stabilize(version);
    }

    fn redundant_by_parent(&mut self, version: &Version, conservative: bool) {
        self.0.redundant_by_parent(version, conservative);
    }

    fn is_default(&self) -> bool {
        self.0.is_default()
    }
}

impl Serialize for NRec {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.inner.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for NRec {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(NRec(Rec::from_state(VecLog::<Reg>::deserialize(
            deserializer,
        )?)))
    }
}

// -----------------------------------------------------------------------------
// The transport: lines on a shared wire
// -----------------------------------------------------------------------------

/// One frame a node wrote: to one peer (`send`), or to every peer
/// (`broadcast`, `to: None`).
#[derive(Clone, Debug)]
pub struct Sent {
    pub to: Option<PeerId>,
    pub line: String,
}

impl Sent {
    pub fn json(&self) -> Value {
        json_of(&self.line)
    }

    /// The frame's `type` tag, as the wire spells it.
    pub fn kind(&self) -> String {
        self.json()
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned()
    }
}

pub type Wire = Arc<Mutex<Vec<Sent>>>;

/// A transport that writes lines and reads none: the test moves them.
pub struct LineTransport {
    id: PeerId,
    wire: Wire,
}

impl LineTransport {
    pub fn new(id: &str) -> (Self, Wire) {
        let wire: Wire = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                id: id.to_owned(),
                wire: Arc::clone(&wire),
            },
            wire,
        )
    }

    fn push(&self, to: Option<PeerId>, message: &TransportMessage<Reg>) {
        let line = line_of(message);
        self.wire
            .lock()
            .unwrap_or_else(|e| harness_error("wire", format!("poisoned: {e}")))
            .push(Sent { to, line });
    }
}

impl CrdtTransport for LineTransport {
    type Op = Reg;

    fn local_id(&self) -> &PeerId {
        &self.id
    }

    fn send(&mut self, peer: &PeerId, msg: TransportMessage<Reg>) -> TransportResult<()> {
        self.push(Some(peer.clone()), &msg);
        Ok(())
    }

    fn broadcast(&mut self, msg: TransportMessage<Reg>) -> TransportResult<()> {
        self.push(None, &msg);
        Ok(())
    }

    fn try_recv(&mut self) -> TransportResult<Option<(PeerId, TransportMessage<Reg>)>> {
        Ok(None)
    }

    fn peers(&self) -> Vec<PeerInfo> {
        Vec::new()
    }

    fn is_connected(&self, _peer: &PeerId) -> bool {
        true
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

pub type GNode = GenericNode<NRec, LineTransport>;

// -----------------------------------------------------------------------------
// Logs and governance fixtures
// -----------------------------------------------------------------------------

pub fn f3() -> LogId {
    LogId::from_bytes_named([0xF3; 16], "f3")
}

pub fn f4() -> LogId {
    LogId::from_bytes_named([0xF4; 16], "f4")
}

/// The short name of a log, for printing.
pub fn lname(log: &LogId) -> &'static str {
    if *log == f1() {
        "F1"
    } else if *log == f2() {
        "F2"
    } else if *log == f3() {
        "F3"
    } else if *log == f4() {
        "F4"
    } else {
        "F?"
    }
}

/// A governance operation signed by the operator key `dt-admin` on top of
/// `after`.
pub fn admin_op(op: GovOp, after: &[Hash]) -> SignedGovOp {
    SignedGovOp::sign(op, after.to_vec(), &key(ADMIN))
}

pub fn revoke_op(phrase: &str, after: &[Hash]) -> SignedGovOp {
    admin_op(
        GovOp::Revoke {
            principal: principal(phrase),
        },
        after,
    )
}

/// The governance frame carrying one operation, as `eab1c73`'s transport
/// writes it (`transport.rs:188-214@eab1c73`).
pub fn gov_line(op: &SignedGovOp) -> String {
    line_from(&json!({ "type": "Governance", "op": op }))
}

pub fn gov_response_line(ops: &[SignedGovOp]) -> String {
    line_from(&json!({ "type": "GovernanceResponse", "ops": ops }))
}

pub fn gov_request_line(missing: &[Hash]) -> String {
    line_from(&json!({ "type": "GovernanceRequest", "missing": missing }))
}

pub fn hashes_json(hashes: &[Hash]) -> Value {
    serde_json::to_value(hashes).unwrap_or_else(|e| harness_error("wire", e))
}

pub fn ops_json(ops: &[SignedGovOp]) -> Value {
    serde_json::to_value(ops).unwrap_or_else(|e| harness_error("wire", e))
}

/// A state request from `requester` for `log`, as a joiner's node writes it.
pub fn state_request_line(requester: &str, log: &LogId) -> String {
    line_of(&TransportMessage::StateRequest {
        id: requester.to_owned(),
        log_id: log.clone(),
    })
}

/// Sorted heads, for comparing a declared cut with a plane's.
pub fn sorted_heads(heads: &[Hash]) -> Vec<Hash> {
    let mut heads = heads.to_vec();
    heads.sort_unstable();
    heads.dedup();
    heads
}

pub fn short_heads(heads: &[Hash]) -> String {
    let parts: Vec<String> = heads.iter().map(short_hash).collect();
    format!("[{}]", parts.join(" "))
}

// -----------------------------------------------------------------------------
// Peers: a GenericNode, its wire, its plane
// -----------------------------------------------------------------------------

pub struct Peer {
    pub phrase: &'static str,
    pub id: String,
    pub node: GNode,
    pub wire: Wire,
    /// The plane handed to the node, when it is governed. The test keeps a
    /// clone: cloning a `SharedPlane` shares it.
    pub plane: Option<SharedPlane>,
}

impl Peer {
    /// An ungoverned node: no plane, no key, its default log `default_log`,
    /// with `members` beside its own id in its startup member list (as
    /// `model_node` passes `PEERS`).
    pub fn ungoverned(phrase: &'static str, default_log: &LogId, members: &[&str]) -> Self {
        let id = pid(phrase);
        let (transport, wire) = LineTransport::new(&id);
        let mut list: Vec<String> = vec![id.clone()];
        list.extend(members.iter().map(|p| pid(p)));
        let refs: Vec<&str> = list.iter().map(String::as_str).collect();
        let mut node =
            GNode::with_transport_and_log_id(id.clone(), &refs, transport, default_log.clone());
        node.enable_state_transfer();
        Self {
            phrase,
            id,
            node,
            wire,
            plane: None,
        }
    }

    /// A governed member node: the genesis, the roster applied and pinned
    /// (note 30 C3: a node loads and pins its roster before it hosts traffic),
    /// then the plane and the node's key handed to the node through the
    /// registered seam, before any frame.
    pub fn governed(
        phrase: &'static str,
        gov: &Gov,
        default_log: &LogId,
        members: &[&str],
    ) -> Self {
        let mut peer = Self::ungoverned(phrase, default_log, members);
        let plane = SharedPlane::from_genesis(gov.cert.clone());
        for op in &gov.roster {
            plane
                .apply(op.clone())
                .unwrap_or_else(|e| harness_error("setup", format!("a roster approval: {e:?}")));
        }
        plane
            .write()
            .pin_roster(&gov.roster_heads)
            .unwrap_or_else(|e| harness_error("setup", format!("the roster pins: {e:?}")));
        peer.node
            .subscribe_to_plane(plane.clone(), Some(key(phrase)));
        peer.plane = Some(plane);
        peer
    }

    pub fn plane(&self) -> &SharedPlane {
        self.plane
            .as_ref()
            .unwrap_or_else(|| harness_error("setup", format!("{} has no plane", self.phrase)))
    }

    /// Host one more log, through the node's own primitive.
    pub fn host(&mut self, log: &LogId) {
        self.node.host_log(log.clone()).unwrap_or_else(|e| {
            harness_error(
                "setup",
                format!("{} hosts {}: {e}", self.phrase, lname(log)),
            )
        });
    }

    /// Apply governance operations through the node (the registered seam).
    pub fn apply(&mut self, ops: &[&SignedGovOp]) {
        for op in ops {
            match self.node.apply_governance((*op).clone()) {
                Ok(true) => {}
                other => harness_error(
                    "setup",
                    format!(
                        "{}: a governance operation must apply: {other:?}",
                        self.phrase
                    ),
                ),
            }
        }
    }

    /// Issue `values` as one batch on `log`, through the path `POST /ops`
    /// uses (`GenericNode::submit_batch`).
    pub fn write(&mut self, log: &LogId, values: &[i64]) -> BatchResult {
        self.node.submit_batch(
            Some(log.clone()),
            values.iter().map(|v| Reg(*v)).collect(),
            None,
        )
    }

    /// The frames written since the last take.
    pub fn take(&self) -> Vec<Sent> {
        std::mem::take(
            &mut *self
                .wire
                .lock()
                .unwrap_or_else(|e| harness_error("wire", format!("poisoned: {e}"))),
        )
    }

    /// Hand every frame `from` wrote that is addressed to this node (or
    /// broadcast) to this node's handler, as `from`'s peer id. A frame a node
    /// wrote always decodes; one that does not is a harness error.
    pub fn hand(&mut self, from: &str, sent: &[Sent]) {
        for frame in sent {
            if frame.to.as_deref().is_some_and(|to| to != self.id) {
                continue;
            }
            let message = read_line(&frame.line);
            self.node.handle_transport_message(from.to_owned(), message);
        }
    }

    /// Hand one line the oracle wrote to this node's handler, as `from`.
    /// `Err` when the line does not decode as a frame of this tree's wire.
    pub fn offer(&mut self, from: &str, line: &str) -> Result<(), String> {
        let message: TransportMessage<Reg> =
            serde_json::from_str(line.trim_end()).map_err(|e| format!("{e}"))?;
        self.node.handle_transport_message(from.to_owned(), message);
        Ok(())
    }

    /// One hosted log.
    pub fn log(&self, log: &LogId) -> &LogReplica<NRec> {
        self.node.hosted(log).unwrap_or_else(|| {
            harness_error(
                "setup",
                format!("{} does not host {}", self.phrase, lname(log)),
            )
        })
    }

    pub fn deliveries(&self, log: &LogId) -> &[Delivery] {
        &self.log(log).log().0.delivered
    }

    pub fn delivered_values(&self, log: &LogId) -> Vec<i64> {
        self.deliveries(log).iter().map(|d| d.value).collect()
    }

    pub fn times(&self, log: &LogId, value: i64) -> usize {
        self.deliveries(log)
            .iter()
            .filter(|d| d.value == value)
            .count()
    }

    pub fn delivery(&self, log: &LogId, value: i64) -> Option<&Delivery> {
        self.deliveries(log).iter().find(|d| d.value == value)
    }

    /// Delivered exactly once, by `origin`, with a proven signature.
    pub fn once_proven(&self, log: &LogId, value: i64, origin: &str) -> bool {
        self.times(log, value) == 1
            && self
                .delivery(log, value)
                .is_some_and(|d| d.authorship == Authorship::Proven && d.origin == pid(origin))
    }

    /// The register's value as the log evaluates it, sorted.
    pub fn value(&self, log: &LogId) -> Vec<i64> {
        self.log(log).log().0.inner.eval(&Read::<Vec<i64>>::new())
    }

    pub fn held(&self, log: &LogId) -> usize {
        self.log(log).stability().held
    }

    /// Where this node's member table puts a principal.
    pub fn knows(&self, log: &LogId, phrase: &str) -> bool {
        lock_interner(self.log(log).tcsb().interner())
            .get(&pid(phrase))
            .is_some()
    }

    /// A principal's row in one log's stability denominator.
    pub fn row(&self, log: &LogId, phrase: &str) -> Row {
        let tcsb = self.log(log).tcsb();
        let Some(idx) = lock_interner(tcsb.interner()).get(&pid(phrase)) else {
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

    /// The stable version's column for `phrase` in `log`.
    pub fn stable_seq(&self, log: &LogId, phrase: &str) -> usize {
        self.log(log)
            .stability()
            .stable_version
            .iter()
            .find(|(id, _)| *id == pid(phrase))
            .map_or(0, |(_, seq)| *seq)
    }

    /// The node-wide member table, as a list of ids in index order.
    pub fn table(&self, log: &LogId) -> Vec<String> {
        lock_interner(self.log(log).tcsb().interner())
            .resolver()
            .into_vec()
    }
}

/// Frames of one `type`, addressed to `to` (or broadcast when `to` is `None`
/// and `broadcast` is set).
pub fn frames_of<'a>(sent: &'a [Sent], kind: &str) -> Vec<&'a Sent> {
    sent.iter().filter(|s| s.kind() == kind).collect()
}

/// The model frames among `sent`, decoded.
pub fn model_frames(sent: &[Sent]) -> Vec<TransportMessage<Reg>> {
    sent.iter()
        .filter(|s| matches!(s.kind().as_str(), "Event" | "Batch"))
        .map(|s| read_line(&s.line))
        .collect()
}

/// Every event the model frames among `sent` carry, in frame order, with the
/// frame's envelope.
pub fn events_in(sent: &[Sent]) -> Vec<EventMessage<Reg>> {
    model_frames(sent)
        .iter()
        .flat_map(|m| {
            ops_in(m)
                .into_iter()
                .map(|op| message_in(m, op))
                .collect::<Vec<_>>()
        })
        .collect()
}

/// The roster the scenario needs; jo and xavier never in it.
pub fn roster(members: &[&str]) -> Gov {
    gov(members)
}

/// Whether a batch was applied whole.
pub fn applied(result: &BatchResult) -> bool {
    result.outcome == BatchOutcome::Applied && result.applied == result.of
}

/// A batch the scenario needs issued: a refusal is a check failure the caller
/// records; this only describes it.
pub fn describe(result: &BatchResult) -> String {
    format!(
        "{:?}, {} of {} applied: {}",
        result.outcome, result.applied, result.of, result.message
    )
}

// -----------------------------------------------------------------------------
// Adversaries: DT.12a's nodes, not under test
// -----------------------------------------------------------------------------

/// A node that signs as `phrase` and has no guard: the roster applied, nothing
/// pinned (dt-xavier in DT.12a's world vi).
pub fn signing_stranger(phrase: &'static str, gov: &Gov, log: &LogId) -> Node {
    let mut node = Node::new(phrase, gov);
    node.apply(&gov.roster);
    node.host_log("X", log, true);
    node
}

/// A node that claims `phrase`'s id and signs nothing.
pub fn impostor(phrase: &'static str, gov: &Gov, log: &LogId) -> Node {
    let mut node = Node::new(phrase, gov);
    node.apply(&gov.roster);
    node.host_log("X", log, false);
    node
}

/// One write of an adversary node, as an event line.
pub fn adversary_line(node: &mut Node, value: i64) -> (String, EventMessage<Reg>) {
    let message = node.write("X", value).unwrap_or_else(|e| {
        harness_error("setup", format!("{} must issue {value}: {e}", node.phrase))
    });
    let line = line_of(&TransportMessage::Event {
        event: message.clone(),
    });
    (line, message)
}

// -----------------------------------------------------------------------------
// A bootnode that records what registers with it
// -----------------------------------------------------------------------------

/// A directory that answers every register with an empty roster and records
/// each request's path and JSON body.
pub struct FakeBootnode {
    pub url: String,
    pub seen: Arc<Mutex<Vec<(String, Value)>>>,
}

impl FakeBootnode {
    pub fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .unwrap_or_else(|e| harness_error("bootnode", format!("bind: {e}")));
        let port = listener
            .local_addr()
            .unwrap_or_else(|e| harness_error("bootnode", e))
            .port();
        let seen: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
        let record = Arc::clone(&seen);
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                let mut reader = BufReader::new(match stream.try_clone() {
                    Ok(s) => s,
                    Err(_) => continue,
                });
                let mut request_line = String::new();
                if reader.read_line(&mut request_line).is_err() {
                    continue;
                }
                let mut length = 0usize;
                loop {
                    let mut header = String::new();
                    if reader.read_line(&mut header).is_err() {
                        break;
                    }
                    let trimmed = header.trim_end();
                    if trimmed.is_empty() {
                        break;
                    }
                    if let Some((name, value)) = trimmed.split_once(':') {
                        if name.eq_ignore_ascii_case("content-length") {
                            length = value.trim().parse().unwrap_or(0);
                        }
                    }
                }
                let mut body = vec![0u8; length];
                let _ = reader.read_exact(&mut body);
                let path = request_line
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("")
                    .to_owned();
                let value: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                if let Ok(mut seen) = record.lock() {
                    seen.push((path, value));
                }
                let answer = r#"{"peers":[],"epoch":0}"#;
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    answer.len(),
                    answer
                );
                let _ = stream.flush();
            }
        });
        Self {
            url: format!("http://127.0.0.1:{port}"),
            seen,
        }
    }

    /// The register bodies seen so far.
    pub fn registrations(&self) -> Vec<Value> {
        self.seen
            .lock()
            .map(|seen| {
                seen.iter()
                    .filter(|(path, _)| path.ends_with("/register"))
                    .map(|(_, body)| body.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Wait up to `timeout` for a registration `pick` accepts.
    pub fn await_registration(
        &self,
        timeout: Duration,
        pick: impl Fn(&Value) -> bool,
    ) -> Option<Value> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(found) = self.registrations().into_iter().find(|b| pick(b)) {
                return Some(found);
            }
            if Instant::now() >= deadline {
                return None;
            }
            thread::sleep(Duration::from_millis(50));
        }
    }
}

/// Registration and model-naming hooks for a join by id alone: no descriptor,
/// no header.
pub fn no_key(_: &Value) -> Option<String> {
    None
}

pub fn no_header(_: &LogId, _: &ServedDescriptor) -> Vec<Reg> {
    Vec::new()
}
