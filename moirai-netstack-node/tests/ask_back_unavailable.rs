//! A replica that cannot answer `ReplicaPort::undelivered` (the port's default)
//! leaves the node unable to ask a SyncRequest sender back. The node still
//! answers with a batch, counts each such request under
//! `ask_back_unavailable` in `Node::metrics()`, and logs it once per log,
//! naming the log and the replica's reason. Each test runs in a child copy of
//! this binary so the parent can read the node's log lines (stderr).

use std::process::Command;

use moirai_netstack::{LogId, Opaque, Progress, ReplicaFactory, ReplicaPort, TransportMessage};
use moirai_netstack_node::Node;
use moirai_netstack_testkit::{ToyFactory, ToyReplica};
use moirai_netstack_transport::transport::{CrdtTransport, PeerId, PeerInfo, TransportResult};
use serde_json::{Value, json};

const CHILD: &str = "ASK_BACK_UNAVAILABLE_CHILD";
const MEMBERS: [&str; 3] = ["ann", "bob", "cy"];
/// Part of the port's default reason for `undelivered`.
const REASON: &str = "does not compare a frontier";

fn first() -> LogId {
    LogId::parse("0123456789abcdef0123456789abcdef").expect("a log id")
}

fn second() -> LogId {
    LogId::parse("fedcba9876543210fedcba9876543210").expect("a log id")
}

/// The toy replica with `undelivered` left to the port's default.
struct NoCompare(ToyReplica);

impl ReplicaPort for NoCompare {
    fn replica_id(&self) -> &str {
        self.0.replica_id()
    }
    fn submit(&mut self, op: Value) -> Result<Opaque, String> {
        self.0.submit(op)
    }
    fn apply_remote(&mut self, from: &str, ops: Opaque) -> Result<(), String> {
        self.0.apply_remote(from, ops)
    }
    fn frontier(&self) -> Opaque {
        self.0.frontier()
    }
    fn ops_since(&mut self, frontier: Opaque) -> Result<Opaque, String> {
        self.0.ops_since(frontier)
    }
    fn progress(&self) -> Progress {
        self.0.progress()
    }
    fn members(&self) -> Vec<String> {
        self.0.members()
    }
    fn has_history_from(&self, peer: &str) -> bool {
        self.0.has_history_from(peer)
    }
    fn read_state(&self) -> Value {
        self.0.read_state()
    }
}

#[derive(Default)]
struct NoCompareFactory(ToyFactory);

impl ReplicaFactory for NoCompareFactory {
    type Replica = NoCompare;
    fn open(&mut self, log: &str, self_id: &str, members: &[String]) -> NoCompare {
        NoCompare(self.0.open(log, self_id, members))
    }
}

/// Records what the node sends; receives nothing; no peer is connected.
struct Recorder {
    id: PeerId,
    sent: Vec<(PeerId, TransportMessage)>,
}

impl CrdtTransport for Recorder {
    fn local_id(&self) -> &PeerId {
        &self.id
    }
    fn send(&mut self, peer: &PeerId, msg: TransportMessage) -> TransportResult<()> {
        self.sent.push((peer.clone(), msg));
        Ok(())
    }
    fn broadcast(&mut self, _msg: TransportMessage) -> TransportResult<()> {
        Ok(())
    }
    fn try_recv(&mut self) -> TransportResult<Option<(PeerId, TransportMessage)>> {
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

/// ann, alone with a recorder, hosting `first()` and `second()`.
fn ann<F: ReplicaFactory>(factory: F) -> Node<F, Recorder> {
    let recorder = Recorder {
        id: "ann".to_string(),
        sent: Vec::new(),
    };
    let mut node = Node::new(factory, "ann".to_string(), &MEMBERS, recorder, first());
    node.host_log(second()).expect("a fresh id");
    node
}

/// bob's frontier on `log`, holding one op ann has not delivered.
fn lead(log: &LogId, element: &str) -> Value {
    let members: Vec<String> = MEMBERS.map(String::from).to_vec();
    let mut bob = ToyFactory.open(log.as_str(), "bob", &members);
    bob.submit(json!(element)).expect("a valid op is accepted");
    bob.frontier()
}

/// bob's SyncRequest for `log` handed to ann: the tags of what ann sent bob.
fn ask<F: ReplicaFactory>(
    ann: &mut Node<F, Recorder>,
    log: &LogId,
    frontier: Value,
) -> Vec<&'static str> {
    ann.transport_mut().sent.clear();
    let since = json!({ "log_id": log.as_str(), "frontier": frontier });
    ann.handle_transport_message("bob".to_string(), TransportMessage::SyncRequest { since });
    std::mem::take(&mut ann.transport_mut().sent)
        .into_iter()
        .map(|(to, msg)| {
            assert_eq!(to, "bob", "ann sent a frame to someone other than bob");
            match msg {
                TransportMessage::Batch { .. } => "Batch",
                TransportMessage::SyncRequest { .. } => "SyncRequest",
                _ => "other",
            }
        })
        .collect()
}

fn unavailable<F: ReplicaFactory, T: CrdtTransport>(node: &Node<F, T>) -> Option<u64> {
    node.metrics()["ask_back_unavailable"].as_u64()
}

/// In the parent: run `test` alone in a child copy of this binary, check that
/// it passed and that, for each `(log, n)`, exactly `n` stderr lines name
/// `log` and the replica's reason. In the child: run `body`.
fn in_child(test: &str, lines: &[(LogId, usize)], body: impl FnOnce()) {
    if std::env::var_os(CHILD).is_some() {
        return body();
    }
    let out = Command::new(std::env::current_exe().expect("the test binary"))
        .args([test, "--exact", "--nocapture", "--test-threads=1"])
        .env(CHILD, "1")
        .output()
        .expect("run the child");
    let (stdout, stderr) = (
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    assert!(
        out.status.success() && stdout.contains("1 passed"),
        "{test} failed in the child:\n{stdout}\n{stderr}"
    );
    for (log, n) in lines {
        let found = stderr
            .lines()
            .filter(|line| line.contains(log.as_str()) && line.contains(REASON))
            .count();
        assert_eq!(
            found,
            *n,
            "{test}: want {n} log line(s) naming {} and the reason {REASON:?}, got {found}:\n{stderr}",
            log.as_str()
        );
    }
}

/// Both logs have history; bob asks three times on the first and twice on the
/// second, each time with a lead ann lacks. Each gets a batch and no ask-back;
/// all five are counted; one line per log.
#[test]
fn an_ask_back_the_replica_cannot_make_is_counted_and_logged_once_per_log() {
    in_child(
        "an_ask_back_the_replica_cannot_make_is_counted_and_logged_once_per_log",
        &[(first(), 1), (second(), 1)],
        || {
            let mut ann = ann(NoCompareFactory::default());
            assert_eq!(
                unavailable(&ann),
                Some(0),
                "a fresh node: {}",
                ann.metrics()
            );
            assert!(ann.apply_op_to(&first(), json!("red")).success);
            assert!(ann.apply_op_to(&second(), json!("teal")).success);
            for (n, (log, element)) in [
                (first(), "green"),
                (first(), "blue"),
                (first(), "amber"),
                (second(), "plum"),
                (second(), "sand"),
            ]
            .into_iter()
            .enumerate()
            {
                let tags = ask(&mut ann, &log, lead(&log, element));
                assert_eq!(
                    tags,
                    ["Batch"],
                    "request {} on {}: the sync request is answered as before",
                    n + 1,
                    log.as_str()
                );
                assert_eq!(
                    unavailable(&ann),
                    Some(n as u64 + 1),
                    "after request {}: {}",
                    n + 1,
                    ann.metrics()
                );
            }
        },
    );
}

/// A log with no history never asks back, so nothing is missed: not counted,
/// not logged.
#[test]
fn a_log_with_no_history_is_not_counted() {
    in_child(
        "a_log_with_no_history_is_not_counted",
        &[(first(), 0), (second(), 0)],
        || {
            let mut ann = ann(NoCompareFactory::default());
            assert_eq!(ask(&mut ann, &first(), lead(&first(), "green")), ["Batch"]);
            assert_eq!(unavailable(&ann), Some(0), "{}", ann.metrics());
        },
    );
}

/// A replica that answers `undelivered` (the toy) asks back; the counter stays
/// at 0 and nothing is logged.
#[test]
fn a_replica_that_compares_is_not_counted() {
    in_child(
        "a_replica_that_compares_is_not_counted",
        &[(first(), 0), (second(), 0)],
        || {
            let mut ann = ann(ToyFactory);
            assert!(ann.apply_op_to(&first(), json!("red")).success);
            assert_eq!(
                ask(&mut ann, &first(), lead(&first(), "green")),
                ["Batch", "SyncRequest"]
            );
            assert_eq!(unavailable(&ann), Some(0), "{}", ann.metrics());
        },
    );
}
