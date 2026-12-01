//! A node adopts a state answer only from the donor it asked, for the log it
//! asked about, while that request is outstanding. An answer nobody asked for,
//! one from another peer, one for another log, or a second answer to a request
//! already answered is refused: the log keeps nothing of it, the node counts it
//! in `state_answers_refused` and logs the refusal naming the sender and the
//! log (and, for another peer, the donor it asked). Both ways a node asks are
//! covered: the transfer step that every node runs (`poll`), and the ask a node
//! waiting to join sends to a peer it meets (`await_join`). The asked donor's
//! answer is still adopted, and two nodes converge through it.
//!
//! Each case runs in a child copy of this test binary, so that the parent can
//! read the node's log lines (stderr) and check the refusal is logged.
//!
//!   flock ~/.cache/cea-crdt-scratch/cargo.lock \
//!     nice -n 10 cargo test -j 2 -p moirai-netstack-node --locked --test state_answers

#[path = "../../tests/nw31f/common.rs"]
mod common;

use std::collections::{BTreeSet, VecDeque};
use std::process::Command;

use common::OfferingFactory;
use moirai_netstack::{LogId, ReplicaFactory, ReplicaPort, TransportMessage};
use moirai_netstack_node::Node;
use moirai_netstack_transport::transport::{
    CrdtTransport, PeerId, PeerInfo, PeerStatus, TransportResult,
};
use serde_json::json;

const ME: &str = "joiner-jo";
const ASKED: &str = "donor-ann";
const OTHER: &str = "peer-bob";
const STRANGER: &str = "stranger-cy";
const CHILD: &str = "STATE_ANSWERS_CHILD";

fn x() -> LogId {
    LogId::parse("aaaa1111aaaa1111aaaa1111aaaa1111").unwrap()
}

fn y() -> LogId {
    LogId::parse("bbbb2222bbbb2222bbbb2222bbbb2222").unwrap()
}

/// A transport with a fixed list of connected peers, an inbox `poll` drains,
/// and a record of what the node sent (`None` for a broadcast).
struct Wire {
    id: PeerId,
    peers: Vec<PeerId>,
    inbox: VecDeque<(PeerId, TransportMessage)>,
    out: Vec<(Option<PeerId>, TransportMessage)>,
}

impl CrdtTransport for Wire {
    fn local_id(&self) -> &PeerId {
        &self.id
    }
    fn send(&mut self, peer: &PeerId, msg: TransportMessage) -> TransportResult<()> {
        self.out.push((Some(peer.clone()), msg));
        Ok(())
    }
    fn broadcast(&mut self, msg: TransportMessage) -> TransportResult<()> {
        self.out.push((None, msg));
        Ok(())
    }
    fn try_recv(&mut self) -> TransportResult<Option<(PeerId, TransportMessage)>> {
        Ok(self.inbox.pop_front())
    }
    fn peers(&self) -> Vec<PeerInfo> {
        self.peers
            .iter()
            .map(|id| PeerInfo {
                id: id.clone(),
                address: String::new(),
                status: PeerStatus::Connected,
                buffered_messages: 0,
            })
            .collect()
    }
    fn is_connected(&self, peer: &PeerId) -> bool {
        self.peers.contains(peer)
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

type TestNode = Node<OfferingFactory, Wire>;

fn node(me: &str, peers: &[&str]) -> TestNode {
    let wire = Wire {
        id: me.to_string(),
        peers: peers.iter().map(|p| p.to_string()).collect(),
        inbox: VecDeque::new(),
        out: Vec::new(),
    };
    Node::new(OfferingFactory::default(), me.to_string(), &[me], wire, x())
}

/// How the node comes to ask `ASKED` for the state of log x.
#[derive(Clone, Copy)]
enum Ask {
    /// The transfer step of `poll`, which every node runs.
    TransferStep,
    /// A node waiting to join asks a peer it meets (its Hello).
    JoinWait,
}

/// A fresh node knowing `ASKED` and `OTHER`, that has asked `ASKED` (and
/// nobody else) for the state of log x and has no answer yet.
fn asking(ask: Ask) -> TestNode {
    let mut n = node(ME, &[ASKED, OTHER]);
    match ask {
        Ask::TransferStep => {
            n.poll();
        }
        Ask::JoinWait => {
            n.await_join();
            n.handle_transport_message(
                ASKED.to_string(),
                TransportMessage::Hello {
                    id: ASKED.to_string(),
                    metadata: None,
                },
            );
        }
    }
    let asks: Vec<(Option<PeerId>, LogId)> = std::mem::take(&mut n.transport_mut().out)
        .into_iter()
        .filter_map(|(to, msg)| match msg {
            TransportMessage::StateRequest { log_id, .. } => Some((to, log_id)),
            _ => None,
        })
        .collect();
    assert_eq!(
        asks,
        vec![(Some(ASKED.to_string()), x())],
        "set-up: the node was to ask {ASKED} alone for the state of log x"
    );
    n
}

/// A state answer for `log` holding `elements`, as a donor named `origin`
/// that offers a transfer makes it for `ME`.
fn answer(origin: &str, log: &LogId, elements: &[&str]) -> TransportMessage {
    let mut donor = OfferingFactory::default().open(log.as_str(), origin, &[origin.to_string()]);
    for e in elements {
        donor.submit(json!(e)).expect("a string element");
    }
    match donor.state_transfer(ME) {
        Some(Ok((snapshot, log_payload))) => TransportMessage::StateResponse {
            snapshot,
            log: log_payload,
            log_id: log.clone(),
        },
        other => panic!("set-up: the offering toy did not make a snapshot: {other:?}"),
    }
}

fn read<F: ReplicaFactory, T: CrdtTransport>(n: &Node<F, T>, log: &LogId) -> BTreeSet<String> {
    let state = n.hosted(log).expect("hosted").read_state();
    state
        .as_array()
        .unwrap_or_else(|| panic!("the toy reads out an array, got {state}"))
        .iter()
        .map(|e| e.as_str().expect("string elements").to_string())
        .collect()
}

fn set(items: &[&str]) -> BTreeSet<String> {
    items.iter().map(|s| s.to_string()).collect()
}

fn refused_count(n: &TestNode) -> Option<u64> {
    n.metrics()["state_answers_refused"].as_u64()
}

/// The log keeps nothing of a refused answer, and the node counts `count`
/// refused answers so far.
fn assert_refused(n: &TestNode, log: &LogId, count: u64, what: &str) {
    assert_eq!(read(n, log), set(&[]), "{what}: the log adopted the answer");
    assert_eq!(
        n.hosted(log).expect("hosted").progress().delivered,
        0,
        "{what}: the log took in part of the answer"
    );
    assert_eq!(
        refused_count(n),
        Some(count),
        "{what}: metrics state_answers_refused, in {}",
        n.metrics()
    );
}

/// A node waiting to join still refuses a local write.
fn assert_not_joined(n: &mut TestNode, what: &str) {
    let r = n.apply_op(json!("local"));
    assert!(
        !r.success,
        "{what}: a refused answer ended the join wait (a local write was accepted)"
    );
}

/// The asked donor's answer is adopted after whatever came before it.
fn assert_asked_answer_adopted(n: &mut TestNode, refused_before: u64) {
    n.handle_transport_message(ASKED.to_string(), answer(ASKED, &x(), &["a1", "a2"]));
    assert_eq!(
        read(n, &x()),
        set(&["a1", "a2"]),
        "the asked donor's answer was not adopted"
    );
    assert_eq!(
        refused_count(n),
        Some(refused_before),
        "the asked donor's answer was counted as refused, in {}",
        n.metrics()
    );
}

/// In the parent: run `test` alone in a child copy of this binary and check
/// that it passed and that, for each entry of `refusals`, the node logged a
/// line with "refus" that names every word of the entry. In the child: run
/// `body`.
fn in_child(test: &str, refusals: &[&[&str]], body: impl FnOnce()) {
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
    for words in refusals {
        assert!(
            stderr
                .lines()
                .any(|line| line.to_lowercase().contains("refus")
                    && words.iter().all(|w| line.contains(w))),
            "{test}: no refusal line naming {words:?} in the node's log:\n{stderr}"
        );
    }
}

// ---- an answer nobody asked for ------------------------------------------

fn unasked(ask: Ask) {
    let mut n = node(ME, &[]);
    if let Ask::JoinWait = ask {
        n.await_join();
    }
    n.handle_transport_message(STRANGER.to_string(), answer(STRANGER, &x(), &["forged"]));
    assert_refused(&n, &x(), 1, "an answer from a peer never asked");
    if let Ask::JoinWait = ask {
        assert_not_joined(&mut n, "an answer from a peer never asked");
    }
}

#[test]
fn an_unasked_state_answer_is_refused_by_a_node_that_asked_nobody() {
    in_child(
        "an_unasked_state_answer_is_refused_by_a_node_that_asked_nobody",
        &[&[STRANGER, x().as_str()]],
        || unasked(Ask::TransferStep),
    );
}

#[test]
fn an_unasked_state_answer_is_refused_by_a_node_waiting_to_join() {
    in_child(
        "an_unasked_state_answer_is_refused_by_a_node_waiting_to_join",
        &[&[STRANGER, x().as_str()]],
        || unasked(Ask::JoinWait),
    );
}

// ---- an answer from a peer other than the donor asked --------------------

fn wrong_donor(ask: Ask) {
    let mut n = asking(ask);
    n.handle_transport_message(OTHER.to_string(), answer(OTHER, &x(), &["b1"]));
    assert_refused(&n, &x(), 1, "an answer from a connected peer not asked");
    if let Ask::JoinWait = ask {
        assert_not_joined(&mut n, "an answer from a connected peer not asked");
    }
    assert_asked_answer_adopted(&mut n, 1);
}

#[test]
fn a_state_answer_from_a_peer_not_asked_is_refused_on_the_transfer_step() {
    in_child(
        "a_state_answer_from_a_peer_not_asked_is_refused_on_the_transfer_step",
        &[&[OTHER, ASKED, x().as_str()]],
        || wrong_donor(Ask::TransferStep),
    );
}

#[test]
fn a_state_answer_from_a_peer_not_asked_is_refused_while_waiting_to_join() {
    in_child(
        "a_state_answer_from_a_peer_not_asked_is_refused_while_waiting_to_join",
        &[&[OTHER, ASKED, x().as_str()]],
        || wrong_donor(Ask::JoinWait),
    );
}

// ---- an answer for a log the donor was not asked about -------------------

fn wrong_log(ask: Ask) {
    let mut n = asking(ask);
    // Hosted after the ask, so that no request for y is outstanding.
    n.host_log(y()).expect("a fresh id");
    n.handle_transport_message(ASKED.to_string(), answer(ASKED, &y(), &["y1"]));
    assert_refused(&n, &y(), 1, "an answer for a log not asked about");
    assert_asked_answer_adopted(&mut n, 1);
    assert_eq!(read(&n, &y()), set(&[]), "log y took in log x's answer");
}

#[test]
fn a_state_answer_for_a_log_not_asked_about_is_refused_on_the_transfer_step() {
    in_child(
        "a_state_answer_for_a_log_not_asked_about_is_refused_on_the_transfer_step",
        &[&[ASKED, y().as_str()]],
        || wrong_log(Ask::TransferStep),
    );
}

#[test]
fn a_state_answer_for_a_log_not_asked_about_is_refused_while_waiting_to_join() {
    in_child(
        "a_state_answer_for_a_log_not_asked_about_is_refused_while_waiting_to_join",
        &[&[ASKED, y().as_str()]],
        || wrong_log(Ask::JoinWait),
    );
}

// ---- a second answer to a request already answered -----------------------

fn repeated(ask: Ask) {
    let mut n = asking(ask);
    assert_asked_answer_adopted(&mut n, 0);
    n.handle_transport_message(ASKED.to_string(), answer(ASKED, &x(), &["a1", "a2", "a3"]));
    assert_eq!(
        read(&n, &x()),
        set(&["a1", "a2"]),
        "a second answer changed the log"
    );
    assert_eq!(
        refused_count(&n),
        Some(1),
        "a second answer to a request already answered: metrics state_answers_refused, in {}",
        n.metrics()
    );
}

#[test]
fn a_repeated_state_answer_is_refused_on_the_transfer_step() {
    in_child(
        "a_repeated_state_answer_is_refused_on_the_transfer_step",
        &[&[ASKED, x().as_str()]],
        || repeated(Ask::TransferStep),
    );
}

#[test]
fn a_repeated_state_answer_is_refused_while_waiting_to_join() {
    in_child(
        "a_repeated_state_answer_is_refused_while_waiting_to_join",
        &[&[ASKED, x().as_str()]],
        || repeated(Ask::JoinWait),
    );
}

// ---- the asked donor: adopted, and the two nodes converge ----------------

/// Move every frame each node sent to its addressee (a broadcast to the other
/// node), then poll both.
fn pump(nodes: &mut [&mut TestNode; 2]) {
    for i in 0..2 {
        let from = nodes[i].transport().id.clone();
        for (to, msg) in std::mem::take(&mut nodes[i].transport_mut().out) {
            let j = 1 - i;
            if to.is_none() || to.as_deref() == Some(nodes[j].transport().id.as_str()) {
                nodes[j]
                    .transport_mut()
                    .inbox
                    .push_back((from.clone(), msg));
            }
        }
    }
    for n in nodes.iter_mut() {
        n.poll();
    }
}

fn converge_through_the_asked_donor(ask: Ask) {
    let mut donor = node(ASKED, &[ME]);
    for e in ["a1", "a2"] {
        assert!(donor.apply_op(json!(e)).success, "the donor writes {e}");
    }
    donor.transport_mut().out.clear();
    let mut joiner = node(ME, &[ASKED]);
    if let Ask::JoinWait = ask {
        joiner.await_join();
        joiner.transport_mut().inbox.push_back((
            ASKED.to_string(),
            TransportMessage::Hello {
                id: ASKED.to_string(),
                metadata: None,
            },
        ));
    }
    let mut nodes = [&mut joiner, &mut donor];
    for _ in 0..20 {
        pump(&mut nodes);
        if read(&*nodes[0], &x()) == set(&["a1", "a2"]) {
            break;
        }
    }
    assert_eq!(
        read(&*nodes[0], &x()),
        set(&["a1", "a2"]),
        "the joiner did not reach the donor's state"
    );
    let r = nodes[0].apply_op(json!("j1"));
    assert!(
        r.success,
        "the joiner's write after the transfer: {}",
        r.message
    );
    for _ in 0..20 {
        pump(&mut nodes);
    }
    let want = set(&["a1", "a2", "j1"]);
    assert_eq!(
        (read(&*nodes[0], &x()), read(&*nodes[1], &x())),
        (want.clone(), want),
        "the two nodes did not converge"
    );
    assert_eq!(
        refused_count(&*nodes[0]),
        Some(0),
        "the asked donor's answer was refused, in {}",
        nodes[0].metrics()
    );
}

#[test]
fn the_asked_donors_answer_is_adopted_and_two_nodes_converge_on_the_transfer_step() {
    in_child(
        "the_asked_donors_answer_is_adopted_and_two_nodes_converge_on_the_transfer_step",
        &[],
        || converge_through_the_asked_donor(Ask::TransferStep),
    );
}

#[test]
fn the_asked_donors_answer_is_adopted_and_two_nodes_converge_while_waiting_to_join() {
    in_child(
        "the_asked_donors_answer_is_adopted_and_two_nodes_converge_while_waiting_to_join",
        &[],
        || converge_through_the_asked_donor(Ask::JoinWait),
    );
}
