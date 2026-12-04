//! A refused state answer does not join its donor. When the replica refuses the
//! state a donor sent, the node asks that donor for no delta because of it, and
//! nothing that donor sends afterwards ends the wait to join; the node goes on
//! asking, joins through another donor's state or delta, and with the refused
//! donor alone it stays unjoined. Only a later state of that donor that is
//! adopted joins the node through it: neither its answer that it has none to
//! transfer, whichever log that answer is for, nor a state that reorders the
//! members lets its delta join.
//!
//! An answer that a donor has no state of a log concerns that log only: the
//! request open for another log stays open, the state behind the answer is
//! adopted, and the answer joins the node through no other log. Older donors put
//! their own default log in that answer; it is still taken as it was.
//!
//! Donors are real nodes on the toy replica; a bad donor's state answer is
//! replaced in transit by the state of another log, which the toy refuses.
//!
//!   cargo test -p moirai-netstack-node --locked --test refused_state

#[path = "../../tests/nw31f/common.rs"]
mod common;

use std::{
    collections::BTreeSet,
    time::{Duration, Instant},
};

use common::{Offering, OfferingFactory};
use moirai_netstack::{
    LogId, LogPayload, Opaque, Progress, ReplicaFactory, ReplicaPort, TransportMessage,
};
use moirai_netstack_node::Node;
use moirai_netstack_transport::transport::{
    CrdtTransport, PeerId, PeerInfo, PeerStatus, TransportResult,
};
use serde_json::{Value, json};

const ME: &str = "joiner-jo";
const BAD: &str = "donor-xi";
const GOOD: &str = "donor-bea";

/// The bound on every wait; the node's own retry is 2 s.
const WAIT: Duration = Duration::from_secs(12);

/// Just over the node's retry.
const PAST_RETRY: Duration = Duration::from_millis(2100);

fn log() -> LogId {
    LogId::parse("aaaa1111aaaa1111aaaa1111aaaa1111").unwrap()
}

fn second() -> LogId {
    LogId::parse("bbbb2222bbbb2222bbbb2222bbbb2222").unwrap()
}

/// A log whose id sorts before the default log's, so it is asked for first.
fn sorts_first() -> LogId {
    LogId::parse("00001111000011110000111100001111").unwrap()
}

fn foreign() -> LogId {
    LogId::parse("cccc3333cccc3333cccc3333cccc3333").unwrap()
}

/// A transport with a list of connected peers, recording what the node sends
/// (`None` for a broadcast); frames come in by hand.
struct Wire {
    id: PeerId,
    peers: Vec<PeerId>,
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
        Ok(None)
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

fn node<F: ReplicaFactory>(
    factory: F,
    me: &str,
    peers: &[&str],
    default_log: LogId,
) -> Node<F, Wire> {
    let wire = Wire {
        id: me.to_string(),
        peers: peers.iter().map(|p| p.to_string()).collect(),
        out: Vec::new(),
    };
    Node::new(factory, me.to_string(), &[me], wire, default_log)
}

/// A donor, and how its answers are bent in transit.
struct Donor {
    node: Node<OfferingFactory, Wire>,
    /// Its state answers are ones the joiner's replica refuses.
    bad: bool,
    /// Its batches carry no event.
    empty_batches: bool,
    /// Its batches wait in `held` instead of reaching the joiner.
    hold_batches: bool,
    held: Vec<TransportMessage>,
    /// Its answers that it has no state carry this log id, as an older donor's
    /// carry its own default log.
    stamp: Option<LogId>,
}

fn donor(id: &str, elements: &[&str]) -> Donor {
    donor_of(log(), id, elements)
}

/// A donor hosting `default_log` alone.
fn donor_of(default_log: LogId, id: &str, elements: &[&str]) -> Donor {
    let mut node = node(OfferingFactory::default(), id, &[ME], default_log);
    for e in elements {
        assert!(node.apply_op(json!(e)).success, "set-up: {id} writes {e}");
    }
    node.transport_mut().out.clear();
    Donor {
        node,
        bad: false,
        empty_batches: false,
        hold_batches: false,
        held: Vec::new(),
        stamp: None,
    }
}

fn bad_donor() -> Donor {
    Donor {
        bad: true,
        ..donor(BAD, &["x1", "x2"])
    }
}

/// The joiner, its donors, and every frame the joiner addressed to one.
struct Net<F: ReplicaFactory> {
    joiner: Node<F, Wire>,
    donors: Vec<Donor>,
    sent: Vec<(PeerId, TransportMessage)>,
}

/// A node waiting to join, connected to `donors` in that order.
fn joining(donors: Vec<Donor>) -> Net<OfferingFactory> {
    joining_with(OfferingFactory::default(), donors)
}

fn joining_with<F: ReplicaFactory>(factory: F, donors: Vec<Donor>) -> Net<F> {
    let ids: Vec<&str> = donors
        .iter()
        .map(|d| d.node.transport().id.as_str())
        .collect();
    let mut joiner = node(factory, ME, &ids, log());
    joiner.await_join();
    Net {
        joiner,
        donors,
        sent: Vec::new(),
    }
}

impl<F: ReplicaFactory> Net<F> {
    /// Hand every frame the joiner sent to its donor, and the donors' frames to
    /// the joiner. The joiner does not poll.
    fn carry(&mut self) {
        for (to, msg) in std::mem::take(&mut self.joiner.transport_mut().out) {
            if let Some(to) = &to {
                self.sent.push((to.clone(), msg.clone()));
            }
            for i in 0..self.donors.len() {
                let id = self.donors[i].node.transport().id.clone();
                if to.as_ref().is_none_or(|to| *to == id) {
                    self.donors[i]
                        .node
                        .handle_transport_message(ME.to_string(), msg.clone());
                    self.deliver_from(i);
                }
            }
        }
    }

    /// Hand what donor `i` sent or broadcast to the joiner, bent.
    fn deliver_from(&mut self, i: usize) {
        let id = self.donors[i].node.transport().id.clone();
        for (_, msg) in std::mem::take(&mut self.donors[i].node.transport_mut().out) {
            let donor = &mut self.donors[i];
            let msg = match msg {
                TransportMessage::StateResponse { log_id, .. } if donor.bad => {
                    refused_state(log_id)
                }
                TransportMessage::StateUnavailable { reason, log_id } => {
                    let log_id = donor.stamp.clone().unwrap_or(log_id);
                    TransportMessage::StateUnavailable { reason, log_id }
                }
                TransportMessage::Batch { batch } => {
                    let batch = if donor.empty_batches {
                        json!({ "log_id": batch["log_id"], "events": [] })
                    } else {
                        batch
                    };
                    if donor.hold_batches {
                        donor.held.push(TransportMessage::Batch { batch });
                        continue;
                    }
                    TransportMessage::Batch { batch }
                }
                other => other,
            };
            self.joiner.handle_transport_message(id.clone(), msg);
        }
    }

    /// Donor `i` writes `element` and its broadcast reaches the joiner.
    fn live_event(&mut self, i: usize, element: &str) {
        assert!(self.donors[i].node.apply_op(json!(element)).success);
        self.deliver_from(i);
    }

    /// A donor connects after the refusal and sends nothing by itself.
    fn meet(&mut self, donor: Donor) {
        let id = donor.node.transport().id.clone();
        self.donors.push(donor);
        self.joiner.transport_mut().peers.push(id);
    }

    /// The refused donor, seen until now, was asked for no delta and joined
    /// nobody; a donor met now is asked at the next step and joins the node.
    fn only_a_donor_met_now_joins(&mut self, good: Donor) {
        for _ in 0..3 {
            self.carry();
        }
        assert_eq!(
            self.delta_requests(BAD, &log()),
            0,
            "the refused donor was asked for a delta"
        );
        self.assert_not_joined("with the refused donor alone");
        self.meet(good);
        self.joiner.poll();
        self.carry();
        assert_eq!(
            self.state_requests(GOOD, &log()),
            1,
            "the other donor was not asked for its state at the next step"
        );
        self.carry();
        self.carry();
        self.assert_joined("after the other donor's answers");
        assert_eq!(
            self.delta_requests(BAD, &log()),
            0,
            "the refused donor was asked for a delta"
        );
    }

    fn hello(&mut self, id: &str) {
        self.joiner.handle_transport_message(
            id.to_string(),
            TransportMessage::Hello {
                id: id.to_string(),
                metadata: None,
            },
        );
    }

    /// Poll and carry until `done` holds.
    fn until(&mut self, what: &str, done: impl Fn(&Self) -> bool) {
        let deadline = Instant::now() + WAIT;
        while !done(self) {
            assert!(Instant::now() < deadline, "{what}: not within {WAIT:?}");
            self.joiner.poll();
            self.carry();
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Poll and carry for `time`, checking after every step that the joiner
    /// has not joined.
    fn stays_unjoined(&mut self, time: Duration, what: &str) {
        let end = Instant::now() + time;
        while Instant::now() < end {
            self.joiner.poll();
            self.carry();
            self.assert_not_joined(what);
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn state_requests(&self, to: &str, log_id: &LogId) -> usize {
        self.sent
            .iter()
            .filter(|(peer, msg)| {
                peer == to
                    && matches!(msg, TransportMessage::StateRequest { log_id: l, .. } if l == log_id)
            })
            .count()
    }

    fn delta_requests(&self, to: &str, log_id: &LogId) -> usize {
        self.sent
            .iter()
            .filter(|(peer, msg)| {
                peer == to
                    && matches!(msg, TransportMessage::SyncRequest { since }
                        if since["log_id"].as_str() == Some(log_id.as_str()))
            })
            .count()
    }

    fn refusals(&self) -> u64 {
        self.joiner.metrics()["foreign_log_refusals"]
            .as_u64()
            .unwrap()
    }

    /// State answers dropped because no request for them was open.
    fn answers_dropped(&self) -> u64 {
        self.joiner.metrics()["state_answers_refused"]
            .as_u64()
            .unwrap()
    }

    fn assert_not_joined(&mut self, what: &str) {
        let r = self.joiner.apply_op(json!("local"));
        assert!(
            !r.success && r.message.contains("has not joined"),
            "{what}: the node counts as joined (a local write answered {r:?})"
        );
    }

    fn assert_joined(&mut self, what: &str) {
        let r = self.joiner.apply_op(json!("local"));
        assert!(
            r.success,
            "{what}: a local write was refused: {}",
            r.message
        );
    }

    /// The joiner asked the bad donor first, refused its state, and has seen
    /// whatever that donor sent since.
    fn assert_refused_once(&mut self) {
        assert_eq!(
            self.state_requests(BAD, &log()),
            1,
            "set-up: {BAD} is asked"
        );
        assert_eq!(self.refusals(), 1, "set-up: {BAD}'s state is refused");
        assert_eq!(
            self.delta_requests(BAD, &log()),
            0,
            "the donor whose state was refused was asked for a delta"
        );
        assert_eq!(
            read(&self.joiner, &log()),
            set(&[]),
            "something of the refused donor was applied"
        );
        self.assert_not_joined("after the refusal");
    }

    /// Ask the bad donor (by the transfer step) and refuse its state. Three
    /// carries: the ask and its answer, a delta request if one was made, and
    /// its answer.
    fn refuse_by_transfer_step(&mut self) {
        self.joiner.poll();
        for _ in 0..3 {
            self.carry();
        }
        self.assert_refused_once();
    }
}

/// The state of another log under `log_id`, which the toy refuses.
fn refused_state(log_id: LogId) -> TransportMessage {
    let mut replica = OfferingFactory::default().open(foreign().as_str(), BAD, &[BAD.to_string()]);
    replica.submit(json!("foreign")).expect("a string element");
    TransportMessage::StateResponse {
        snapshot: replica
            .snapshot_for(ME)
            .expect("offered")
            .expect("a snapshot"),
        log: LogPayload::Plain(Value::Null),
        log_id,
    }
}

fn read<F: ReplicaFactory>(n: &Node<F, Wire>, log_id: &LogId) -> BTreeSet<String> {
    n.hosted(log_id)
        .expect("hosted")
        .read_state()
        .as_array()
        .expect("the toy reads out an array")
        .iter()
        .map(|e| e.as_str().expect("string elements").to_string())
        .collect()
}

fn set(items: &[&str]) -> BTreeSet<String> {
    items.iter().map(|s| s.to_string()).collect()
}

// ---- a refused donor, then an honest one ---------------------------------

fn refused_then_honest(empty_batches: bool, by_hello: bool) {
    let mut bad = bad_donor();
    bad.empty_batches = empty_batches;
    let mut net = joining(vec![bad, donor(GOOD, &["b1", "b2"])]);
    if by_hello {
        net.hello(BAD);
        for _ in 0..3 {
            net.carry();
        }
        net.assert_refused_once();
    } else {
        net.refuse_by_transfer_step();
    }
    net.joiner.poll();
    net.carry();
    assert_eq!(
        net.state_requests(GOOD, &log()),
        1,
        "the other donor was not asked for its state at the next step"
    );
    assert_eq!(read(&net.joiner, &log()), set(&["b1", "b2"]));
    net.assert_joined("after the other donor's state");
    net.carry();
    assert_eq!(
        net.delta_requests(GOOD, &log()),
        1,
        "the adopted donor's delta"
    );
    assert_eq!(
        net.delta_requests(BAD, &log()),
        0,
        "the refused donor's delta"
    );
}

#[test]
fn a_refused_donor_whose_delta_holds_events_does_not_join_and_the_other_donor_does() {
    refused_then_honest(false, false);
}

#[test]
fn a_refused_donor_whose_delta_is_empty_does_not_join_and_the_other_donor_does() {
    refused_then_honest(true, false);
}

#[test]
fn a_refused_donor_met_by_its_hello_does_not_join_and_the_other_donor_does() {
    refused_then_honest(false, true);
    refused_then_honest(true, true);
}

// ---- the refused donor alone ----------------------------------------------

/// It is asked again after the wait, refused and counted again, and joins the
/// node only once its state is one the replica adopts.
#[test]
fn a_refused_donor_alone_is_asked_again_and_joins_only_when_its_state_is_adopted() {
    let mut net = joining(vec![bad_donor()]);
    net.refuse_by_transfer_step();
    let deadline = Instant::now() + WAIT;
    while net.refusals() < 3 {
        assert!(
            Instant::now() < deadline,
            "no third refusal within {WAIT:?}"
        );
        net.stays_unjoined(Duration::from_millis(100), "with the refused donor alone");
    }
    assert_eq!(net.state_requests(BAD, &log()) as u64, net.refusals());
    assert_eq!(net.delta_requests(BAD, &log()), 0);
    assert_eq!(read(&net.joiner, &log()), set(&[]));

    net.donors[0].bad = false;
    net.until("the mended donor's state", |n| {
        read(&n.joiner, &log()) == set(&["x1", "x2"])
    });
    net.assert_joined("after the mended donor's state");
}

/// The donor is asked for a delta, its state is then refused, and the batch that
/// answers the earlier request arrives: the refusal came last, so it decides.
#[test]
fn a_batch_asked_for_before_the_refusal_does_not_join() {
    // The donor first has nothing to transfer, so it is asked for a delta.
    let mut early = donor(BAD, &[]);
    early.hold_batches = true;
    let mut net = joining(vec![early]);
    net.joiner.poll();
    net.carry();
    net.carry();
    assert_eq!(
        net.delta_requests(BAD, &log()),
        1,
        "set-up: a delta is asked"
    );
    assert_eq!(
        net.donors[0].held.len(),
        1,
        "set-up: its answer is under way"
    );
    // Then it has a state, and the replica refuses it.
    assert!(net.donors[0].node.apply_op(json!("x1")).success);
    net.donors[0].node.transport_mut().out.clear();
    net.donors[0].bad = true;
    net.until("the refusal", |n| n.refusals() == 1);
    for batch in std::mem::take(&mut net.donors[0].held) {
        net.joiner.handle_transport_message(BAD.to_string(), batch);
    }
    net.assert_not_joined("after the batch asked for before the refusal");
    assert_eq!(net.delta_requests(BAD, &log()), 1);
}

// ---- a refusal is not forgotten -------------------------------------------

/// A refused donor that then has no state to transfer is asked again after each
/// wait; its answers only free the request. `then` is what the donor becomes.
fn refused_then_no_state(then: Donor, good: Donor) {
    let mut net = joining(vec![bad_donor()]);
    net.refuse_by_transfer_step();
    net.donors[0] = then;
    let deadline = Instant::now() + WAIT;
    while net.state_requests(BAD, &log()) < 3 {
        assert!(Instant::now() < deadline, "no third ask within {WAIT:?}");
        net.stays_unjoined(
            Duration::from_millis(100),
            "with a refused donor that has no state",
        );
    }
    net.only_a_donor_met_now_joins(good);
}

#[test]
fn a_refused_donor_that_then_offers_no_transfer_does_not_join() {
    refused_then_no_state(donor(BAD, &[]), donor(GOOD, &["b1"]));
}

/// The same when the refused donor hosts another log, and when its answer, an
/// older donor's, names a log the joiner does not host; here the other donor has
/// no state either and joins by its delta.
#[test]
fn a_refused_donor_that_then_hosts_another_log_does_not_join() {
    for stamp in [None, Some(foreign())] {
        let then = Donor {
            stamp,
            ..donor_of(foreign(), BAD, &[])
        };
        refused_then_no_state(then, donor(GOOD, &[]));
    }
}

/// The donor hosts the default log only and, an older donor, answers a request
/// for another log with the default log's id: once with no request for the
/// default log out, once with one out.
#[test]
fn a_refused_donors_no_state_for_another_log_does_not_join() {
    let mut net = joining(vec![bad_donor()]);
    net.donors[0].stamp = Some(log());
    net.refuse_by_transfer_step();
    net.joiner.host_log(sorts_first()).expect("a fresh id");
    net.joiner.poll();
    for _ in 0..3 {
        net.carry();
    }
    assert_eq!(
        net.state_requests(BAD, &sorts_first()),
        1,
        "set-up: the other log is asked for"
    );
    assert_eq!(net.state_requests(BAD, &log()), 1, "set-up: no request out");
    assert_eq!(
        net.delta_requests(BAD, &log()),
        0,
        "the refused donor was asked for a delta"
    );
    std::thread::sleep(PAST_RETRY);
    net.joiner.poll();
    net.carry();
    assert_eq!(
        net.state_requests(BAD, &sorts_first()),
        2,
        "set-up: both logs are asked for in one step"
    );
    assert_eq!(
        net.state_requests(BAD, &log()),
        2,
        "set-up: one request out"
    );
    net.only_a_donor_met_now_joins(donor(GOOD, &["b1"]));
}

/// The donor stalls for just over the retry wait, so two requests for another
/// log and one for the default log are out when its answers, with an older
/// donor's log id, start to arrive.
#[test]
fn two_late_no_state_answers_for_another_log_do_not_join() {
    let mut net = joining(vec![bad_donor()]);
    net.donors[0].stamp = Some(log());
    net.refuse_by_transfer_step();
    net.joiner.host_log(sorts_first()).expect("a fresh id");
    net.joiner.poll();
    std::thread::sleep(PAST_RETRY);
    net.joiner.poll();
    net.carry();
    assert_eq!(
        net.state_requests(BAD, &sorts_first()),
        2,
        "set-up: two requests for the other log"
    );
    assert_eq!(
        net.state_requests(BAD, &log()),
        2,
        "set-up: one request out"
    );
    net.only_a_donor_met_now_joins(donor(GOOD, &["b1"]));
}

/// The refused donor's later state reorders the members: it is turned away, and
/// the fallback to a delta is for donors that were not refused.
#[test]
fn a_refused_donor_whose_later_state_reorders_the_members_does_not_join() {
    let mut net = joining_with(Reordering, vec![bad_donor()]);
    net.refuse_by_transfer_step();
    net.joiner.host_log(second()).expect("a fresh id");
    assert!(net.joiner.apply_op_to(&second(), json!("held")).success);
    net.joiner.transport_mut().out.clear();
    net.donors[0].bad = false;
    net.until("the later state", |n| n.state_requests(BAD, &log()) == 2);
    assert_eq!(
        read(&net.joiner, &log()),
        set(&[]),
        "set-up: the later state is turned away"
    );
    net.only_a_donor_met_now_joins(donor(GOOD, &["b1"]));
    assert_eq!(read(&net.joiner, &log()), set(&["b1", "local"]));
    assert_eq!(
        net.refusals(),
        1,
        "set-up: the first state alone is refused"
    );
}

// ---- no state for another log ---------------------------------------------

/// Both logs are asked for in one step. The donor has no state for the first,
/// and its state for the default log, right behind that answer, is adopted.
#[test]
fn a_no_state_answer_for_another_log_leaves_the_default_logs_request_open() {
    let mut net = joining(vec![donor(GOOD, &["b1", "b2"])]);
    net.joiner.host_log(sorts_first()).expect("a fresh id");
    net.joiner.poll();
    net.carry();
    assert_eq!(
        net.state_requests(GOOD, &sorts_first()),
        1,
        "set-up: both logs are asked for"
    );
    assert_eq!(net.state_requests(GOOD, &log()), 1, "set-up: both logs");
    assert_eq!(
        net.answers_dropped(),
        0,
        "the state behind the answer was dropped"
    );
    assert_eq!(read(&net.joiner, &log()), set(&["b1", "b2"]));
    net.assert_joined("after the donor's state, before any delta");
    net.carry();
    assert_eq!(
        net.delta_requests(GOOD, &sorts_first()),
        1,
        "the fallback for the log with no state"
    );
    assert_eq!(
        net.delta_requests(GOOD, &log()),
        1,
        "the adopted donor's delta alone"
    );
}

/// The same with the two logs changed over: the donor has no state for the
/// default log, and its state for the other log is adopted. Neither joins.
#[test]
fn a_no_state_answer_for_the_default_log_leaves_another_logs_request_open() {
    let mut net = joining(vec![donor_of(second(), GOOD, &["s1"])]);
    net.joiner.host_log(second()).expect("a fresh id");
    net.joiner.poll();
    net.carry();
    assert_eq!(
        net.state_requests(GOOD, &log()),
        1,
        "set-up: both logs are asked for"
    );
    assert_eq!(net.state_requests(GOOD, &second()), 1, "set-up: both logs");
    assert_eq!(
        net.answers_dropped(),
        0,
        "the state behind the answer was dropped"
    );
    assert_eq!(read(&net.joiner, &second()), set(&["s1"]));
    for _ in 0..2 {
        net.carry();
    }
    assert_eq!(
        net.delta_requests(GOOD, &log()),
        1,
        "the fallback for the log with no state"
    );
    net.assert_not_joined("after a state of another log");
}

/// One donor is asked for the default log and has not answered. Another, which
/// has that log but was asked for a different one, answers that it has no state
/// for that one: it does not join the node, and the request out stays out.
#[test]
fn an_unrefused_donors_no_state_for_another_log_does_not_join() {
    const SLOW: &str = "donor-cy";
    let mut net = joining(vec![donor(SLOW, &["c1"])]);
    net.joiner.poll();
    let late = std::mem::take(&mut net.joiner.transport_mut().out);
    net.meet(donor(GOOD, &["b1"]));
    net.joiner.transport_mut().peers.reverse();
    net.joiner.host_log(sorts_first()).expect("a fresh id");
    net.joiner.poll();
    for _ in 0..3 {
        net.carry();
    }
    assert_eq!(
        net.state_requests(GOOD, &sorts_first()),
        1,
        "set-up: the other log is asked for"
    );
    assert_eq!(
        net.delta_requests(GOOD, &log()),
        0,
        "an answer for another log led to a delta request for the default log"
    );
    net.assert_not_joined("after a no state answer for another log");
    assert_eq!(read(&net.joiner, &log()), set(&[]));

    net.joiner.poll();
    net.carry();
    assert_eq!(
        net.state_requests(SLOW, &sorts_first()),
        1,
        "the log with no state was not asked for at the next step"
    );
    assert_eq!(
        net.state_requests(GOOD, &log()),
        0,
        "the request for the default log did not stay open"
    );
    net.carry();
    net.assert_not_joined("after both no state answers for another log");
    net.joiner.transport_mut().out.extend(late);
    net.carry();
    assert_eq!(net.answers_dropped(), 0, "the slow donor's state");
    assert_eq!(read(&net.joiner, &log()), set(&["c1"]));
    net.assert_joined("after the slow donor's state");
}

/// A lone donor whose first state was refused and that then has a good one,
/// while a log it does not host is asked for in the same steps.
#[test]
fn a_lone_mended_donor_joins_while_another_log_is_asked_for_in_step() {
    let mut net = joining(vec![bad_donor()]);
    net.refuse_by_transfer_step();
    net.joiner.host_log(sorts_first()).expect("a fresh id");
    net.joiner.poll();
    for _ in 0..3 {
        net.carry();
    }
    net.donors[0].bad = false;
    std::thread::sleep(PAST_RETRY);
    net.joiner.poll();
    net.carry();
    assert_eq!(
        net.state_requests(BAD, &sorts_first()),
        2,
        "set-up: both logs are asked for in one step"
    );
    assert_eq!(net.state_requests(BAD, &log()), 2, "set-up: both logs");
    assert_eq!(net.answers_dropped(), 0, "the good state was dropped");
    assert_eq!(read(&net.joiner, &log()), set(&["x1", "x2"]));
    net.assert_joined("after the mended donor's state");
}

// ---- an older donor's no state --------------------------------------------

/// An older donor's answer names a log the joiner does not host: every log
/// waiting on that donor falls back, and the next donor is asked at the next step.
#[test]
fn an_older_donors_no_state_naming_a_log_not_hosted_frees_every_log_waiting_on_it() {
    const OLDER: &str = "donor-old";
    let older = Donor {
        stamp: Some(foreign()),
        ..donor_of(foreign(), OLDER, &["f1"])
    };
    let mut good = donor(GOOD, &["b1"]);
    good.node.host_log(sorts_first()).expect("a fresh id");
    let mut net = joining(vec![older, good]);
    net.joiner.host_log(sorts_first()).expect("a fresh id");
    net.joiner.poll();
    for _ in 0..3 {
        net.carry();
    }
    for log_id in [log(), sorts_first()] {
        assert_eq!(net.state_requests(OLDER, &log_id), 1, "set-up: {log_id}");
        assert_eq!(net.delta_requests(OLDER, &log_id), 1, "{log_id}: one delta");
    }
    net.assert_not_joined("after the older donor's answers");
    net.joiner.poll();
    net.carry();
    for log_id in [log(), sorts_first()] {
        assert_eq!(
            net.state_requests(GOOD, &log_id),
            1,
            "{log_id}: the other donor was not asked at the next step"
        );
    }
    assert_eq!(read(&net.joiner, &log()), set(&["b1"]));
    net.assert_joined("after the other donor's state");
}

/// An older donor's answer for another log names the default log: it is taken
/// as the answer for the default log, and the donor joins by its delta.
#[test]
fn an_older_donors_no_state_naming_the_default_log_is_taken_for_that_log() {
    let older = Donor {
        stamp: Some(log()),
        ..donor(GOOD, &["b1"])
    };
    let mut net = joining(vec![older]);
    net.joiner.host_log(sorts_first()).expect("a fresh id");
    net.joiner.poll();
    net.carry();
    assert_eq!(net.answers_dropped(), 1, "the state behind the answer");
    net.assert_not_joined("before the delta");
    net.carry();
    assert_eq!(net.delta_requests(GOOD, &log()), 1);
    assert_eq!(read(&net.joiner, &log()), set(&["b1"]));
    net.assert_joined("after the delta");
}

// ---- history by a live event after the refusal ---------------------------

/// After the refusal a live event gives the log history, so no state is asked
/// for any more; the node still joins, by the other donor's delta.
fn live_event_then_join(writer: usize, element: &str, want: &[&str]) {
    let mut net = joining(vec![bad_donor(), donor(GOOD, &["b1", "b2"])]);
    net.refuse_by_transfer_step();
    net.live_event(writer, element);
    assert_eq!(
        read(&net.joiner, &log()),
        set(&[element]),
        "set-up: history"
    );
    net.assert_not_joined("after the live event");
    net.until("a frame to the other donor and its answer", |n| {
        read(&n.joiner, &log()) == set(want)
    });
    net.carry();
    net.assert_joined("after the other donor's delta");
    assert_eq!(
        net.delta_requests(BAD, &log()),
        0,
        "the refused donor was asked for a delta"
    );
}

#[test]
fn a_live_event_of_the_other_donor_after_the_refusal_leaves_a_way_to_join() {
    live_event_then_join(1, "b3", &["b1", "b2", "b3"]);
}

#[test]
fn a_live_event_of_the_refused_donor_leaves_a_way_to_join_through_the_other() {
    live_event_then_join(0, "x3", &["b1", "b2", "x3"]);
}

/// The log has history, the refused donor is the only peer: no delta it answers
/// joins the node, even one asked on its Hello. A donor met later joins it, and
/// from then on the refused donor is caught up with as any peer is.
#[test]
fn with_history_the_refused_donor_alone_does_not_join_and_a_donor_met_later_does() {
    let mut net = joining(vec![bad_donor()]);
    net.refuse_by_transfer_step();
    net.live_event(0, "x3");
    net.stays_unjoined(
        Duration::from_millis(2500),
        "with history and the refused donor alone",
    );
    assert_eq!(net.delta_requests(BAD, &log()), 0);
    net.hello(BAD);
    net.stays_unjoined(
        Duration::from_millis(100),
        "after the refused donor's Hello",
    );

    net.meet(donor(GOOD, &["b1"]));
    net.hello(GOOD);
    net.until("the later donor's delta", |n| {
        read(&n.joiner, &log()).contains("b1")
    });
    net.carry();
    net.assert_joined("after the later donor's delta");

    // x4 is lost on the way, so only a delta can bring it.
    assert!(net.donors[0].node.apply_op(json!("x4")).success);
    net.donors[0].node.transport_mut().out.clear();
    let before = net.delta_requests(BAD, &log());
    net.hello(BAD);
    net.until("the refused donor's delta", |n| {
        read(&n.joiner, &log()).is_superset(&set(&["b1", "x1", "x2", "x3", "x4"]))
    });
    assert_eq!(
        net.delta_requests(BAD, &log()),
        before + 1,
        "a joined node asks a peer for a delta on its Hello"
    );
}

// ---- logs and nodes with no wait to join ---------------------------------

#[test]
fn a_refusal_on_another_log_asks_no_delta_of_that_donor_and_the_next_is_adopted() {
    let mut donors = vec![bad_donor(), donor(GOOD, &["b1"])];
    for (d, element) in donors.iter_mut().zip(["xx", "bb"]) {
        d.node.host_log(second()).expect("a fresh id");
        assert!(d.node.apply_op_to(&second(), json!(element)).success);
        d.node.transport_mut().out.clear();
    }
    let mut net = joining(donors);
    net.joiner.host_log(second()).expect("a fresh id");
    net.joiner.poll();
    for _ in 0..3 {
        net.carry();
    }
    assert_eq!(
        net.state_requests(BAD, &second()),
        1,
        "set-up: {BAD} is asked"
    );
    assert_eq!(read(&net.joiner, &second()), set(&[]));
    assert_eq!(
        net.delta_requests(BAD, &second()),
        0,
        "a delta of the refused log"
    );
    net.joiner.poll();
    net.carry();
    assert_eq!(read(&net.joiner, &second()), set(&["bb"]));
}

#[test]
fn a_node_that_awaits_no_join_asks_no_delta_of_a_refused_donor_and_still_writes() {
    let mut net = joining(vec![bad_donor(), donor(GOOD, &["b1"])]);
    net.joiner.join("set-up");
    net.joiner.poll();
    for _ in 0..3 {
        net.carry();
    }
    assert_eq!(net.refusals(), 1, "set-up: {BAD}'s state is refused");
    assert_eq!(net.delta_requests(BAD, &log()), 0);
    net.joiner.poll();
    net.carry();
    assert_eq!(read(&net.joiner, &log()), set(&["b1"]));
    net.assert_joined("a node that awaits no join");
}

// ---- joins that do not change --------------------------------------------

#[test]
fn an_honest_donors_state_joins() {
    let mut net = joining(vec![donor(GOOD, &["b1", "b2"])]);
    net.assert_not_joined("before any answer");
    net.joiner.poll();
    net.carry();
    assert_eq!(read(&net.joiner, &log()), set(&["b1", "b2"]));
    net.assert_joined("after an honest donor's state");
}

#[test]
fn a_donor_that_offers_no_transfer_joins_by_its_delta() {
    let mut net = joining(vec![donor(GOOD, &[])]);
    net.joiner.poll();
    net.carry();
    net.assert_not_joined("before the delta");
    net.carry();
    assert_eq!(net.delta_requests(GOOD, &log()), 1);
    net.assert_joined("after the delta");
}

/// The offering toy, saying of every snapshot that it reorders the members.
struct Reordering;
struct Reorders(Offering);

impl ReplicaFactory for Reordering {
    type Replica = Reorders;
    fn open(&mut self, log: &str, self_id: &str, members: &[String]) -> Reorders {
        Reorders(OfferingFactory::default().open(log, self_id, members))
    }
}

impl ReplicaPort for Reorders {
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
    fn reorders_members(&self, _snapshot: &Opaque) -> bool {
        true
    }
}

#[test]
fn a_state_that_reorders_the_members_still_falls_back_to_a_delta_and_joins() {
    let mut net = joining_with(Reordering, vec![donor(GOOD, &["b1"])]);
    net.joiner.host_log(second()).expect("a fresh id");
    assert!(net.joiner.apply_op_to(&second(), json!("held")).success);
    net.joiner.transport_mut().out.clear();
    net.joiner.poll();
    net.carry();
    assert_eq!(
        read(&net.joiner, &log()),
        set(&[]),
        "the snapshot is turned away"
    );
    net.assert_not_joined("before the fallback's delta");
    net.carry();
    assert_eq!(
        net.delta_requests(GOOD, &log()),
        1,
        "the fallback's delta request"
    );
    assert_eq!(read(&net.joiner, &log()), set(&["b1"]));
    net.assert_joined("after the fallback's delta");
    assert_eq!(net.refusals(), 0);
}
