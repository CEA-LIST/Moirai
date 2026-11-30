//! NW.34 oracle, in process (vault spec/items/NW.34.md). Nodes are built as
//! moirai_netstack_start::run builds a TCP node given BOOTNODE_URL and no PEERS
//! (start_tcp: read_peers gives the members [self] and no address), and
//! discovery is what run's loop does with a roster: add_peer for every peer
//! it names, then connect (moirai-netstack-start/src/lib.rs, the
//! latest_roster branch). Upstream add-wins replicas through
//! moirai-netstack-crdt, DirectTransport on 127.0.0.1:0, every wait 30 s.
//!
//! NW.34 measured the discovery-only member set unsafe under churn (q2, q3).
//! NW.35 re-ruled both discovery arms (Cam, 2026-11-30, vault
//! spec/items/NW.35.md): a node started with BOOTNODE_URL and no PEERS now
//! refuses local writes until it has joined, so a fresh member is served by
//! state transfer, and a member cannot write before it joins. Each has a
//! control beside it, the same schedule with the full member set, which must
//! pass. Run under nodes.lock (tests/nw34/gate.sh).

use std::net::TcpListener;
use std::time::{Duration, Instant};

use moirai_netstack::{LogId, ReplicaFactory, ReplicaPort};
use moirai_netstack_crdt::{Factory, awset};
use moirai_netstack_node::Node;
use moirai_netstack_transport::HashMap;
use moirai_netstack_transport::direct_transport::DirectTransport;
use moirai_netstack_transport::transport::CrdtTransport;
use serde_json::{Value, json};

type Up = Node<Factory<awset::Log>, DirectTransport>;

const WAIT: Duration = Duration::from_secs(30);
const IDS: [&str; 3] = ["a", "b", "c"];
const LOG: &str = "00000000000000000000000000003400";
const DISCOVERY_ONLY: Option<&[&str]> = None;
const FULL: Option<&[&str]> = Some(&IDS);

fn log() -> LogId {
    LogId::parse(LOG).expect("a log id")
}

fn add(s: &str) -> Value {
    json!({ "Add": s })
}

/// a, b and c, none dialled; `members` None is the discovery-only set
/// ([self], as read_peers answers with no PEERS), Some the given one.
fn open(members: Option<&[&str]>) -> (Vec<Up>, Vec<String>) {
    IDS.iter()
        .map(|id| {
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind 127.0.0.1:0");
            let addr = listener.local_addr().expect("addr").to_string();
            let transport =
                DirectTransport::with_listener(id.to_string(), listener, HashMap::default())
                    .expect("DirectTransport::with_listener");
            let members = members.unwrap_or(std::slice::from_ref(id));
            let node = Node::new(awset::factory(), id.to_string(), members, transport, log());
            (node, addr)
        })
        .unzip()
}

/// A roster naming `who` reaches each of `who`: run's add_peer then connect.
fn discover(nodes: &mut [Up], addrs: &[String], who: &[usize]) {
    for &i in who {
        for &j in who.iter().filter(|j| **j != i) {
            nodes[i]
                .transport_mut()
                .add_peer(IDS[j].to_string(), addrs[j].clone());
        }
        nodes[i].connect();
    }
}

fn read(node: &Up) -> Value {
    node.hosted(&log()).expect("hosted").read_state()
}

fn op(node: &mut Up, s: &str) {
    let r = node.apply_op(add(s));
    assert!(r.success, "{s}: {}", r.message);
}

/// Poll every node until `who` all read `want` or WAIT passes.
fn converge(nodes: &mut [Up], who: &[usize], want: &[&str]) -> Result<(), String> {
    let want = json!(want);
    let deadline = Instant::now() + WAIT;
    loop {
        for node in nodes.iter_mut() {
            node.poll();
        }
        if who.iter().all(|&i| read(&nodes[i]) == want) {
            return Ok(());
        }
        if Instant::now() > deadline {
            let views: Vec<String> = who
                .iter()
                .map(|&i| format!("{} {}", IDS[i], read(&nodes[i])))
                .collect();
            return Err(format!(
                "want {want} on every node, after {WAIT:?}: {}",
                views.join(", ")
            ));
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn refs(v: &[String]) -> Vec<&str> {
    v.iter().map(String::as_str).collect()
}

fn settle(nodes: &mut [Up]) {
    let until = Instant::now() + Duration::from_millis(400);
    while Instant::now() < until {
        for node in nodes.iter_mut() {
            node.poll();
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

// ---- question 2 at the port: what a replica still answers a fresh frontier with

/// The events `replica` answers a member that has delivered nothing with.
fn retained(replica: &mut impl ReplicaPort) -> usize {
    let fresh = awset::factory().open(LOG, "c", &["c".to_string()]);
    let answer = replica
        .ops_since(fresh.frontier())
        .expect("ops_since answers");
    answer["events"].as_array().map_or(0, Vec::len)
}

/// a writes one op and hears of nobody; b writes after delivering it. Returns
/// (a's members, a's retained after a1, then a's and b's after the exchange).
fn port_schedule(members: Option<&[&str]>) -> (Vec<String>, usize, usize, usize) {
    let open = |id: &str| {
        let ids: Vec<String> = members
            .map(|m| m.iter().map(|s| s.to_string()).collect())
            .unwrap_or_else(|| vec![id.to_string()]);
        awset::factory().open(LOG, id, &ids)
    };
    // Asking interns the asker, so each count is taken on a replica asked once.
    let a_alone = {
        let mut a = open("a");
        a.submit(add("a1")).expect("a1");
        retained(&mut a)
    };
    let (mut a, mut b) = (open("a"), open("b"));
    let a1 = a.submit(add("a1")).expect("a1");
    b.apply_remote("a", a1).expect("b takes a1");
    let b1 = b.submit(add("b1")).expect("b1");
    a.apply_remote("b", b1).expect("a takes b1");
    let members = a.members();
    (members, a_alone, retained(&mut a), retained(&mut b))
}

/// Question 2, re-ruled by NW.35: no open-membership fix keeps what an
/// undiscovered member lacks (a retains 0 of a1, b1 for a fresh c), so the
/// arm asks instead that a fresh c is served by state transfer and converges:
/// after the exchange of port_schedule, c adopts a's transfer and reads a1,
/// b1; its c1 reaches a and b; all three read a1, b1, c1.
#[test]
fn nw34_q2_discovery_only_retains_what_an_undiscovered_member_lacks() {
    let (members, a_alone, a_n, b_n) = port_schedule(DISCOVERY_ONLY);
    eprintln!(
        "NW34 FACT q2 discovery_only members(a)={members:?} retained a_alone={a_alone} a={a_n} b={b_n}"
    );
    let open = |id: &str| awset::factory().open(LOG, id, &[id.to_string()]);
    let (mut a, mut b, mut c) = (open("a"), open("b"), open("c"));
    let a1 = a.submit(add("a1")).expect("a1");
    b.apply_remote("a", a1).expect("b takes a1");
    let b1 = b.submit(add("b1")).expect("b1");
    a.apply_remote("b", b1).expect("a takes b1");
    let (snapshot, payload) = a
        .state_transfer("c")
        .expect("a offers a state transfer")
        .expect("a serves a fresh c");
    c.adopt_transfer("a", snapshot, payload)
        .expect("c adopts a's transfer");
    assert_eq!(c.read_state(), json!(["a1", "b1"]), "c after the transfer");
    let c1 = c.submit(add("c1")).expect("c1");
    a.apply_remote("c", c1.clone()).expect("a takes c1");
    b.apply_remote("c", c1).expect("b takes c1");
    for (id, r) in [("a", &a), ("b", &b), ("c", &c)] {
        assert_eq!(r.read_state(), json!(["a1", "b1", "c1"]), "{id}");
    }
}

/// Control for the test above: the full member set from the start.
#[test]
fn nw34_q2_control_full_members_retain_what_c_lacks() {
    let (members, a_alone, a, b) = port_schedule(FULL);
    eprintln!(
        "NW34 FACT q2 full_members members(a)={members:?} retained a_alone={a_alone} a={a} b={b}"
    );
    assert_eq!((a_alone, a, b), (1, 2, 2), "retained for c (a alone, a, b)");
}

// ---- question 3: a late joiner with history converges

/// a and b are discovered and write a1, b1; c, not yet discovered, writes c1
/// (offline, or before its first roster); then a roster names all three.
fn late_joiner_with_history(members: Option<&[&str]>) -> Result<(), String> {
    let (mut nodes, addrs) = open(members);
    discover(&mut nodes, &addrs, &[0, 1]);
    op(&mut nodes[0], "a1");
    converge(&mut nodes, &[0, 1], &["a1"])?;
    op(&mut nodes[1], "b1");
    converge(&mut nodes, &[0, 1], &["a1", "b1"])?;
    op(&mut nodes[2], "c1");
    discover(&mut nodes, &addrs, &[0, 1, 2]);
    converge(&mut nodes, &[0, 1, 2], &["a1", "b1", "c1"])
}

/// Re-ruled by NW.35: under join before write c cannot write before it has
/// joined, so its history starts after the join. A node built by Node::new has
/// no join gate (run adds it), so here the schedule holds c1 until c serves
/// what a and b hold; the refusal of c's earlier write is NW.35's end-to-end
/// check through run (tests/nw35/e2e.rs, offline_write_refused).
#[test]
fn nw34_q3_discovery_only_late_joiner_with_history_converges() {
    let (mut nodes, addrs) = open(DISCOVERY_ONLY);
    discover(&mut nodes, &addrs, &[0, 1]);
    op(&mut nodes[0], "a1");
    converge(&mut nodes, &[0, 1], &["a1"]).unwrap();
    op(&mut nodes[1], "b1");
    converge(&mut nodes, &[0, 1], &["a1", "b1"]).unwrap();
    discover(&mut nodes, &addrs, &[0, 1, 2]);
    converge(&mut nodes, &[0, 1, 2], &["a1", "b1"]).unwrap();
    op(&mut nodes[2], "c1");
    converge(&mut nodes, &[0, 1, 2], &["a1", "b1", "c1"]).unwrap();
}

#[test]
fn nw34_q3_control_full_members_late_joiner_with_history_converges() {
    late_joiner_with_history(FULL).unwrap();
}

// ---- reference schedules, discovery-only, expected to hold

/// All online: one roster names all three, each writes, all converge.
#[test]
fn nw34_ref_all_online_converge() {
    let (mut nodes, addrs) = open(DISCOVERY_ONLY);
    discover(&mut nodes, &addrs, &[0, 1, 2]);
    settle(&mut nodes);
    for (i, s) in ["a1", "b1", "c1"].iter().enumerate() {
        op(&mut nodes[i], s);
    }
    converge(&mut nodes, &[0, 1, 2], &["a1", "b1", "c1"]).unwrap();
}

/// A fresh late joiner: a and b write; c, which holds nothing, is discovered
/// afterwards and catches up by state transfer; then its own op reaches them.
#[test]
fn nw34_ref_fresh_late_joiner_converges() {
    let (mut nodes, addrs) = open(DISCOVERY_ONLY);
    discover(&mut nodes, &addrs, &[0, 1]);
    op(&mut nodes[0], "a1");
    op(&mut nodes[1], "b1");
    converge(&mut nodes, &[0, 1], &["a1", "b1"]).unwrap();
    discover(&mut nodes, &addrs, &[0, 1, 2]);
    converge(&mut nodes, &[0, 1, 2], &["a1", "b1"]).unwrap();
    op(&mut nodes[2], "c1");
    converge(&mut nodes, &[0, 1, 2], &["a1", "b1", "c1"]).unwrap();
}

/// A paused member that wrote before the pause: all three converge on a1, b1,
/// c1; c and the others pause each other; each writes; all resume; all
/// converge. Twice, so c also returns to ops written while it was away
/// (repeated disconnects).
#[test]
fn nw34_ref_paused_member_converges_on_return() {
    let (mut nodes, addrs) = open(DISCOVERY_ONLY);
    discover(&mut nodes, &addrs, &[0, 1, 2]);
    settle(&mut nodes);
    let mut want: Vec<String> = ["a1", "b1", "c1"].map(String::from).to_vec();
    for (i, s) in want.iter().enumerate() {
        op(&mut nodes[i], s);
    }
    converge(&mut nodes, &[0, 1, 2], &refs(&want)).unwrap();
    for round in ["2", "3"] {
        for (who, peer) in [(0, "c"), (1, "c"), (2, "a"), (2, "b")] {
            let r = nodes[who].pause_peer(peer);
            assert!(r.success, "pause: {}", r.message);
        }
        let ops: Vec<String> = IDS.iter().map(|id| format!("{id}{round}")).collect();
        for (i, s) in ops.iter().enumerate() {
            op(&mut nodes[i], s);
        }
        settle(&mut nodes);
        for (who, peer) in [(0, "c"), (1, "c"), (2, "a"), (2, "b")] {
            let r = nodes[who].resume_peer(peer);
            assert!(r.success, "resume: {}", r.message);
        }
        want.extend(ops);
        want.sort();
        converge(&mut nodes, &[0, 1, 2], &refs(&want))
            .unwrap_or_else(|e| panic!("round {round}: {e}"));
    }
}
