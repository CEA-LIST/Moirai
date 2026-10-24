//! NW.20, P2's site of arm M2 (vault `spec/items/NW.20.md`, sections 2 and
//! 6): NW.16a's two P5a checks (`nw16a_peer_mode_l3.rs`, functions
//! `p5a_peers` and `p5a_fixed`, copied line for line below) run with
//! `MOIRAI_TRANSPORT` unset, and judged as on Zenoh. The one change in each
//! copy is the environment: `default_env` is NW.16a's `node_env` for Zenoh
//! with the `MOIRAI_TRANSPORT` entry taken out, and the test process must have
//! no `MOIRAI_TRANSPORT` of its own, so every node runs on the default.
//!
//! Why: `model_node` reads the transport twice, once in `main` to decide how
//! the replication port is bound and once in the library. A node whose own
//! read says TCP while the library says Zenoh binds a TCP listener before it
//! reports and then opens a Zenoh session over it; NW.18 found that only
//! these checks see that (its arm M1-literal). On the default they see it
//! when the default is the one flipped.
//!
//! ```text
//! nice -n 10 cargo build -j 2 -p moirai-interp --features network --example model_node
//! nice -n 10 cargo test -j 2 -p moirai-interp --features network --test nw20_default_p5a_l3 -- --test-threads=1
//! ```
#![cfg(feature = "network")]

mod nw16a;

use std::path::Path;
use std::time::{Duration, Instant};

use nw16a::{Cluster, Node, Transport, node_binary, node_env, scratch, the_listener, witness};

#[path = "nw16a/p5.rs"]
mod p5;

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::thread;

use nw16a::{Listening, Reported, listening_on, socket_inodes};

fn ok<T>(point: &str, transport: Transport, result: Result<T, String>) -> T {
    result.unwrap_or_else(|why| panic!("{point} on the default (judged as {transport:?}): {why}"))
}

/// NW.16a's environment for `transport`, without `MOIRAI_TRANSPORT`; refused
/// when the test process carries one, which every node would inherit.
fn default_env(transport: Transport, scratch: &Path) -> Vec<(String, String)> {
    if let Ok(v) = std::env::var("MOIRAI_TRANSPORT") {
        panic!("NW20 HARNESS ERROR: MOIRAI_TRANSPORT={v} is set in the test process; the default cannot be tested");
    }
    node_env(transport, scratch)
        .into_iter()
        .filter(|(k, _)| k != "MOIRAI_TRANSPORT")
        .collect()
}

/// P5a with the peers known at start: `a` on port 0 with `PEERS` empty, `b`
/// on port 0 with `PEERS` naming `a`, `c` on a fixed port (one the kernel
/// chose for the test) with `PEERS` naming `a` and `b`, each started once
/// the earlier ones reported, so each link is dialled by the later node.
/// Each node is held at the moment its `PORTS_FILE` appears and read there.
fn p5a_peers(transport: Transport) {
    let point = "P5a (PEERS)";
    let binary = ok(point, transport, node_binary());
    let scratch = ok(point, transport, scratch("p5a-peers"));
    let shim = ok(point, transport, p5::shim(&scratch));
    let env = default_env(transport, &scratch);
    let fixed = ok(point, transport, p5::kernel_chosen_port());
    let plan = [("a", 0u16), ("b", 0), ("c", fixed)];

    let mut started: Vec<p5::Started> = Vec::new();
    let mut at_report: Vec<(Reported, Listening)> = Vec::new();
    for (id, port) in plan {
        let peers = at_report
            .iter()
            .map(|(r, _)| format!("{}:127.0.0.1:{}", r.replica_id, r.listen_port))
            .collect::<Vec<_>>()
            .join(",");
        let device = p5::Device {
            hold: true,
            gap: false,
        };
        let mut node = ok(
            point,
            transport,
            p5::start(
                &binary,
                &scratch,
                &shim,
                id,
                transport,
                &env,
                port,
                p5::Peers::Env(peers),
                device,
            ),
        );
        let reported = ok(point, transport, node.await_held());
        let http = reported.http_port.expect("checked in await_ports");
        if port != 0 {
            assert_eq!(
                reported.listen_port, port,
                "{point} on {transport:?}: {id} was given LISTEN_PORT={port} and reported listen \
                 port {} in PORTS_FILE",
                reported.listen_port
            );
        }
        // The node stands still where its PORTS_FILE appeared.
        let listener = the_listener(reported.pid, reported.listen_port).unwrap_or_else(|why| {
            panic!(
                "{point} on {transport:?}: {id} reported listen port {} in PORTS_FILE and stands \
                 at its report, but {why}",
                reported.listen_port
            )
        });
        let held = p5::held_listen_ports(reported.pid);
        assert_eq!(
            held,
            BTreeSet::from([http, reported.listen_port]),
            "{point} on {transport:?}: at its report {id} holds LISTEN sockets on {held:?}, where \
             its HTTP port {http} and its reported port {} are the only ones it may hold",
            reported.listen_port
        );
        println!(
            "NW16A P5a {transport:?}: {id} (LISTEN_PORT={port}) reported {}, inode {} listening \
             there at the report; binds so far {:?}",
            reported.listen_port,
            listener.inode,
            node.binds().done
        );
        ok(point, transport, node.go());
        started.push(node);
        at_report.push((reported, listener));
    }

    let bind_logs: Vec<PathBuf> = started.iter().map(|s| s.bind_log.clone()).collect();
    let nodes: Vec<Node> = started
        .into_iter()
        .zip(&at_report)
        .map(|(s, (r, _))| s.into_node(r))
        .collect();
    let cluster = ok(
        point,
        transport,
        Cluster::from_nodes(transport, nodes, scratch, binary),
    );
    for index in 0..3 {
        ok(point, transport, cluster.await_health(index));
    }
    // Each node lists Connected every peer it was given. (A TCP node does
    // not list a peer that dialled it unannounced, so the earlier nodes are
    // not asked about the later ones.)
    for later in 1..3 {
        for earlier in 0..later {
            let peer = cluster.nodes[earlier].id.clone();
            let deadline = Instant::now() + nw16a::MESH_TIMEOUT;
            while cluster.status_of(later, &peer).as_deref() != Some("Connected")
                && Instant::now() < deadline
            {
                std::thread::sleep(nw16a::POLL);
            }
            assert_eq!(
                cluster.status_of(later, &peer).as_deref(),
                Some("Connected"),
                "{point} on {transport:?}: {} was given {peer} in PEERS and reads it {:?}",
                cluster.nodes[later].id,
                cluster.status_of(later, &peer)
            );
        }
    }

    for (index, node) in cluster.nodes.iter().enumerate() {
        let (reported, at) = &at_report[index];
        let http = reported.http_port.expect("checked in await_ports");
        let binds = p5::Binds::read(&bind_logs[index]);
        println!(
            "NW16A P5a {transport:?}: {} runs; binds {:?}",
            node.id, binds.done
        );
        let now = the_listener(node.pid, node.listen).unwrap_or_else(|why| {
            panic!(
                "{point} on {transport:?}: {} runs, but on the port it reported, {}, {why}",
                node.id, node.listen
            )
        });
        assert_eq!(
            now.inode, at.inode,
            "{point} on {transport:?}: {} reported port {} while socket inode {} listened there; \
             it runs with inode {} listening there instead, so the port was bound, freed and \
             bound again after the report",
            node.id, node.listen, at.inode, now.inode
        );
        assert_eq!(
            now.local, "00000000",
            "{point} on {transport:?}: {} listens on {} (hex), not on 0.0.0.0",
            node.id, now.local
        );
        let of_port = binds.of(node.listen);
        assert_eq!(
            of_port.len(),
            1,
            "{point} on {transport:?}: {} bound its reported port {} {} times ({of_port:?}); \
             the one socket it binds there is the one it runs on",
            node.id,
            node.listen,
            of_port.len()
        );
        assert_eq!(
            binds.ports(),
            BTreeSet::from([http, node.listen]),
            "{point} on {transport:?}: {} bound TCP sockets on {:?}; its HTTP port {http} and its \
             replication port {} are the only ones it may bind",
            node.id,
            binds.ports(),
            node.listen
        );
        let held = p5::held_listen_ports(node.pid);
        assert_eq!(
            held,
            BTreeSet::from([http, node.listen]),
            "{point} on {transport:?}: {} holds LISTEN sockets on {held:?}, where its HTTP port \
             {http} and its reported port {} are the only ones it may hold",
            node.id,
            node.listen
        );
        // Each link was dialled by the later node, from its PEERS.
        for earlier in &cluster.nodes[..index] {
            assert!(
                p5::dialed(node.pid, earlier.listen),
                "{point} on {transport:?}: {} was given {} in PEERS and holds no connection it \
                 dialled to {}'s port {}",
                node.id,
                earlier.id,
                earlier.id,
                earlier.listen
            );
        }
        if transport == Transport::Zenoh {
            ok(point, transport, witness(node));
        }
    }
}

/// P5a with a fixed `LISTEN_PORT` and `PEERS_FILE`: `x` and `y`, each given
/// a port the kernel chose for the test, report it, are held at the report
/// and then watched for [`p5::BEFORE_PEERS`] before they are told each
/// other. Under Zenoh nothing of theirs may listen on, or bind, that port
/// until their session opens, after `PEERS_FILE`; under TCP the listener is
/// bound before the report and kept, as at d28b6d7.
fn p5a_fixed(transport: Transport) {
    let point = "P5a (fixed LISTEN_PORT, PEERS_FILE)";
    let binary = ok(point, transport, node_binary());
    let scratch = ok(point, transport, scratch("p5a-fixed"));
    let shim = ok(point, transport, p5::shim(&scratch));
    let env = default_env(transport, &scratch);
    let ids = ["x", "y"];
    let first = ok(point, transport, p5::kernel_chosen_port());
    let mut second = ok(point, transport, p5::kernel_chosen_port());
    while second == first {
        second = ok(point, transport, p5::kernel_chosen_port());
    }
    let ports = [first, second];

    let mut started: Vec<p5::Started> = Vec::new();
    let mut reports: Vec<Reported> = Vec::new();
    let mut tcp_inodes: Vec<Option<u64>> = Vec::new();
    for (id, port) in ids.into_iter().zip(ports) {
        let device = p5::Device {
            hold: true,
            gap: false,
        };
        let mut node = ok(
            point,
            transport,
            p5::start(
                &binary,
                &scratch,
                &shim,
                id,
                transport,
                &env,
                port,
                p5::Peers::File,
                device,
            ),
        );
        let reported = ok(point, transport, node.await_held());
        let http = reported.http_port.expect("checked in await_ports");
        assert_eq!(
            reported.listen_port, port,
            "{point} on {transport:?}: {id} was given LISTEN_PORT={port} and reported listen port \
             {} in PORTS_FILE",
            reported.listen_port
        );
        println!(
            "NW16A P5a {transport:?}: {id} (LISTEN_PORT={port}, PEERS_FILE) at its report: \
             listening on the port {:?}, binds {:?}",
            listening_on(port),
            node.binds().done
        );
        match transport {
            Transport::Zenoh => {
                let mine = socket_inodes(reported.pid);
                let on_port = listening_on(port);
                assert!(
                    !on_port.iter().any(|l| mine.contains(&l.inode)),
                    "{point} on Zenoh: {id} reported its configured port {port} and, standing at \
                     its report before it was told its peers, already holds a socket listening \
                     there ({on_port:?}): it bound the port before its session could open"
                );
                assert!(
                    on_port.is_empty(),
                    "set-up: another process listens on {port}, the port the test chose for {id}: \
                     {on_port:?}"
                );
                let binds = node.binds();
                assert!(
                    binds.of(port).is_empty(),
                    "{point} on Zenoh: {id} bound its configured port {port} before it was told \
                     its peers (binds {:?}), so before its session could open",
                    binds.done
                );
                let held = p5::held_listen_ports(reported.pid);
                assert_eq!(
                    held,
                    BTreeSet::from([http]),
                    "{point} on Zenoh: at its report {id} holds LISTEN sockets on {held:?}, where \
                     its HTTP port {http} is the only one it may hold before its session opens"
                );
                tcp_inodes.push(None);
            }
            Transport::Tcp => {
                let listener = the_listener(reported.pid, port).unwrap_or_else(|why| {
                    panic!(
                        "{point} on Tcp: {id} reported its configured port {port}, where its \
                         listener is bound before the report as at d28b6d7, but {why}"
                    )
                });
                tcp_inodes.push(Some(listener.inode));
            }
        }
        ok(point, transport, node.go());
        started.push(node);
        reports.push(reported);
    }

    // Before PEERS_FILE: still nothing on the port under Zenoh, the same
    // listener under TCP.
    let until = Instant::now() + p5::BEFORE_PEERS;
    while Instant::now() < until {
        for (index, reported) in reports.iter().enumerate() {
            let port = reported.listen_port;
            match tcp_inodes[index] {
                None => {
                    let mine = socket_inodes(reported.pid);
                    let on_port = listening_on(port);
                    assert!(
                        !on_port.iter().any(|l| mine.contains(&l.inode)),
                        "{point} on Zenoh: {} listens on its configured port {port} \
                         ({on_port:?}) after its report and before it was told its peers, so \
                         before its session could open",
                        ids[index]
                    );
                }
                Some(inode) => {
                    let now = the_listener(reported.pid, port).map(|l| l.inode);
                    assert_eq!(
                        now,
                        Ok(inode),
                        "{point} on Tcp: {}'s listener on {port} changed before PEERS_FILE",
                        ids[index]
                    );
                }
            }
        }
        thread::sleep(Duration::from_millis(10));
    }
    if transport == Transport::Zenoh {
        for (index, node) in started.iter().enumerate() {
            let binds = node.binds();
            assert!(
                binds.of(ports[index]).is_empty(),
                "{point} on Zenoh: {} bound its configured port {} before it was told its peers \
                 (binds {:?})",
                ids[index],
                ports[index],
                binds.done
            );
        }
    }

    // Now the peers: x is told y, y is told x.
    let watches: Vec<p5::PortWatch> = ports.iter().map(|&p| p5::PortWatch::start(p)).collect();
    for (index, node) in started.iter().enumerate() {
        let other = 1 - index;
        ok(
            point,
            transport,
            node.pending().tell_peers(&[(ids[other], ports[other])]),
        );
    }
    let bind_logs: Vec<PathBuf> = started.iter().map(|s| s.bind_log.clone()).collect();
    let nodes: Vec<Node> = started
        .into_iter()
        .zip(&reports)
        .map(|(s, r)| s.into_node(r))
        .collect();
    let cluster = ok(
        point,
        transport,
        Cluster::from_nodes(transport, nodes, scratch, binary),
    );
    for index in 0..2 {
        ok(point, transport, cluster.await_health(index));
    }
    ok(point, transport, cluster.await_mesh(&[0, 1]));
    let seen: Vec<BTreeSet<u64>> = watches.into_iter().map(p5::PortWatch::finish).collect();

    for (index, node) in cluster.nodes.iter().enumerate() {
        let http = reports[index].http_port.expect("checked in await_ports");
        let binds = p5::Binds::read(&bind_logs[index]);
        println!(
            "NW16A P5a {transport:?}: {} runs; binds {:?}; inodes seen listening on {} since \
             PEERS_FILE {:?}",
            node.id, binds.done, node.listen, seen[index]
        );
        let now = the_listener(node.pid, node.listen).unwrap_or_else(|why| {
            panic!(
                "{point} on {transport:?}: {} runs, but on its configured port {}, {why}",
                node.id, node.listen
            )
        });
        if let Some(inode) = tcp_inodes[index] {
            assert_eq!(
                now.inode, inode,
                "{point} on Tcp: {}'s listener on {} was inode {inode} at the report and is {} \
                 now",
                node.id, node.listen, now.inode
            );
        }
        assert_eq!(
            seen[index],
            BTreeSet::from([now.inode]),
            "{point} on {transport:?}: between PEERS_FILE and the mesh, sockets {:?} listened on \
             {}'s port {}; the one it runs on, inode {}, must be the only one",
            seen[index],
            node.id,
            node.listen,
            now.inode
        );
        assert_eq!(
            now.local, "00000000",
            "{point} on {transport:?}: {} listens on {} (hex), not on 0.0.0.0",
            node.id, now.local
        );
        let of_port = binds.of(node.listen);
        assert_eq!(
            of_port.len(),
            1,
            "{point} on {transport:?}: {} bound its configured port {} {} times ({of_port:?})",
            node.id,
            node.listen,
            of_port.len()
        );
        assert_eq!(
            binds.ports(),
            BTreeSet::from([http, node.listen]),
            "{point} on {transport:?}: {} bound TCP sockets on {:?}; its HTTP port {http} and its \
             replication port {} are the only ones it may bind",
            node.id,
            binds.ports(),
            node.listen
        );
        let held = p5::held_listen_ports(node.pid);
        assert_eq!(
            held,
            BTreeSet::from([http, node.listen]),
            "{point} on {transport:?}: {} holds LISTEN sockets on {held:?}, where its HTTP port \
             {http} and its configured port {} are the only ones it may hold",
            node.id,
            node.listen
        );
        if transport == Transport::Zenoh {
            ok(point, transport, witness(node));
        }
    }
}

#[test]
fn nw20_p5a_with_peers_known_at_start_the_reported_socket_is_the_one_the_node_runs_on_default() {
    p5a_peers(Transport::Zenoh);
}

#[test]
fn nw20_p5a_with_a_fixed_port_and_peers_file_nothing_is_bound_before_the_session_default() {
    p5a_fixed(Transport::Zenoh);
}
