//! NW.30 (vault `spec/items/NW.30.md`): under `MOIRAI_TRANSPORT=zenoh`, a
//! `model_node` started with `LISTEN_PORT=0`, `HTTP_PORT=0`, `PORTS_FILE` and a
//! `PEERS_FILE` written only later holds the replication port it reports from
//! the report until it exits, and still meshes with the peers that file names.
//!
//! Two nodes, `a` and `b`, are started by NW.16a's step-by-step launcher
//! (`nw16a/mod.rs`, `spawn`). Ground truth is outside the code under test:
//! the kernel's tables (`/proc/net/tcp*` against `/proc/<pid>/fd`) and binds
//! this test process makes itself.
//!
//! - H: at the report, for 3 s before `PEERS_FILE` is written, every 1 ms from
//!   that write until both nodes read each other `Connected`, and after the
//!   exchange below, a bind of the reported port by this process on
//!   127.0.0.1 and on 0.0.0.0 is refused as address in use; the one LISTEN
//!   socket on the reported port at the report is the one LISTEN socket on it
//!   once the nodes have meshed and exchanged (same inode: never released and
//!   bound again), and each node holds LISTEN sockets on its two reported
//!   ports only.
//! - P: once their `PEERS_FILE`s name each other, `a` and `b` read each other
//!   `Connected`, each is witnessed on Zenoh at its reported port, and one
//!   class written on `a` and one on `b` reach both.
//!
//! ```text
//! nice -n 10 cargo build -j 2 -p moirai-interp --features network --example model_node
//! MOIRAI_E2E_INTERP_NODE_BIN=<target>/debug/examples/model_node \
//!     nice -n 10 cargo test -j 2 -p moirai-interp --features network \
//!     --test nw30_zenoh_port0_held_l3 -- --test-threads=1
//! ```
#![cfg(feature = "network")]

mod nw16a;

#[path = "nw16a/p5.rs"]
mod p5;

use std::collections::BTreeSet;
use std::io::ErrorKind;
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use nw16a::{
    Cluster, Transport, guard_scouting, node_binary, node_env, scratch, set, spawn, the_listener,
    witness,
};

/// How long the nodes are watched after their report, before they are told
/// their peers.
const BEFORE_PEERS: Duration = Duration::from_secs(3);

/// A bind of `port` by this process, on 127.0.0.1 and on 0.0.0.0, each of
/// which must be refused as address in use.
fn taken_by_another(port: u16) -> Result<(), String> {
    for addr in ["127.0.0.1", "0.0.0.0"] {
        match TcpListener::bind((addr, port)) {
            Err(e) if e.kind() == ErrorKind::AddrInUse => {}
            Err(e) => {
                return Err(format!(
                    "binding {addr}:{port} failed with {e}, not address in use"
                ));
            }
            Ok(_) => {
                return Err(format!(
                    "another process bound {addr}:{port}, the port the node reported: the node \
                     did not hold it"
                ));
            }
        }
    }
    Ok(())
}

fn ok<T>(when: &str, result: Result<T, String>) -> T {
    result.unwrap_or_else(|why| panic!("NW30 {when}: {why}"))
}

#[test]
fn h_p_a_port_0_node_with_a_peers_file_holds_its_reported_port_and_meshes_zenoh() {
    ok("set-up", guard_scouting(&[]));
    let binary = ok("set-up", node_binary());
    let scratch = ok("set-up", scratch("nw30"));
    let env = node_env(Transport::Zenoh, &scratch);
    let mut a = ok(
        "start",
        spawn(&binary, &scratch, "a", Transport::Zenoh, &env),
    );
    let mut b = ok(
        "start",
        spawn(&binary, &scratch, "b", Transport::Zenoh, &env),
    );
    let ra = ok("report", a.await_ports());
    let rb = ok("report", b.await_ports());
    let reports = [&ra, &rb];

    // H at the report, and for BEFORE_PEERS after it, with no PEERS_FILE.
    let at_report: Vec<u64> = reports
        .iter()
        .map(|r| ok("at the report", the_listener(r.pid, r.listen_port)).inode)
        .collect();
    let until = Instant::now() + BEFORE_PEERS;
    while Instant::now() < until {
        for r in reports {
            ok("before PEERS_FILE", taken_by_another(r.listen_port));
        }
        thread::sleep(Duration::from_millis(1));
    }

    // H from the PEERS_FILE write until the mesh: a thread binds every 1 ms.
    let stop = Arc::new(AtomicBool::new(false));
    let prober = {
        let stop = Arc::clone(&stop);
        let ports = [ra.listen_port, rb.listen_port];
        thread::spawn(move || -> Result<u64, String> {
            let mut tries = 0;
            while !stop.load(Ordering::Relaxed) {
                for port in ports {
                    taken_by_another(port)?;
                }
                tries += 1;
                thread::sleep(Duration::from_millis(1));
            }
            Ok(tries)
        })
    };
    ok("PEERS_FILE", a.tell_peers(&[("b", rb.listen_port)]));
    ok("PEERS_FILE", b.tell_peers(&[("a", ra.listen_port)]));
    let nodes = vec![a.into_node(&ra), b.into_node(&rb)];
    let cluster = ok(
        "cluster",
        Cluster::from_nodes(Transport::Zenoh, nodes, scratch, binary),
    );
    let meshed = (|| {
        cluster.await_health(0)?;
        cluster.await_health(1)?;
        cluster.await_mesh(&[0, 1])
    })();
    stop.store(true, Ordering::Relaxed);
    let tries = prober.join().expect("the bind prober does not panic");
    let tries = ok("between PEERS_FILE and the mesh", tries);
    ok("P, the mesh", meshed);
    println!("NW30: {tries} bind rounds between PEERS_FILE and the mesh, all refused");
    for node in &cluster.nodes {
        ok("P, the Zenoh witness", witness(node));
    }

    // P: one update each way.
    let model = ok("P", cluster.create_model(0));
    ok("P", cluster.join_model(1, &model));
    ok("P", cluster.await_table(1, &model));
    ok("P", cluster.write_class(0, &model, "a1"));
    ok("P", cluster.write_class(1, &model, "b1"));
    for node in [0, 1] {
        ok("P", cluster.await_names(node, &model, &set(&["a1", "b1"])));
    }

    // H after the mesh and the exchange: the socket of the report, still.
    for (index, r) in reports.iter().enumerate() {
        ok("after the exchange", taken_by_another(r.listen_port));
        let now = ok("after the exchange", the_listener(r.pid, r.listen_port));
        assert_eq!(
            now.inode, at_report[index],
            "NW30 H: {} reported replication port {}, held by socket inode {} at the report, \
             and the socket listening there once it meshed is inode {}: the node released the \
             port and bound it again",
            r.replica_id, r.listen_port, at_report[index], now.inode
        );
        let http = r.http_port.expect("checked in await_ports");
        let held = p5::held_listen_ports(r.pid);
        assert_eq!(
            held,
            BTreeSet::from([http, r.listen_port]),
            "NW30 H: {} holds LISTEN sockets on {held:?}, not on its reported ports only",
            r.replica_id
        );
    }
}
