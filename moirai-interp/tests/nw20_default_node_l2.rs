//! NW.20, P1's L2 checks (vault `spec/items/NW.20.md`, section 2, P1): one
//! `model_node` process at a time, on loopback, from an environment with no
//! transport variable but the one a case names.
//!
//! - UNSET: `MOIRAI_TRANSPORT` unset, `LISTEN_PORT=0`, `PORTS_FILE`, no peers.
//!   The node reports its ports, answers `/api/health`, holds a LISTEN socket
//!   on its reported port (the kernel's tables), and a raw Zenoh session this
//!   test opens at that port sees its liveliness token
//!   `moirai/<session>/node/<REPLICA_ID>`. A node on TCP has no Zenoh session
//!   there, so it cannot pass.
//! - BOOTNODE: `MOIRAI_TRANSPORT` unset and `BOOTNODE_URL` set. The node
//!   exits non-zero by itself within 20 s, its output names
//!   `MOIRAI_TRANSPORT=tcp`, it writes no ports file and opens no Zenoh
//!   session (no `Zenoh transport in session` line).
//! - TCP: `MOIRAI_TRANSPORT=tcp`, with one peer in `PEERS`, a listener this
//!   test binds on loopback. TCP shown positively: the node dials it and its
//!   first bytes there are one line of JSON, a `Hello` naming the node (the
//!   TCP line wire; a Zenoh session would open with Zenoh's own handshake).
//!
//! ```text
//! cargo build -j 2 -p moirai-interp --features network --example model_node
//! cargo test -j 2 -p moirai-interp --features network --test nw20_default_node_l2 -- --test-threads=1 --nocapture
//! ```
#![cfg(feature = "network")]

mod nw16a;

use std::fs;
use std::io::{BufRead, BufReader};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

const LOG_ID: &str = "20202020202020202020202020202020";
/// Every variable that names or shapes a transport, removed from each node's
/// environment before a case adds its own.
const TRANSPORT_VARS: [&str; 11] = [
    "MOIRAI_TRANSPORT",
    "BOOTNODE_URL",
    "ZENOH_ROUTER",
    "ZENOH_MODE",
    "ZENOH_CONFIG",
    "ZENOH_SCOUTING",
    "ZENOH_REGION",
    "SESSION_ID",
    "PEERS",
    "PEERS_FILE",
    "ADVERTISE_ADDR",
];

struct Started {
    child: Child,
    log: PathBuf,
    ports: PathBuf,
}

impl Drop for Started {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn scratch(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("moirai-nw20-l2-{tag}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap_or_else(|e| panic!("NW20 HARNESS ERROR scratch: {e}"));
    dir
}

fn start(id: &str, dir: &Path, env: &[(&str, &str)]) -> Started {
    let binary = nw16a::node_binary().unwrap_or_else(|why| panic!("NW20 HARNESS ERROR {why}"));
    let log = dir.join(format!("{id}.log"));
    let ports = dir.join(format!("{id}.ports.json"));
    let out = fs::File::create(&log).unwrap_or_else(|e| panic!("NW20 HARNESS ERROR log: {e}"));
    let err = out.try_clone().unwrap_or_else(|e| panic!("NW20 HARNESS ERROR log: {e}"));
    let mut command = Command::new(binary);
    for var in TRANSPORT_VARS {
        command.env_remove(var);
    }
    let child = command
        .current_dir(dir)
        .env("REPLICA_ID", id)
        .env("LISTEN_PORT", "0")
        .env("HTTP_PORT", "0")
        .env("HTTP_BIND_ADDR", "127.0.0.1")
        .env("PORTS_FILE", &ports)
        .env("LOG_ID", LOG_ID)
        .env_remove("METAMODEL_PATH")
        .env_remove("METAMODEL_DIR")
        .env_remove("DASHBOARD_URL")
        .env_remove("GOV_GENESIS")
        .env_remove("GOV_OPS")
        .env_remove("MOIRAI_GOV_SEED")
        .env_remove("MOIRAI_GOV_SEED_FILE")
        .envs(env.iter().copied())
        .stdin(Stdio::null())
        .stdout(Stdio::from(out))
        .stderr(Stdio::from(err))
        .spawn()
        .unwrap_or_else(|e| panic!("NW20 HARNESS ERROR spawn: {e}"));
    Started { child, log, ports }
}

fn log_text(p: &Started) -> String {
    fs::read_to_string(&p.log).unwrap_or_default()
}

/// The node's reported ports, checked as its own; `Err` if it exits first or
/// never reports.
fn await_ports(p: &mut Started, id: &str) -> Result<(u16, u16), String> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(parsed) = nw16a::read_ports_file(&p.ports) {
            let r = parsed?;
            let http = r.http_port.unwrap_or(0);
            if r.replica_id != id || r.pid != p.child.id() || r.listen_port == 0 || http == 0 {
                return Err(format!("the ports file is not this node's: {r:?}"));
            }
            return Ok((r.listen_port, http));
        }
        if let Ok(Some(status)) = p.child.try_wait() {
            return Err(format!("exited with {status} before reporting: {}", log_text(p)));
        }
        if Instant::now() > deadline {
            return Err(format!("no ports file within 30 s: {}", log_text(p)));
        }
        thread::sleep(Duration::from_millis(50));
    }
}

fn health(http: u16) -> Result<Value, String> {
    let deadline = Instant::now() + Duration::from_secs(30);
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(3))
        .build()
        .map_err(|e| e.to_string())?;
    loop {
        if let Ok(resp) = client.get(format!("http://127.0.0.1:{http}/api/health")).send() {
            if resp.status().as_u16() == 200 {
                return resp.json::<Value>().map_err(|e| e.to_string());
            }
        }
        if Instant::now() > deadline {
            return Err("no /api/health 200 within 30 s".into());
        }
        thread::sleep(Duration::from_millis(100));
    }
}

/// Whether `pid` holds a LISTEN socket on `port`, in the kernel's tables.
fn listens(pid: u32, port: u16) -> bool {
    let held = nw16a::socket_inodes(pid);
    nw16a::listening_on(port)
        .iter()
        .any(|l| held.contains(&l.inode))
}

#[test]
fn nw20_l2_unset_a_node_runs_on_zenoh() {
    let dir = scratch("unset");
    let id = "nw20-unset";
    let mut p = start(id, &dir, &[]);
    let (listen, http) =
        await_ports(&mut p, id).unwrap_or_else(|why| panic!("NW20 L2 UNSET: {why}"));
    let h = health(http).unwrap_or_else(|why| panic!("NW20 L2 UNSET: {why}; {}", log_text(&p)));
    assert!(
        listens(p.child.id(), listen),
        "NW20 L2 UNSET: pid {} holds no LISTEN socket on its reported port {listen}",
        p.child.id()
    );
    let token = nw16a::token_at(listen, id, Duration::from_secs(30)).unwrap_or_else(|why| {
        panic!(
            "NW20 L2 UNSET WITNESS: with MOIRAI_TRANSPORT unset the node runs no Zenoh session at its port: {why}; health {h}; log:\n{}",
            log_text(&p)
        )
    });
    println!("NW20 L2 UNSET PASS port {listen} token {token} health {h}");
}

#[test]
fn nw20_l2_unset_with_a_bootnode_is_refused_naming_tcp() {
    let dir = scratch("bootnode");
    let id = "nw20-bootnode";
    let mut p = start(id, &dir, &[("BOOTNODE_URL", "http://127.0.0.1:9/")]);
    let deadline = Instant::now() + Duration::from_secs(20);
    let status = loop {
        if let Ok(Some(status)) = p.child.try_wait() {
            break Some(status);
        }
        if Instant::now() > deadline {
            break None;
        }
        thread::sleep(Duration::from_millis(50));
    };
    let text = log_text(&p);
    let ports = p.ports.exists();
    match status {
        None => panic!(
            "NW20 L2 BOOTNODE: with BOOTNODE_URL set and MOIRAI_TRANSPORT unset the node still runs after 20 s (ports file {ports}); log:\n{text}"
        ),
        Some(status) => {
            assert!(
                !status.success(),
                "NW20 L2 BOOTNODE: exited 0; log:\n{text}"
            );
            assert!(
                text.contains("MOIRAI_TRANSPORT=tcp"),
                "NW20 L2 BOOTNODE: the refusal names no MOIRAI_TRANSPORT=tcp; log:\n{text}"
            );
            assert!(
                !text.contains("Zenoh transport in session"),
                "NW20 L2 BOOTNODE: a Zenoh session opened before the refusal; log:\n{text}"
            );
            assert!(!ports, "NW20 L2 BOOTNODE: a ports file was written before the refusal");
            println!("NW20 L2 BOOTNODE PASS exit {status}");
        }
    }
}

#[test]
fn nw20_l2_explicit_tcp_speaks_newline_json() {
    let dir = scratch("tcp");
    let id = "nw20-tcp";
    let probe = TcpListener::bind("127.0.0.1:0")
        .unwrap_or_else(|e| panic!("NW20 HARNESS ERROR probe listener: {e}"));
    let at = probe
        .local_addr()
        .unwrap_or_else(|e| panic!("NW20 HARNESS ERROR probe address: {e}"))
        .port();
    let peers = format!("nw20-line-probe:127.0.0.1:{at}");
    let mut p = start(id, &dir, &[("MOIRAI_TRANSPORT", "tcp"), ("PEERS", peers.as_str())]);
    let (listen, http) =
        await_ports(&mut p, id).unwrap_or_else(|why| panic!("NW20 L2 TCP: {why}"));
    health(http).unwrap_or_else(|why| panic!("NW20 L2 TCP: {why}"));
    probe
        .set_nonblocking(true)
        .unwrap_or_else(|e| panic!("NW20 HARNESS ERROR nonblocking: {e}"));
    let deadline = Instant::now() + Duration::from_secs(15);
    let stream = loop {
        match probe.accept() {
            Ok((stream, _)) => break stream,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(e) => panic!("NW20 HARNESS ERROR accept: {e}"),
        }
        if Instant::now() > deadline {
            panic!("NW20 L2 TCP: the node never dialled its one peer within 15 s; log:\n{}", log_text(&p));
        }
        thread::sleep(Duration::from_millis(20));
    };
    stream
        .set_nonblocking(false)
        .unwrap_or_else(|e| panic!("NW20 HARNESS ERROR blocking: {e}"));
    stream
        .set_read_timeout(Some(Duration::from_secs(15)))
        .unwrap_or_else(|e| panic!("NW20 HARNESS ERROR timeout: {e}"));
    let mut line = String::new();
    BufReader::new(stream)
        .read_line(&mut line)
        .unwrap_or_else(|e| panic!("NW20 L2 TCP: no line from the node within 15 s: {e}; log:\n{}", log_text(&p)));
    let frame: Value = serde_json::from_str(line.trim_end()).unwrap_or_else(|e| {
        panic!("NW20 L2 TCP: the node's first bytes are not one JSON line: {e}: {line:?}")
    });
    assert_eq!(
        (frame["type"].clone(), frame["id"].clone()),
        (json!("Hello"), json!(id)),
        "NW20 L2 TCP: the node's first frame is {frame}"
    );
    println!("NW20 L2 TCP PASS listen port {listen}, dialled 127.0.0.1:{at} with {}", frame["type"]);
}
