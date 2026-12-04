//! NW.18, the start inventory's witness for test binaries run unchanged on
//! Zenoh (vault `spec/items/NW.18.md`, section 5.5): not a test, a program,
//! run by `tests/nw18/matrix.sh` beside DT.14's `dt14_governed_nodes_l3`
//! (its GOV and UNGOV cases) under `MOIRAI_TRANSPORT=zenoh`.
//!
//! ```text
//! <this test binary> --ignored --exact watch
//! ```
//!
//! with `NW18_WATCH_DIR` (the scratch directory the scenarios start their
//! processes in), `NW18_WATCH_OUT` and `NW18_WATCH_STOP`. Every 100 ms it
//! looks for new `*.ports.json` files under the directory: each one is a
//! started process, `model_node` or the stranger DT.14 starts as a child of
//! its own binary (`dt14_common.rs:714-728@08b6791`), which no wrapper sees.
//! For each it reads the pid and the ports the process reported, then the
//! process's own environment (`/proc/<pid>/environ`), and computes the
//! principal the process must run under independently of it: the key of
//! `MOIRAI_GOV_SEED` (a phrase) or of `DT14_STRANGER_PHRASE` when a genesis
//! is configured, `REPLICA_ID` otherwise (a governed node's principal
//! replaces its `REPLICA_ID`, `model_node.rs:563-570@08b6791`). It then
//! witnesses the process on Zenoh under that principal: a peer by its token
//! at the port it reported, a client by its tokens on its router
//! (`nw18z::witness_peer`, `nw18z::witness_client`), and writes one line per
//! process. Without the variables the test does nothing.
//!
//! DT.171: re-pointed to the model store's node (GV.09, GV.12): a process is
//! governed when `MOIRAI_GOVERNANCE` is `signed` (D: `GOV_GENESIS` set), and a
//! signed node's `REPLICA_ID` must already be its key's id, which this watcher
//! computes from `MOIRAI_GOV_SEED` without reading the id. DT.171's gate runs it
//! beside the Zenoh rows of the NW.18 matrix (tests/dt171/gate.sh, q_group).
#![cfg(feature = "network")]

mod nw16a;
mod nw16b;
mod nw18;
mod nw18z;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use moirai_governance::ReplicaKeypair;
use serde_json::Value;

fn ports_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            ports_files(&path, out);
        } else if path
            .file_name()
            .and_then(|n| n.to_str())
            // DT.171: a Zenoh router of the scenarios reports its ports as
            // `router.<n>.ports.json`; it is no node, so it has no principal.
            .is_some_and(|n| n.ends_with(".ports.json") && !n.starts_with("router."))
        {
            out.push(path);
        }
    }
}

fn environ(pid: u32) -> BTreeMap<String, String> {
    let raw = fs::read(format!("/proc/{pid}/environ")).unwrap_or_default();
    raw.split(|b| *b == 0)
        .filter_map(|kv| {
            let text = String::from_utf8_lossy(kv);
            let (k, v) = text.split_once('=')?;
            Some((k.to_owned(), v.to_owned()))
        })
        .collect()
}

fn set(env: &BTreeMap<String, String>, name: &str) -> Option<String> {
    env.get(name).filter(|v| !v.trim().is_empty()).cloned()
}

/// The principal the process must run under, from its own configuration.
fn expected(env: &BTreeMap<String, String>) -> (String, &'static str) {
    let governed = set(env, "MOIRAI_GOVERNANCE").as_deref() == Some("signed");
    if governed {
        if let Some(phrase) = set(env, "MOIRAI_GOV_SEED") {
            return (
                ReplicaKeypair::from_phrase(&phrase).public().display_id(),
                "MOIRAI_GOV_SEED",
            );
        }
        if let Some(phrase) = set(env, "DT14_STRANGER_PHRASE") {
            return (
                ReplicaKeypair::from_phrase(&phrase).public().display_id(),
                "DT14_STRANGER_PHRASE",
            );
        }
    }
    (set(env, "REPLICA_ID").unwrap_or_default(), "REPLICA_ID")
}

fn witness_one(path: &Path) -> String {
    let deadline = Instant::now() + Duration::from_secs(30);
    let report: Value = loop {
        if let Some(v) = fs::read_to_string(path)
            .ok()
            .and_then(|t| serde_json::from_str::<Value>(&t).ok())
        {
            break v;
        }
        if Instant::now() > deadline {
            return format!("file={} NONE unreadable ports file", path.display());
        }
        thread::sleep(Duration::from_millis(50));
    };
    let pid = report["pid"].as_u64().unwrap_or(0) as u32;
    let listen = report["listen_port"].as_u64().unwrap_or(0) as u16;
    let http = report["http_port"].as_u64().unwrap_or(0) as u16;
    let reported = report["replica_id"].as_str().unwrap_or("").to_owned();
    let env = environ(pid);
    let transport = set(&env, "MOIRAI_TRANSPORT").unwrap_or_else(|| "unset".into());
    let session = set(&env, "SESSION_ID").unwrap_or_else(|| "default".into());
    let (principal, from) = expected(&env);
    let client = set(&env, "ZENOH_MODE").as_deref() == Some("client");
    let router = set(&env, "ZENOH_ROUTER")
        .and_then(|r| r.rsplit(':').next().and_then(|p| p.parse::<u16>().ok()));
    let kind = if client { "client" } else { "peer" };
    let result = match (client, router) {
        (true, Some(r)) => nw18z::witness_client(&session, r, &principal, pid, http),
        (true, None) => Err("a client with no ZENOH_ROUTER".into()),
        (false, _) => nw18z::witness_peer(listen, &principal),
    };
    let line = match result {
        Ok(w) => format!("WITNESS {w}"),
        Err(e) => format!("NONE {e}"),
    };
    format!(
        "file={} pid={pid} transport={transport} kind={kind} principal={principal} from={from} reported={reported} same={} {line}",
        path.file_name().and_then(|n| n.to_str()).unwrap_or(""),
        principal == reported
    )
}

#[test]
#[ignore = "a program for tests/nw18/matrix.sh, not a test; does nothing without NW18_WATCH_*"]
fn watch() {
    let (Ok(dir), Ok(out), Ok(stop)) = (
        std::env::var("NW18_WATCH_DIR"),
        std::env::var("NW18_WATCH_OUT"),
        std::env::var("NW18_WATCH_STOP"),
    ) else {
        return;
    };
    let dir = PathBuf::from(dir);
    let out = Arc::new(Mutex::new(
        fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&out)
            .unwrap_or_else(|e| panic!("{out}: {e}")),
    ));
    let mut seen: BTreeSet<PathBuf> = BTreeSet::new();
    let mut handles = Vec::new();
    while !Path::new(&stop).exists() {
        let mut found = Vec::new();
        ports_files(&dir, &mut found);
        for path in found {
            if seen.insert(path.clone()) {
                let out = Arc::clone(&out);
                handles.push(thread::spawn(move || {
                    let line = witness_one(&path);
                    let mut f = out.lock().expect("out");
                    let _ = writeln!(f, "{line}");
                }));
            }
        }
        thread::sleep(Duration::from_millis(100));
    }
    for h in handles {
        let _ = h.join();
    }
}
