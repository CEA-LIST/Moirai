//! NW.32 oracle (vault spec/items/NW.32.md): model_node's bootnode registration
//! and reconcile, and the records it posts to a dashboard, equal those of
//! model_node at 853b46f, the last model_node that took discovery and the
//! dashboard from moirai-network.
//!
//! The reference binary is `NW32_REF_BIN` (pinned by sha256 in the spec; the
//! gate checks it); the candidate is `MOIRAI_E2E_INTERP_NODE_BIN`, else
//! `target/debug/examples/model_node`. A missing binary fails the test.
//!
//! Each binary runs the same script against its own capture server on
//! 127.0.0.1, port 0: a session directory that answers as moirai-bootnode's
//! registry does, or an ingest endpoint that answers as moirai-dashboard does.
//! What may differ between two runs of one binary is normalized, and nothing
//! else: the port after `127.0.0.1:` reads `PORT`, an event's `ts_ms` and a
//! payload's `ts_ms` and `uptime_ms` are dropped, `frames_not_hosted` reads `"*"`.

#[path = "nw02/launch.rs"]
mod launch;

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use moirai_interp::testing::{JSON_DESCRIPTOR, class_slot, feature_slot};
use moirai_interp::{InstanceOp, LeafOp, ModelOp, Scalar};
use moirai_semantics::{MetamodelSemantics, from_descriptor};
use serde_json::{Value, json};

const LOG_ID: &str = "000000000000000000000000000032a0";
const WAIT: Duration = Duration::from_secs(60);

fn binary(var: &str) -> PathBuf {
    match std::env::var(var) {
        Ok(raw) => PathBuf::from(raw),
        Err(_) if var == "MOIRAI_E2E_INTERP_NODE_BIN" => {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../target/debug/examples/model_node")
        }
        Err(_) => panic!("{var} is not set"),
    }
}

/// `{key: "<ch>"}` on the root object of json.metamodel.json, as nw31x_http_api.
fn put(key: &str, ch: char) -> Value {
    let sem = from_descriptor(&serde_json::from_str(JSON_DESCRIPTOR).expect("JSON"))
        .expect("a descriptor this crate reads");
    let is = |sem: &MetamodelSemantics, class: &str, inner| {
        InstanceOp::variant(class_slot(sem, class), inner)
    };
    let at = |sem: &MetamodelSemantics, class: &str, feature: &str, inner| {
        InstanceOp::field(feature_slot(sem, class_slot(sem, class), feature), inner)
    };
    let string = is(
        &sem,
        "String",
        at(
            &sem,
            "String",
            "value",
            InstanceOp::Leaf(LeafOp::InsertChar { pos: 0, ch }),
        ),
    );
    let op: ModelOp = is(
        &sem,
        "Object",
        at(
            &sem,
            "Object",
            "entry",
            InstanceOp::entry(Scalar::text(key), string),
        ),
    )
    .into_model_op();
    serde_json::to_value(op).expect("an operation serializes")
}

/// The default log's first operation: install json.metamodel.json's table.
fn install() -> Value {
    let descriptor: Value = serde_json::from_str(JSON_DESCRIPTOR).expect("JSON");
    serde_json::to_value(moirai_interp::testing::install(LOG_ID, &descriptor))
        .expect("an operation serializes")
}

/// One request a capture server received, with its arrival time.
#[derive(Clone)]
struct Seen {
    at: Instant,
    method: String,
    path: String,
    body: Value,
}

type Handler = Box<dyn Fn(&str, &str, &Value) -> Value + Send + Sync>;

/// An HTTP/1.1 server on 127.0.0.1:0 that records every request and answers
/// 200 with the handler's JSON. Keep-alive connections are served in turn.
struct Capture {
    port: u16,
    seen: Arc<Mutex<Vec<Seen>>>,
}

impl Capture {
    fn start(handler: Handler) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind 127.0.0.1:0");
        let port = listener.local_addr().expect("addr").port();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let (log, handler) = (Arc::clone(&seen), Arc::new(handler));
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let (log, handler) = (Arc::clone(&log), Arc::clone(&handler));
                std::thread::spawn(move || {
                    let mut out = stream.try_clone().expect("clone");
                    let mut reader = BufReader::new(stream);
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 {
                            return;
                        }
                        let mut parts = line.split_whitespace();
                        let method = parts.next().unwrap_or("").to_string();
                        let path = parts.next().unwrap_or("").to_string();
                        let mut length = 0;
                        loop {
                            let mut header = String::new();
                            if reader.read_line(&mut header).unwrap_or(0) == 0 {
                                return;
                            }
                            let header = header.trim();
                            if header.is_empty() {
                                break;
                            }
                            if let Some((name, value)) = header.split_once(':')
                                && name.eq_ignore_ascii_case("content-length")
                            {
                                length = value.trim().parse().unwrap_or(0);
                            }
                        }
                        let mut body = vec![0; length];
                        if reader.read_exact(&mut body).is_err() {
                            return;
                        }
                        let body: Value = serde_json::from_slice(&body).unwrap_or_else(|_| {
                            Value::String(String::from_utf8_lossy(&body).into())
                        });
                        let answer = handler(&method, &path, &body).to_string();
                        log.lock().expect("log").push(Seen {
                            at: Instant::now(),
                            method,
                            path,
                            body,
                        });
                        let reply = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{answer}",
                            answer.len()
                        );
                        if out.write_all(reply.as_bytes()).is_err() {
                            return;
                        }
                    }
                });
            }
        });
        Capture { port, seen }
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().expect("log").clone()
    }
}

/// A session directory answering as moirai-bootnode's registry: register is
/// an upsert that answers every other member, leave removes and answers the rest.
fn bootnode() -> Capture {
    let sessions: Mutex<BTreeMap<String, (u64, Vec<(String, String)>)>> = Mutex::default();
    Capture::start(Box::new(move |_method, path, body| {
        let parts: Vec<&str> = path.trim_matches('/').split('/').collect();
        let [_, session, action] = parts[..] else {
            return json!({ "error": format!("no route for {path}") });
        };
        let id = body["id"].as_str().unwrap_or("").to_string();
        let mut sessions = sessions.lock().expect("sessions");
        let (epoch, members) = sessions.entry(session.to_string()).or_default();
        let mut removed = false;
        match action {
            "register" => {
                let addr = body["addr"].as_str().unwrap_or("").to_string();
                match members.iter_mut().find(|(m, _)| *m == id) {
                    Some(member) if member.1 == addr => {}
                    Some(member) => {
                        member.1 = addr;
                        *epoch += 1;
                    }
                    None => {
                        members.push((id.clone(), addr));
                        *epoch += 1;
                    }
                }
            }
            "leave" => {
                let before = members.len();
                members.retain(|(m, _)| *m != id);
                removed = members.len() != before;
                if removed {
                    *epoch += 1;
                }
            }
            _ => return json!({ "error": format!("no route for {path}") }),
        }
        let peers: Vec<Value> = members
            .iter()
            .filter(|(m, _)| *m != id)
            .map(|(m, a)| json!({ "id": m, "addr": a }))
            .collect();
        let mut roster = json!({ "peers": peers, "epoch": *epoch, "relay": null });
        if action == "leave" {
            roster["ok"] = json!(removed);
        }
        roster
    }))
}

fn mask_port(text: &str) -> String {
    let mut out = String::new();
    let mut rest = text;
    while let Some(at) = rest.find("127.0.0.1:") {
        out.push_str(&rest[..at + 10]);
        rest = rest[at + 10..].trim_start_matches(|c: char| c.is_ascii_digit());
        out.push_str("PORT");
    }
    out.push_str(rest);
    out
}

fn masked(value: &Value) -> Value {
    serde_json::from_str(&mask_port(&value.to_string())).expect("still JSON")
}

/// Every distinct request, normalized, in order of first arrival.
fn distinct(seen: &[Seen]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for s in seen {
        let line = mask_port(&format!("{} {} {}", s.method, s.path, s.body));
        if !out.contains(&line) {
            out.push(line);
        }
    }
    out
}

struct Nodes {
    nodes: Vec<launch::Launched>,
    http: reqwest::blocking::Client,
}

impl Drop for Nodes {
    fn drop(&mut self) {
        for node in &mut self.nodes {
            let _ = node.child.kill();
            let _ = node.child.wait();
        }
    }
}

impl Nodes {
    /// `ids` with `env` on TCP; with `meshed` false no node is told a peer.
    fn start(bin: &Path, scratch: &Path, ids: &[&str], env: &[(&str, &str)], meshed: bool) -> Self {
        let dir = scratch.join("metamodels");
        std::fs::create_dir_all(&dir).expect("scratch");
        std::fs::write(dir.join("json.metamodel.json"), JSON_DESCRIPTOR).expect("descriptor");
        let dir = dir.to_string_lossy().into_owned();
        let specs: Vec<launch::NodeSpec> = ids
            .iter()
            .map(|id| {
                let none = scratch.join(format!("{id}.no-peers"));
                std::fs::write(&none, "").expect("an empty peers file");
                let none = none.to_string_lossy().into_owned();
                let mut env: Vec<(&str, &str)> = [
                    ("LOG_ID", LOG_ID),
                    ("METAMODEL_DIR", dir.as_str()),
                    ("HTTP_BIND_ADDR", "127.0.0.1"),
                    ("MOIRAI_TRANSPORT", "tcp"),
                    ("HOSTNAME", "127.0.0.1"),
                ]
                .into_iter()
                .chain(env.iter().copied())
                .collect();
                if !meshed {
                    env.push(("PEERS_FILE", none.as_str()));
                }
                launch::NodeSpec::new(id, &env)
            })
            .collect();
        let nodes = launch::launch(bin, scratch, &specs).unwrap_or_else(|e| panic!("launch: {e}"));
        let me = Nodes {
            nodes,
            http: reqwest::blocking::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .expect("a client"),
        };
        let deadline = Instant::now() + WAIT;
        for i in 0..ids.len() {
            while me.ask(i, "GET", "/api/health", None).0 != 200 {
                assert!(
                    Instant::now() < deadline,
                    "node {i} never answered /api/health"
                );
                std::thread::sleep(Duration::from_millis(100));
            }
        }
        me
    }

    fn ask(&self, i: usize, method: &str, path: &str, body: Option<&Value>) -> (u16, Value) {
        let url = format!("http://127.0.0.1:{}{path}", self.nodes[i].http);
        let method = reqwest::Method::from_bytes(method.as_bytes()).expect("a method");
        let mut req = self.http.request(method, url);
        if let Some(body) = body {
            req = req
                .header("Content-Type", "application/json")
                .body(body.to_string());
        }
        match req.send() {
            Ok(r) => {
                let status = r.status().as_u16();
                let text = r.text().unwrap_or_default();
                (
                    status,
                    serde_json::from_str(&text).unwrap_or(Value::String(text)),
                )
            }
            Err(_) => (0, Value::Null),
        }
    }

    /// A local write that must be taken: 200 and no `success: false`.
    fn write(&self, i: usize, path: &str, body: &Value) {
        let (status, answer) = self.ask(i, "POST", path, Some(body));
        assert!(
            status == 200 && answer["success"] != json!(false),
            "POST {path} on node {i}: {status} {answer}"
        );
    }

    fn wait_until(&self, what: &str, done: impl Fn(&Self) -> bool) {
        let deadline = Instant::now() + WAIT;
        while !done(self) {
            assert!(Instant::now() < deadline, "never: {what}");
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    fn connected(&self, i: usize) -> bool {
        self.ask(i, "GET", "/api/peers", None)
            .1
            .to_string()
            .contains("\"Connected\"")
    }

    fn converged(&self, a: usize, b: usize, key: &str) -> bool {
        let (sa, sb) = (
            self.ask(a, "GET", "/api/state", None).1,
            self.ask(b, "GET", "/api/state", None).1,
        );
        sa == sb && sa.to_string().contains(key)
    }
}

fn scratch(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("nw32-{name}-{}", std::process::id()))
}

fn both(name: &str, run: impl Fn(&Path, &Path) -> Value) {
    let (reference, candidate) = (binary("NW32_REF_BIN"), binary("MOIRAI_E2E_INTERP_NODE_BIN"));
    for bin in [&reference, &candidate] {
        assert!(bin.is_file(), "no model_node at {}", bin.display());
    }
    let dir = scratch(name);
    let r = run(&reference, &dir.join("reference"));
    let c = run(&candidate, &dir.join("candidate"));
    // Evidence for the record: both normalized records, when asked for.
    if let Ok(out) = std::env::var("NW32_RECORD_DIR") {
        let _ = std::fs::create_dir_all(&out);
        for (side, v) in [("reference", &r), ("candidate", &c)] {
            let text = serde_json::to_string_pretty(v).expect("json");
            std::fs::write(Path::new(&out).join(format!("{name}-{side}.json")), text)
                .expect("record");
        }
    }
    assert_eq!(
        serde_json::to_string_pretty(&c).expect("json"),
        serde_json::to_string_pretty(&r).expect("json"),
        "{name}: the candidate (left) differs from 853b46f (right)"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Two nodes with no static peer find each other through the bootnode
/// (RECONCILE_SECS=1, SESSION_ID set), replicate, and one leaves.
fn discovery_script(bin: &Path, scratch: &Path) -> Value {
    let boot = bootnode();
    let url = boot.url();
    let env = [
        ("BOOTNODE_URL", url.as_str()),
        ("SESSION_ID", "nw32"),
        ("RECONCILE_SECS", "1"),
    ];
    let n = Nodes::start(bin, scratch, &["nw32-a", "nw32-b"], &env, false);
    n.wait_until("both nodes connected through the bootnode", |n| {
        n.connected(0) && n.connected(1)
    });
    n.write(0, "/api/op", &install());
    n.write(0, "/api/op", &put("k1", 'x'));
    n.wait_until("nw32-b converged on k1", |n| n.converged(0, 1, "k1"));
    let leave = [
        n.ask(0, "POST", "/api/leave", None),
        n.ask(0, "POST", "/api/leave", None),
    ];
    let left = Instant::now();
    std::thread::sleep(Duration::from_millis(3500));
    drop(n);
    let seen = boot.seen();
    let of = |id: &str| -> Vec<Seen> {
        seen.iter()
            .filter(|s| s.body["id"] == id)
            .cloned()
            .collect()
    };
    let registers = |id: &str| -> Vec<Instant> {
        of(id)
            .iter()
            .filter(|s| s.path.ends_with("/register"))
            .map(|s| s.at)
            .collect()
    };
    let b = registers("nw32-b");
    let gaps: Vec<Duration> = b.windows(2).map(|w| w[1] - w[0]).collect();
    json!({
        "a": distinct(&of("nw32-a")),
        "b": distinct(&of("nw32-b")),
        "leave_answers": leave.iter().map(|(s, v)| json!({ "status": s, "body": v })).collect::<Vec<_>>(),
        "a_registers_1500ms_after_leave": registers("nw32-a")
            .iter()
            .filter(|t| **t > left + Duration::from_millis(1500))
            .count(),
        "b_registered_at_least_3_times": b.len() >= 3,
        "b_gaps_within_700_to_2000ms": gaps
            .iter()
            .all(|g| *g >= Duration::from_millis(700) && *g <= Duration::from_millis(2000)),
    })
}

#[test]
fn nw32_bootnode_registration_reconcile_and_leave_equal_853b46f() {
    both("discovery", discovery_script);
}

/// One node: ADVERTISE_ADDR set, SESSION_ID and RECONCILE_SECS unset, a
/// trailing slash on BOOTNODE_URL; the registrations of its first 7.5 s.
fn defaults_script(bin: &Path, scratch: &Path) -> Value {
    let boot = bootnode();
    let url = format!("{}/", boot.url());
    let env = [
        ("BOOTNODE_URL", url.as_str()),
        ("ADVERTISE_ADDR", "nw32-adv.invalid:4242"),
    ];
    let n = Nodes::start(bin, scratch, &["nw32-c"], &env, false);
    let deadline = Instant::now() + WAIT;
    while boot.seen().is_empty() {
        assert!(Instant::now() < deadline, "nw32-c never registered");
        std::thread::sleep(Duration::from_millis(50));
    }
    let first = boot.seen()[0].at;
    std::thread::sleep(
        (first + Duration::from_millis(7500)).saturating_duration_since(Instant::now()),
    );
    drop(n);
    let seen: Vec<Seen> = boot
        .seen()
        .into_iter()
        .filter(|s| s.at <= first + Duration::from_millis(7500))
        .collect();
    json!({ "requests": distinct(&seen), "count_in_7500ms": seen.len() })
}

#[test]
fn nw32_bootnode_defaults_and_advertise_addr_equal_853b46f() {
    both("defaults", defaults_script);
}

/// FNV-1a over the key-sorted compact JSON: the NW.31z rule, computed here.
fn digest(state: &Value) -> String {
    let mut sorted = state.clone();
    sorted.sort_all_objects();
    let mut hash: u64 = 0xCBF2_9CE4_8422_2325;
    for byte in sorted.to_string().as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x1000_0000_01B3);
    }
    format!("{hash:016x}")
}

/// Two meshed nodes report to a dashboard; the install and three writes on
/// d, one write on e.
fn dashboard_script(bin: &Path, scratch: &Path) -> Value {
    let dash = Capture::start(Box::new(|_, _, _| json!({ "ok": true })));
    let url = dash.url();
    let env = [
        ("DASHBOARD_URL", url.as_str()),
        ("DASHBOARD_INTERVAL_MS", "200"),
        ("DASHBOARD_STATE_INTERVAL_MS", "200"),
    ];
    let ids = ["nw32-d", "nw32-e"];
    let n = Nodes::start(bin, scratch, &ids, &env, true);
    n.wait_until("the two nodes meshed", |n| n.connected(0) && n.connected(1));
    n.write(0, "/api/op", &install());
    n.write(0, "/api/op", &put("k1", 'x'));
    n.write(
        0,
        "/api/ops",
        &json!({ "ops": [put("k2", 'y'), put("k3", 'z')] }),
    );
    n.wait_until("nw32-e converged on k3", |n| n.converged(0, 1, "k3"));
    n.write(1, "/api/op", &put("k4", 'w'));
    n.wait_until("nw32-d converged on k4", |n| n.converged(1, 0, "k4"));
    let payloads = |id: &str| -> Vec<Value> {
        dash.seen()
            .into_iter()
            .filter(|s| s.method == "POST" && s.path == "/api/ingest" && s.body["replica_id"] == id)
            .map(|s| s.body)
            .collect()
    };
    let events = |id: &str| {
        payloads(id)
            .iter()
            .map(|p| p["events"].as_array().map_or(0, Vec::len))
            .sum::<usize>()
    };
    n.wait_until("five events from each node", |_| {
        ids.iter().all(|id| events(id) >= 5)
    });
    // Two more rendered states after the last event, so the last one is settled.
    let marks: Vec<usize> = ids.iter().map(|id| payloads(id).len()).collect();
    n.wait_until("two rendered states after the events", |_| {
        ids.iter().zip(&marks).all(|(id, mark)| {
            payloads(id)[*mark..]
                .iter()
                .filter(|p| p.get("state").is_some())
                .count()
                >= 2
        })
    });
    let finals: Vec<Value> = (0..2)
        .map(|i| n.ask(i, "GET", "/api/state", None).1)
        .collect();
    drop(n);
    let mut out = serde_json::Map::new();
    for (id, served) in ids.iter().zip(finals) {
        let all = payloads(id);
        let mut keys: Vec<String> = all
            .iter()
            .flat_map(|p| {
                p.as_object()
                    .map(|o| o.keys().cloned().collect::<Vec<_>>())
                    .unwrap_or_default()
            })
            .collect();
        keys.sort();
        keys.dedup();
        let events: Vec<Value> = all
            .iter()
            .flat_map(|p| p["events"].as_array().cloned().unwrap_or_default())
            .map(|mut e| {
                e.as_object_mut().map(|o| o.remove("ts_ms"));
                e
            })
            .collect();
        let mut last = all
            .iter()
            .rev()
            .find(|p| p.get("state").is_some())
            .cloned()
            .expect("a rendered state");
        let state = last["state"].clone();
        assert_eq!(
            last["state_digest"],
            json!(digest(&state)),
            "{id}: the posted state_digest is not the NW.31z digest of the posted state"
        );
        if let Some(o) = last.as_object_mut() {
            for k in ["ts_ms", "uptime_ms", "events"] {
                o.remove(k);
            }
        }
        if last["metrics"].get("frames_not_hosted").is_some() {
            last["metrics"]["frames_not_hosted"] = json!("*");
        }
        out.insert(
            id.to_string(),
            json!({
                "keys": keys,
                "events": masked(&Value::Array(events)),
                "last_rendered": masked(&last),
                "rendered_state_is_served_state": state == served,
            }),
        );
    }
    Value::Object(out)
}

#[test]
fn nw32_dashboard_records_equal_853b46f() {
    both("dashboard", dashboard_script);
}
