//! NW.32a end to end (vault spec/items/NW.32a.md): bootnode discovery and the
//! dashboard sink on the generated path. NW32A_NODE_BIN is the node of the
//! crate arachne-cli generates from examples/json.ecore (tests/nw31j/node.rs,
//! built with moirai-netstack-start's bootnode and dashboard features);
//! NW32A_REF_BIN is model_node built at 853b46f; NW32A_BOOTNODE_BIN is this
//! lane's moirai-bootnode. The gate runs this binary in a network namespace of
//! its own with only loopback up (unshare -rn), because moirai-bootnode binds
//! 0.0.0.0.
//!
//! Phases, each printed "NW32A <phase> PASS" or "NW32A <phase> FAIL: <why>":
//! bootnode (three generated TCP nodes, no PEERS, a real moirai-bootnode:
//! they mesh, converge, report to a dashboard capture, and one leaves),
//! zenoh_refusal, dashboard_failure (round 2: an unreachable DASHBOARD_URL
//! is reported, not silent), and three differentials against 853b46f (diff_discovery,
//! diff_defaults, diff_dashboard), each the same script on both binaries
//! against a capture server, compared after normalization: the port after
//! "127.0.0.1:" reads PORT. NW32A_ONLY (comma list) runs some phases only.
//! A panic starting "set-up:" is a failure of the instrument: exit 2. Last
//! line when every phase passes: NW32A E2E OK.

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

const LOG_ID: &str = "000000000000000000000000000032a0";
const LIMIT: Duration = Duration::from_secs(30);

// ------------------------------------------------------------------ processes

struct Proc {
    id: String,
    child: Child,
    log: PathBuf,
    ports: PathBuf,
}

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn var(name: &str) -> PathBuf {
    std::env::var_os(name)
        .map(PathBuf::from)
        .unwrap_or_else(|| panic!("set-up: {name} is not set"))
}

/// A program on a cleared environment (PATH kept), with PORTS_FILE and
/// LISTEN_PORT=0, then env.
fn spawn(program: &Path, dir: &Path, id: &str, env: &[(&str, String)]) -> Proc {
    fs::create_dir_all(dir).unwrap_or_else(|e| panic!("set-up: {}: {e}", dir.display()));
    let log = dir.join(format!("{id}.log"));
    let ports = dir.join(format!("{id}.ports.json"));
    let _ = fs::remove_file(&ports);
    let out = fs::File::create(&log).unwrap_or_else(|e| panic!("set-up: {e}"));
    let err = out.try_clone().unwrap_or_else(|e| panic!("set-up: {e}"));
    let child = Command::new(program)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("PORTS_FILE", &ports)
        .env("LISTEN_PORT", "0")
        .envs(env.iter().map(|(k, v)| (*k, v.as_str())))
        .stdin(Stdio::null())
        .stdout(Stdio::from(out))
        .stderr(Stdio::from(err))
        .spawn()
        .unwrap_or_else(|e| panic!("set-up: spawning {id} ({}): {e}", program.display()));
    Proc {
        id: id.to_string(),
        child,
        log,
        ports,
    }
}

impl Proc {
    fn tail(&self) -> String {
        let text = fs::read_to_string(&self.log).unwrap_or_default();
        let lines: Vec<&str> = text.lines().collect();
        lines[lines.len().saturating_sub(15)..].join("\n")
    }

    /// (listen_port, http_port) from the ports file.
    fn report(&mut self) -> Result<(u16, u16), String> {
        let deadline = Instant::now() + LIMIT;
        loop {
            match fs::read_to_string(&self.ports) {
                Ok(text) => {
                    if let Ok(v) = serde_json::from_str::<Value>(&text) {
                        let port = |k: &str| v[k].as_u64().unwrap_or(0) as u16;
                        return Ok((port("listen_port"), port("http_port")));
                    }
                }
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(format!("{}'s PORTS_FILE: {e}", self.id)),
            }
            if let Ok(Some(status)) = self.child.try_wait() {
                return Err(format!(
                    "{} exited with {status} before reporting:\n{}",
                    self.id,
                    self.tail()
                ));
            }
            if Instant::now() > deadline {
                return Err(format!(
                    "{} never wrote PORTS_FILE:\n{}",
                    self.id,
                    self.tail()
                ));
            }
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn alive(&mut self) -> Result<(), String> {
        match self.child.try_wait() {
            Ok(Some(status)) => Err(format!(
                "{} exited with {status}:\n{}",
                self.id,
                self.tail()
            )),
            _ => Ok(()),
        }
    }
}

// ----------------------------------------------------------------------- http

fn http(port: u16, method: &str, path: &str, body: Option<&str>) -> Result<(u16, Value), String> {
    let mut stream =
        TcpStream::connect(("127.0.0.1", port)).map_err(|e| format!("connect {port}: {e}"))?;
    stream.set_read_timeout(Some(Duration::from_secs(15))).ok();
    let payload = body.unwrap_or("");
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{payload}",
        payload.len()
    )
    .map_err(|e| format!("{method} {path} on {port}: {e}"))?;
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .map_err(|e| format!("{method} {path} on {port}: {e}"))?;
    let status = response
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| format!("{method} {path} on {port}: no status in {response:?}"))?;
    let (head, text) = response.split_once("\r\n\r\n").unwrap_or(("", ""));
    let text = if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        dechunk(text)
    } else {
        text.to_string()
    };
    Ok((
        status,
        serde_json::from_str(&text).unwrap_or(Value::String(text)),
    ))
}

fn dechunk(mut rest: &str) -> String {
    let mut out = String::new();
    while let Some((size, tail)) = rest.split_once("\r\n") {
        let n = usize::from_str_radix(size.trim(), 16).unwrap_or(0);
        if n == 0 || tail.len() < n {
            break;
        }
        out.push_str(&tail[..n]);
        rest = tail[n..].trim_start_matches("\r\n");
    }
    out
}

fn until<T>(limit: Duration, mut probe: impl FnMut() -> Result<T, String>) -> Result<T, String> {
    let deadline = Instant::now() + limit;
    loop {
        match probe() {
            Ok(value) => return Ok(value),
            Err(why) if Instant::now() > deadline => return Err(why),
            Err(_) => thread::sleep(Duration::from_millis(100)),
        }
    }
}

/// The generated crate's command adding n to the counter at key (serde form).
fn inc(key: &str, n: f64) -> String {
    json!({ "JsonKind": { "Object": { "Update": [key, { "Number": { "Inc": n } }] } } }).to_string()
}

/// The state a generated node serves for a root object of counters.
fn object(counters: &[(&str, f64)]) -> Value {
    let entries: serde_json::Map<String, Value> = counters
        .iter()
        .map(|(k, n)| (k.to_string(), json!({ "Value": { "Number": n } })))
        .collect();
    json!({ "json": { "Value": { "Object": entries } } })
}

fn state(port: u16) -> Result<Value, String> {
    match http(port, "GET", "/api/state", None)? {
        (200, state) => Ok(state),
        other => Err(format!("GET /api/state on {port} answered {other:?}")),
    }
}

/// Every node lists every other one with status want on GET /api/peers.
fn peers_are(nodes: &[(&str, u16)], want: &str) -> Result<(), String> {
    until(LIMIT, || {
        for (id, port) in nodes {
            let (_, peers) = http(*port, "GET", "/api/peers", None)?;
            for (other, _) in nodes {
                if other == id {
                    continue;
                }
                let status = peers["peers"]
                    .as_array()
                    .and_then(|l| l.iter().find(|p| p["id"] == json!(other)))
                    .map(|p| p["status"].clone());
                if status != Some(json!(want)) {
                    return Err(format!("{id} lists {other} {status:?}, not {want}"));
                }
            }
        }
        Ok(())
    })
}

// -------------------------------------------------------------------- capture

#[derive(Clone)]
struct Seen {
    at: Instant,
    method: String,
    path: String,
    body: Value,
}

type Handler = Box<dyn Fn(&str, &Value) -> Value + Send + Sync>;

/// HTTP/1.1 on 127.0.0.1:0: records every request, answers 200 with the
/// handler's JSON; keep-alive connections are served in turn (NW.32's capture).
struct Capture {
    port: u16,
    seen: Arc<Mutex<Vec<Seen>>>,
}

impl Capture {
    fn start(handler: Handler) -> Self {
        let listener =
            TcpListener::bind("127.0.0.1:0").unwrap_or_else(|e| panic!("set-up: bind: {e}"));
        let port = listener.local_addr().expect("addr").port();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let (log, handler) = (Arc::clone(&seen), Arc::new(handler));
        thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let (log, handler) = (Arc::clone(&log), Arc::clone(&handler));
                thread::spawn(move || {
                    let Ok(mut out) = stream.try_clone() else {
                        return;
                    };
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
                        let answer = handler(&path, &body).to_string();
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

/// A session directory answering as moirai-bootnode's registry (registry.rs
/// register and leave), relay null.
fn directory() -> Capture {
    let sessions: Mutex<BTreeMap<String, (u64, Vec<(String, String)>)>> = Mutex::default();
    Capture::start(Box::new(move |path, body| {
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

/// FNV-1a over the key-sorted compact JSON: NW.31z's rule (workload.rs:239 at
/// 853b46f), computed here.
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

/// A node on TCP, HTTP on 127.0.0.1 port 0, the item's log, HOSTNAME 127.0.0.1.
fn tcp_node(bin: &Path, dir: &Path, id: &str, extra: &[(&str, String)]) -> Proc {
    let mut env = vec![
        ("REPLICA_ID", id.to_string()),
        ("HTTP_PORT", "0".to_string()),
        ("HTTP_BIND_ADDR", "127.0.0.1".to_string()),
        ("LOG_ID", LOG_ID.to_string()),
        ("MOIRAI_TRANSPORT", "tcp".to_string()),
        ("HOSTNAME", "127.0.0.1".to_string()),
    ];
    env.extend(extra.iter().cloned());
    spawn(bin, dir, id, &env)
}

fn payloads(dash: &Capture, id: &str) -> Vec<Seen> {
    dash.seen()
        .into_iter()
        .filter(|s| s.body["replica_id"] == json!(id))
        .collect()
}

// --------------------------------------------------------------------- phases

/// Three generated TCP nodes, no PEERS, a real moirai-bootnode and a dashboard capture.
fn bootnode_phase(node_bin: &Path, bootnode_bin: &Path, dir: &Path) -> Result<(), String> {
    let port = TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .map_err(|e| format!("set-up: {e}"))?
        .port();
    let mut boot = spawn(
        bootnode_bin,
        dir,
        "bootnode",
        &[("BOOTNODE_PORT", port.to_string())],
    );
    until(LIMIT, || match http(port, "GET", "/health", None)? {
        (200, _) => Ok(()),
        other => Err(format!("/health answered {other:?}")),
    })
    .map_err(|e| format!("set-up: the bootnode never answered: {e}\n{}", boot.tail()))?;
    let dash = Capture::start(Box::new(|_, _| json!({ "ok": true })));
    let ids = ["a", "b", "c"];
    let extra = [
        ("BOOTNODE_URL", format!("http://127.0.0.1:{port}")),
        ("SESSION_ID", "nw32a".to_string()),
        ("RECONCILE_SECS", "1".to_string()),
        ("DASHBOARD_URL", dash.url()),
        ("DASHBOARD_INTERVAL_MS", "200".to_string()),
        ("DASHBOARD_STATE_INTERVAL_MS", "200".to_string()),
    ];
    let mut procs: Vec<Proc> = ids
        .iter()
        .map(|id| tcp_node(node_bin, dir, id, &extra))
        .collect();
    let mut listen = BTreeMap::new();
    let mut nodes = Vec::new();
    for (id, p) in ids.iter().zip(procs.iter_mut()) {
        let (l, h) = p.report()?;
        listen.insert(id.to_string(), format!("127.0.0.1:{l}"));
        nodes.push((*id, h));
    }
    let roster = |want: &BTreeMap<String, String>| -> Result<(), String> {
        let (_, r) = http(port, "GET", "/session/nw32a/peers", None)?;
        let got: BTreeMap<String, String> = r["peers"]
            .as_array()
            .map(|l| {
                l.iter()
                    .map(|p| {
                        (
                            p["id"].as_str().unwrap_or("").into(),
                            p["addr"].as_str().unwrap_or("").into(),
                        )
                    })
                    .collect()
            })
            .unwrap_or_default();
        if &got == want {
            Ok(())
        } else {
            Err(format!("the bootnode roster is {got:?}, not {want:?}"))
        }
    };
    until(LIMIT, || roster(&listen)).map_err(|e| format!("mesh: {e}"))?;
    peers_are(&nodes, "Connected").map_err(|e| format!("mesh: {e}"))?;
    for ((_, port), (key, n)) in nodes.iter().zip([("a", 1.0), ("b", 2.0), ("c", 3.0)]) {
        let answer = http(*port, "POST", "/api/op", Some(&inc(key, n)))?;
        if answer.0 != 200 || answer.1["success"] != json!(true) {
            return Err(format!("converge: POST /api/op {key} answered {answer:?}"));
        }
    }
    let want = object(&[("a", 1.0), ("b", 2.0), ("c", 3.0)]);
    until(LIMIT, || {
        for (id, port) in &nodes {
            let got = state(*port)?;
            if got != want {
                return Err(format!("{id} serves {got}, not {want}"));
            }
        }
        Ok(())
    })
    .map_err(|e| format!("converge: {e}"))?;
    // Dashboard: two rendered states equal to the converged one from each node.
    until(LIMIT, || {
        for id in ids {
            let n = payloads(&dash, id)
                .iter()
                .filter(|s| s.body.get("state") == Some(&want))
                .count();
            if n < 2 {
                return Err(format!(
                    "{id} posted {n} payloads rendering the converged state"
                ));
            }
        }
        Ok(())
    })
    .map_err(|e| format!("dashboard: {e}"))?;
    for id in ids {
        let all = payloads(&dash, id);
        for s in &all {
            if s.method != "POST" || s.path != "/api/ingest" {
                return Err(format!("dashboard: {id} sent {} {}", s.method, s.path));
            }
            // Decision row D1, proposal P: no per-delivery events on the generated path.
            if s.body["events"] != json!([]) {
                return Err(format!(
                    "dashboard: {id} posted events {}",
                    s.body["events"]
                ));
            }
            if let Some(st) = s.body.get("state")
                && s.body["state_digest"] != json!(digest(st))
            {
                return Err(format!(
                    "dashboard: {id} posted state_digest {} for a state whose digest is {}",
                    s.body["state_digest"],
                    digest(st)
                ));
            }
        }
        let last = &all.last().ok_or("dashboard: no payload")?.body;
        let mut peers: Vec<Value> = last["peers"].as_array().cloned().unwrap_or_default();
        peers.sort_by_key(|p| p["id"].to_string());
        let others: Vec<Value> = ids
            .iter()
            .filter(|o| **o != id)
            .map(|o| json!({ "id": o, "status": "Connected" }))
            .collect();
        if peers != others {
            return Err(format!(
                "dashboard: {id}'s last payload lists peers {}",
                last["peers"]
            ));
        }
    }
    // Leave: c deregisters, the roster drops it and keeps it dropped.
    let c = nodes[2].1;
    let answer = http(c, "POST", "/api/leave", None)?;
    let wanted = (
        200,
        json!({ "success": true, "message": "deregistered from the bootnode session" }),
    );
    if answer != wanted {
        return Err(format!(
            "leave: POST /api/leave on c answered {answer:?}, not {wanted:?}"
        ));
    }
    let mut ab = listen.clone();
    ab.remove("c");
    until(Duration::from_secs(5), || roster(&ab)).map_err(|e| format!("leave: {e}"))?;
    let held = Instant::now() + Duration::from_secs(3);
    while Instant::now() < held {
        roster(&ab).map_err(|e| format!("leave: after it was dropped, {e}"))?;
        thread::sleep(Duration::from_millis(250));
    }
    for p in procs.iter_mut() {
        p.alive().map_err(|e| format!("end: {e}"))?;
    }
    boot.alive().map_err(|e| format!("end: {e}"))
}

/// Under Zenoh, the default transport, BOOTNODE_URL stays refused at start.
fn zenoh_phase(node_bin: &Path, dir: &Path) -> Result<(), String> {
    let mut p = spawn(
        node_bin,
        dir,
        "zenoh-boot",
        &[
            ("REPLICA_ID", "z".to_string()),
            ("HTTP_PORT", "0".to_string()),
            ("HTTP_BIND_ADDR", "127.0.0.1".to_string()),
            ("LOG_ID", LOG_ID.to_string()),
            ("BOOTNODE_URL", "http://127.0.0.1:9".to_string()),
        ],
    );
    let status = until(Duration::from_secs(10), || {
        p.child
            .try_wait()
            .map_err(|e| e.to_string())?
            .ok_or_else(|| "running".to_string())
    })
    .map_err(|_| format!("the node still runs after 10 s:\n{}", p.tail()))?;
    let log = fs::read_to_string(&p.log).unwrap_or_default();
    if status.success()
        || !log.contains("BOOTNODE_URL")
        || !log.contains("MOIRAI_TRANSPORT=tcp")
        || p.ports.exists()
    {
        return Err(format!(
            "exit {status}, PORTS_FILE written {}:\n{}",
            p.ports.exists(),
            p.tail()
        ));
    }
    Ok(())
}

/// Round 2 (Cam: a failure is not silent): a node whose DASHBOARD_URL cannot
/// be reached prints, at its first failed post and although no post ever
/// succeeded, one line naming DASHBOARD_URL, the URL and the cause, once per
/// outage, and keeps running. http to a closed 127.0.0.1 port (the cause
/// says refused); https to a listening plain capture (reqwest has no TLS
/// here, so the cause names the scheme, https or TLS). Node output is stdout
/// and stderr together.
fn dashboard_failure_phase(node_bin: &Path, dir: &Path) -> Result<(), String> {
    let closed = TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .map_err(|e| format!("set-up: {e}"))?
        .port();
    let plain = Capture::start(Box::new(|_, _| json!({ "ok": true })));
    let cases: [(&str, String, &[&str]); 2] = [
        (
            "f-closed",
            format!("http://127.0.0.1:{closed}"),
            &["refused"],
        ),
        (
            "f-https",
            format!("https://127.0.0.1:{}", plain.port),
            &["scheme", "https", "tls", "ssl", "handshake"],
        ),
    ];
    let mut procs = Vec::new();
    for (id, url, _) in &cases {
        let extra = [
            ("DASHBOARD_URL", url.clone()),
            ("DASHBOARD_INTERVAL_MS", "200".to_string()),
            ("DASHBOARD_STATE_INTERVAL_MS", "200".to_string()),
        ];
        let mut p = tcp_node(node_bin, dir, id, &extra);
        let (_, http_port) = p.report()?;
        procs.push((p, http_port));
    }
    // Lines naming DASHBOARD_URL and the URL whose rest names the cause.
    let lines = |p: &Proc, url: &str, causes: &[&str]| -> usize {
        let text = fs::read_to_string(&p.log).unwrap_or_default();
        text.lines()
            .filter(|l| l.contains("DASHBOARD_URL") && l.contains(url))
            .filter(|l| {
                let rest = l.replace(url, "").to_ascii_lowercase();
                causes.iter().any(|c| rest.contains(c))
            })
            .count()
    };
    for ((p, _), (id, url, causes)) in procs.iter().zip(&cases) {
        until(Duration::from_secs(3), || match lines(p, url, causes) {
            0 => Err(format!(
                "{id} printed no line naming DASHBOARD_URL, {url} and the cause"
            )),
            _ => Ok(()),
        })
        .map_err(|e| format!("{e} within 3 s:\n{}", p.tail()))?;
    }
    // The outage goes on (several failed posts with backoff): still one line.
    thread::sleep(Duration::from_secs(3));
    for ((p, http_port), (id, url, causes)) in procs.iter_mut().zip(&cases) {
        let n = lines(p, url, causes);
        if n != 1 {
            return Err(format!(
                "{id} printed {n} failure lines in one outage, not 1:\n{}",
                p.tail()
            ));
        }
        p.alive()?;
        match http(*http_port, "GET", "/api/health", None)? {
            (200, _) => {}
            other => return Err(format!("{id}: GET /api/health answered {other:?}")),
        }
    }
    if !plain.seen().is_empty() {
        return Err("the https node's posts reached the plain capture".to_string());
    }
    Ok(())
}

/// Two nodes, no static peer, RECONCILE_SECS=1, SESSION_ID set; they find each
/// other through the directory, then x leaves twice (NW.32's discovery script).
fn discovery_script(bin: &Path, dir: &Path) -> Result<Value, String> {
    let boot = directory();
    let extra = [
        ("BOOTNODE_URL", boot.url()),
        ("SESSION_ID", "nw32a".to_string()),
        ("RECONCILE_SECS", "1".to_string()),
    ];
    let mut x = tcp_node(bin, dir, "nw32a-x", &extra);
    let mut y = tcp_node(bin, dir, "nw32a-y", &extra);
    let (hx, hy) = (x.report()?.1, y.report()?.1);
    peers_are(&[("nw32a-x", hx), ("nw32a-y", hy)], "Connected")?;
    let leave = [
        http(hx, "POST", "/api/leave", None)?,
        http(hx, "POST", "/api/leave", None)?,
    ];
    let left = Instant::now();
    thread::sleep(Duration::from_millis(3500));
    drop((x, y));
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
    let ry = registers("nw32a-y");
    let gaps: Vec<Duration> = ry.windows(2).map(|w| w[1] - w[0]).collect();
    Ok(json!({
        "x": distinct(&of("nw32a-x")),
        "y": distinct(&of("nw32a-y")),
        "leave_answers": leave.iter().map(|(s, v)| json!({ "status": s, "body": v })).collect::<Vec<_>>(),
        "x_registers_1500ms_after_leave": registers("nw32a-x").iter().filter(|t| **t > left + Duration::from_millis(1500)).count(),
        "y_registered_at_least_4_times": ry.len() >= 4,
        "y_gaps_within_700_to_2000ms": gaps.iter().all(|g| *g >= Duration::from_millis(700) && *g <= Duration::from_millis(2000)),
    }))
}

/// One node: ADVERTISE_ADDR set, SESSION_ID and RECONCILE_SECS unset, a
/// trailing slash on BOOTNODE_URL; its requests in the 7.5 s from the first.
fn defaults_script(bin: &Path, dir: &Path) -> Result<Value, String> {
    let boot = directory();
    let extra = [
        ("BOOTNODE_URL", format!("{}/", boot.url())),
        ("ADVERTISE_ADDR", "nw32a-adv.invalid:4242".to_string()),
    ];
    let mut n = tcp_node(bin, dir, "nw32a-z", &extra);
    n.report()?;
    until(LIMIT, || {
        if boot.seen().is_empty() {
            Err("nw32a-z never registered".to_string())
        } else {
            Ok(())
        }
    })?;
    let first = boot.seen()[0].at;
    thread::sleep((first + Duration::from_millis(7500)).saturating_duration_since(Instant::now()));
    drop(n);
    let seen: Vec<Seen> = boot
        .seen()
        .into_iter()
        .filter(|s| s.at <= first + Duration::from_millis(7500))
        .collect();
    Ok(json!({ "requests": distinct(&seen), "count_in_7500ms": seen.len() }))
}

/// Two nodes meshed through PEERS_FILE report to a dashboard capture
/// (DASHBOARD_INTERVAL_MS 200, DASHBOARD_STATE_INTERVAL_MS 1000); no write.
/// What both binaries share: the requests, the payload keys, the replica id,
/// dropped_reports, the events, the cadence over 3 s, the digest rule, the
/// rendered state against the served one, and the last peers.
fn dashboard_script(bin: &Path, dir: &Path) -> Result<Value, String> {
    let dash = Capture::start(Box::new(|_, _| json!({ "ok": true })));
    let ids = ["nw32a-d", "nw32a-e"];
    let mut procs: Vec<Proc> = ids
        .iter()
        .map(|id| {
            let extra = [
                (
                    "PEERS_FILE",
                    dir.join(format!("{id}.peers")).display().to_string(),
                ),
                ("DASHBOARD_URL", dash.url()),
                ("DASHBOARD_INTERVAL_MS", "200".to_string()),
                ("DASHBOARD_STATE_INTERVAL_MS", "1000".to_string()),
            ];
            tcp_node(bin, dir, id, &extra)
        })
        .collect();
    let mut ports = Vec::new();
    for p in procs.iter_mut() {
        ports.push(p.report()?);
    }
    for (i, id) in ids.iter().enumerate() {
        let (other, (listen, _)) = (ids[1 - i], ports[1 - i]);
        fs::write(
            dir.join(format!("{id}.peers")),
            format!("{other}:127.0.0.1:{listen}"),
        )
        .map_err(|e| format!("set-up: {e}"))?;
    }
    let nodes = [(ids[0], ports[0].1), (ids[1], ports[1].1)];
    peers_are(&nodes, "Connected")?;
    thread::sleep(Duration::from_millis(1500));
    let from = Instant::now();
    thread::sleep(Duration::from_millis(3000));
    let to = Instant::now();
    let served: Vec<Value> = nodes
        .iter()
        .map(|(_, h)| state(*h))
        .collect::<Result<_, _>>()?;
    drop(procs);
    let mut out = serde_json::Map::new();
    for (id, served) in ids.iter().zip(served) {
        let window: Vec<Seen> = payloads(&dash, id)
            .into_iter()
            .filter(|s| s.at >= from && s.at <= to)
            .collect();
        let mut keys: Vec<String> = window
            .iter()
            .flat_map(|s| {
                s.body
                    .as_object()
                    .map(|o| o.keys().cloned().collect::<Vec<_>>())
                    .unwrap_or_default()
            })
            .collect();
        keys.sort();
        keys.dedup();
        let rendered: Vec<&Seen> = window
            .iter()
            .filter(|s| s.body.get("state").is_some())
            .collect();
        let last = window.last().map(|s| s.body.clone()).unwrap_or(Value::Null);
        let mut ids_seen: Vec<Value> = window
            .iter()
            .map(|s| s.body["replica_id"].clone())
            .collect();
        ids_seen.dedup();
        let mut dropped: Vec<Value> = window
            .iter()
            .map(|s| s.body["dropped_reports"].clone())
            .collect();
        dropped.dedup();
        // A payload re-sends the latest snapshot (dashboard.rs encode), so a
        // snapshot is counted once, by its uptime_ms.
        let snapshots = |of: &[&Seen]| {
            let mut u: Vec<u64> = of
                .iter()
                .filter_map(|s| s.body["uptime_ms"].as_u64())
                .collect();
            u.sort_unstable();
            u.dedup();
            u.len()
        };
        let (all_snapshots, rendered_snapshots) = (
            snapshots(&window.iter().collect::<Vec<_>>()),
            snapshots(&rendered),
        );
        out.insert(
            id.to_string(),
            json!({
                "requests": distinct(&window.iter().map(|s| Seen { body: Value::Null, ..s.clone() }).collect::<Vec<_>>()),
                "keys": keys,
                "replica_ids": ids_seen,
                "dropped_reports": dropped,
                "events_all_empty": window.iter().all(|s| s.body["events"] == json!([])),
                "snapshots_in_3s_within_12_to_17": (12..=17).contains(&all_snapshots),
                "rendered_snapshots_in_3s_within_2_to_4": (2..=4).contains(&rendered_snapshots),
                "_counts": { "payloads": window.len(), "snapshots": all_snapshots, "rendered_snapshots": rendered_snapshots },
                "digest_rule_holds": rendered.iter().all(|s| s.body["state_digest"] == json!(digest(&s.body["state"]))),
                "last_rendered_is_served": rendered.last().map(|s| s.body["state"] == served),
                "last_peers": masked(&last["peers"]),
            }),
        );
    }
    Ok(Value::Object(out))
}

fn differential(
    name: &str,
    script: fn(&Path, &Path) -> Result<Value, String>,
    reference: &Path,
    candidate: &Path,
    dir: &Path,
) -> Result<(), String> {
    let record = |side: &str, v: &Value| {
        let _ = fs::write(
            dir.join(format!("{name}-{side}.json")),
            serde_json::to_string_pretty(v).expect("json"),
        );
    };
    let r = script(reference, &dir.join("reference"))
        .map_err(|e| format!("set-up: the reference failed its own script: {e}"))?;
    record("reference", &r);
    // Every yes-or-no the script records must hold on the reference itself.
    if let Some(no) = falses(&r) {
        return Err(format!("set-up: on the reference, {no} is false: {r}"));
    }
    let c = script(candidate, &dir.join("candidate"))?;
    record("candidate", &c);
    if strip(&r) == strip(&c) {
        Ok(())
    } else {
        Err(format!(
            "the candidate differs from 853b46f:\n  candidate {c}\n  reference {r}"
        ))
    }
}

/// A record without its diagnostic fields (keys starting "_"), which are kept
/// in the files for the record but never compared.
fn strip(v: &Value) -> Value {
    match v {
        Value::Object(o) => Value::Object(
            o.iter()
                .filter(|(k, _)| !k.starts_with('_'))
                .map(|(k, v)| (k.clone(), strip(v)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// The path of the first false boolean in a record, if any.
fn falses(v: &Value) -> Option<String> {
    match v {
        Value::Bool(false) => Some(String::new()),
        Value::Object(o) => o
            .iter()
            .filter(|(k, _)| k.as_str() != "body")
            .find_map(|(k, v)| falses(v).map(|p| format!("/{k}{p}"))),
        Value::Array(a) => a
            .iter()
            .enumerate()
            .find_map(|(i, v)| falses(v).map(|p| format!("/{i}{p}"))),
        _ => None,
    }
}

fn main() {
    let dir = var("NW32A_DIR");
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap_or_else(|e| panic!("set-up: {}: {e}", dir.display()));
    let only: Option<Vec<String>> = std::env::var("NW32A_ONLY")
        .ok()
        .map(|s| s.split(',').map(str::to_string).collect());
    let run = |name: &str| only.as_ref().is_none_or(|o| o.iter().any(|n| n == name));
    let (node, reference, bootnode) = (
        var("NW32A_NODE_BIN"),
        var("NW32A_REF_BIN"),
        var("NW32A_BOOTNODE_BIN"),
    );
    type Phase<'a> = (&'a str, Box<dyn Fn() -> Result<(), String> + 'a>);
    let phases: Vec<Phase> = vec![
        (
            "bootnode",
            Box::new(|| bootnode_phase(&node, &bootnode, &dir.join("bootnode"))),
        ),
        (
            "zenoh_refusal",
            Box::new(|| zenoh_phase(&node, &dir.join("zenoh"))),
        ),
        (
            "dashboard_failure",
            Box::new(|| dashboard_failure_phase(&node, &dir.join("dashboard-failure"))),
        ),
        (
            "diff_discovery",
            Box::new(|| {
                differential(
                    "discovery",
                    discovery_script,
                    &reference,
                    &node,
                    &dir.join("discovery"),
                )
            }),
        ),
        (
            "diff_defaults",
            Box::new(|| {
                differential(
                    "defaults",
                    defaults_script,
                    &reference,
                    &node,
                    &dir.join("defaults"),
                )
            }),
        ),
        (
            "diff_dashboard",
            Box::new(|| {
                differential(
                    "dashboard",
                    dashboard_script,
                    &reference,
                    &node,
                    &dir.join("dashboard"),
                )
            }),
        ),
    ];
    let (mut failed, mut setup) = (false, false);
    for (name, phase) in &phases {
        if !run(name) {
            continue;
        }
        let outcome =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(phase)).unwrap_or_else(|p| {
                Err(p
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()))
                    .unwrap_or_default())
            });
        match outcome {
            Ok(()) => println!("NW32A {name} PASS"),
            Err(why) => {
                setup |= why.starts_with("set-up:");
                failed = true;
                println!("NW32A {name} FAIL: {why}");
            }
        }
    }
    if setup {
        std::process::exit(2);
    }
    if failed {
        std::process::exit(1);
    }
    println!("NW32A E2E OK");
}
