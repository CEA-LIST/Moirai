//! NW.34 end to end (vault spec/items/NW.34.md): is a TCP node whose replica
//! knows only the peers it has heard from (BOOTNODE_URL, no PEERS) safe under
//! churn? Two columns, the same schedules:
//! - netstack: NW34_NODE_BIN, tests/nw31k/node.rs (moirai_netstack_start::run
//!   over moirai-netstack-crdt's add-wins set) built with the start crate's
//!   bootnode feature; ops {"Add": key} on the default log; plus the control
//!   arm members (PEERS names the two others at closed addresses, so the
//!   replica opens with the full member set while every address still comes
//!   from the bootnode).
//! - model_node: NW34_MODEL_NODE_BIN, model_node built from model-store
//!   112289a; one model M of json.ecore created by a and joined by b and c
//!   (POST /api/models), a one-character put per key (NW34_MODEL_OPS, written
//!   by tests/nw34/model_ops.rs); its stability counters from
//!   GET /api/model/M/metrics. A model log opens with [self] whatever PEERS
//!   says (moirai-netstack-node host_log), so it has no members arm.
//! NW34_BOOTNODE_BIN is this lane's moirai-bootnode; the gate runs this binary
//! in a network namespace with only loopback (unshare -rn).
//!
//! Schedules: online_then_paused (all three online, then c and the others
//! pause each other twice while each writes), fresh_late_joiner (c starts
//! after a and b wrote, holding nothing), late_joiner_with_history (the
//! bootnode stops after a and b wrote; c starts, writes while it finds
//! nobody, and the bootnode returns on its port). Each prints
//! "NW34 <column>/<arm> <schedule> PASS" or "... FAIL: <why>"; the facts go
//! to NW34_FACTS as JSON. Exit 0 when every one passes, 1 when one fails, 2
//! on a set-up failure ("set-up:"). Every wait is 30 s at most.

use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Map, Value, json};

const LOG_ID: &str = "00000000000000000000000000003400";
const LIMIT: Duration = Duration::from_secs(30);
const SESSION: &str = "nw34";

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

/// A port free now, for a bootnode started (and restarted) on it later.
fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .unwrap_or_else(|e| panic!("set-up: {e}"))
        .port()
}

fn bootnode(bin: &Path, dir: &Path, port: u16, name: &str) -> Proc {
    let mut boot = spawn(bin, dir, name, &[("BOOTNODE_PORT", port.to_string())]);
    if let Err(e) = until(LIMIT, || match http(port, "GET", "/health", None)? {
        (200, _) => Ok(()),
        other => Err(format!("/health answered {other:?}")),
    }) {
        panic!("set-up: the bootnode never answered: {e}\n{}", boot.tail());
    }
    let _ = boot.alive();
    boot
}

/// What one column writes, reads and creates.
enum Column {
    Netstack {
        members: bool,
    },
    Model {
        ops: Value,
        digest: String,
        metamodels: PathBuf,
    },
}

/// One running node of a schedule.
struct Up {
    id: &'static str,
    proc_: Proc,
    http: u16,
}

struct Run<'a> {
    column: &'a Column,
    bin: &'a Path,
    dir: PathBuf,
    boot_port: u16,
    closed: u16,
    model: Option<String>,
    facts: Map<String, Value>,
}

impl Run<'_> {
    fn start(&mut self, id: &'static str) -> Result<Up, String> {
        let mut extra = vec![
            (
                "BOOTNODE_URL",
                format!("http://127.0.0.1:{}", self.boot_port),
            ),
            ("SESSION_ID", SESSION.to_string()),
            ("RECONCILE_SECS", "1".to_string()),
        ];
        match self.column {
            Column::Netstack { members: true } => {
                let peers: Vec<String> = ["a", "b", "c"]
                    .iter()
                    .filter(|p| **p != id)
                    .map(|p| format!("{p}:127.0.0.1:{}", self.closed))
                    .collect();
                extra.push(("PEERS", peers.join(",")));
            }
            Column::Netstack { members: false } => {}
            Column::Model { metamodels, .. } => {
                extra.push(("METAMODEL_DIR", metamodels.display().to_string()))
            }
        }
        let mut proc_ = tcp_node(self.bin, &self.dir, id, &extra);
        let (_, http_port) = proc_.report().map_err(|e| format!("set-up: {e}"))?;
        until(LIMIT, || {
            match http(http_port, "GET", "/api/health", None)? {
                (200, _) => Ok(()),
                other => Err(format!("{id} /api/health answered {other:?}")),
            }
        })
        .map_err(|e| format!("set-up: {e}"))?;
        Ok(Up {
            id,
            proc_,
            http: http_port,
        })
    }

    /// Model column: a creates M, any other node joins it by id.
    fn host(&mut self, node: &Up) -> Result<(), String> {
        let Column::Model { digest, .. } = self.column else {
            return Ok(());
        };
        let body = match &self.model {
            None => json!({ "metamodel_id": digest }),
            Some(m) => json!({ "model_id": m, "metamodel_id": digest }),
        };
        let (status, answer) = http(node.http, "POST", "/api/models", Some(&body.to_string()))?;
        if !(200..300).contains(&status) {
            return Err(format!(
                "set-up: {} registering answered {status}: {answer}",
                node.id
            ));
        }
        if self.model.is_none() {
            self.model = answer["model_id"].as_str().map(str::to_string);
        }
        Ok(())
    }

    /// The write of `key`, answered success or not.
    fn try_write(&self, node: &Up, key: &str) -> Result<(bool, Value), String> {
        let (path, body) = match self.column {
            Column::Netstack { .. } => ("/api/op".to_string(), json!({ "Add": key })),
            Column::Model { ops, .. } => (
                format!("/api/model/{}/op", self.model.as_deref().unwrap_or("")),
                ops[key].clone(),
            ),
        };
        let (status, answer) = http(node.http, "POST", &path, Some(&body.to_string()))?;
        Ok((status == 200 && answer["success"] == json!(true), answer))
    }

    fn write(&self, node: &Up, key: &str) -> Result<(), String> {
        match self.try_write(node, key)? {
            (true, _) => Ok(()),
            (false, answer) => Err(format!("set-up: {} refused {key}: {answer}", node.id)),
        }
    }

    /// The keys a node's state holds, sorted.
    fn keys(&self, node: &Up) -> Result<Vec<String>, String> {
        let path = match self.column {
            Column::Netstack { .. } => "/api/state".to_string(),
            Column::Model { .. } => {
                format!("/api/model/{}/state", self.model.as_deref().unwrap_or(""))
            }
        };
        let (status, state) = http(node.http, "GET", &path, None)?;
        if status != 200 {
            return Err(format!("{} GET {path} answered {status}: {state}", node.id));
        }
        let mut keys: Vec<String> = match &state {
            Value::Array(items) => items
                .iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect(),
            Value::Object(map) => map.keys().cloned().collect(),
            _ => Vec::new(),
        };
        keys.sort();
        Ok(keys)
    }

    /// Every node serves exactly `want` within LIMIT; on failure, what each served.
    fn converge(&self, nodes: &[&Up], want: &[&str]) -> Result<(), String> {
        let want: Vec<String> = want.iter().map(|s| s.to_string()).collect();
        until(LIMIT, || {
            for node in nodes {
                let got = self.keys(node)?;
                if got != want {
                    return Err(format!("{} serves {got:?}", node.id));
                }
            }
            Ok(())
        })
        .map_err(|_| {
            let views: Vec<String> = nodes
                .iter()
                .map(|n| format!("{} {:?}", n.id, self.keys(n).unwrap_or_default()))
                .collect();
            format!(
                "not converged on {want:?} after {LIMIT:?}: {}",
                views.join(", ")
            )
        })
    }

    /// Model column: M's stability counters on `node`, kept under `label`.
    fn record(&mut self, label: &str, node: &Up) {
        if !matches!(self.column, Column::Model { .. }) {
            return;
        }
        let path = format!("/api/model/{}/metrics", self.model.as_deref().unwrap_or(""));
        let m = http(node.http, "GET", &path, None)
            .map(|(_, m)| m)
            .unwrap_or(Value::Null);
        let keep = [
            "stable_version",
            "retained_ops",
            "delivered_ops",
            "known_replicas",
            "pending_ops",
        ];
        let picked: Map<String, Value> = keep
            .iter()
            .map(|k| (k.to_string(), m[*k].clone()))
            .collect();
        self.facts
            .insert(format!("{label}/{}", node.id), Value::Object(picked));
    }

    fn mesh(&self, nodes: &[&Up]) -> Result<(), String> {
        let pairs: Vec<(&str, u16)> = nodes.iter().map(|n| (n.id, n.http)).collect();
        peers_are(&pairs, "Connected").map_err(|e| format!("set-up: mesh: {e}"))
    }

    fn pause(&self, a: &Up, b: &Up, c: &Up, verb: &str) -> Result<(), String> {
        for (node, path) in [
            (a, format!("/api/{verb}/c")),
            (b, format!("/api/{verb}/c")),
            (c, format!("/api/{verb}-all")),
        ] {
            let (status, answer) = http(node.http, "POST", &path, None)?;
            if status != 200 || answer["success"] == json!(false) {
                return Err(format!(
                    "set-up: {} POST {path} answered {status}: {answer}",
                    node.id
                ));
            }
        }
        Ok(())
    }
}

/// All three online; then twice, c and the others pause each other while each
/// writes one op, and resume.
fn online_then_paused(run: &mut Run, boot_bin: &Path) -> Result<(), String> {
    let _boot = bootnode(boot_bin, &run.dir, run.boot_port, "bootnode");
    let (a, b, c) = (run.start("a")?, run.start("b")?, run.start("c")?);
    run.mesh(&[&a, &b, &c])?;
    for n in [&a, &b, &c] {
        run.host(n)?;
    }
    let mut want: Vec<String> = Vec::new();
    for (n, k) in [(&a, "a1"), (&b, "b1"), (&c, "c1")] {
        if run.model.is_some() && n.id != "a" {
            // A joiner writes once it holds M's opening operation.
            until(LIMIT, || {
                if run.try_write(n, k)?.0 {
                    Ok(())
                } else {
                    Err("no table yet".into())
                }
            })
            .map_err(|e| format!("set-up: {} never wrote: {e}", n.id))?;
        } else {
            run.write(n, k)?;
        }
        want.push(k.to_string());
    }
    run.converge(&[&a, &b, &c], &refs(&want))?;
    run.record("online", &a);
    for round in ["2", "3"] {
        run.pause(&a, &b, &c, "pause")?;
        for n in [&a, &b, &c] {
            let k = format!("{}{round}", n.id);
            run.write(n, &k)?;
            want.push(k);
        }
        thread::sleep(Duration::from_secs(2));
        run.record(&format!("paused{round}"), &a);
        run.record(&format!("paused{round}"), &c);
        run.pause(&a, &b, &c, "resume")?;
        want.sort();
        run.converge(&[&a, &b, &c], &refs(&want))
            .map_err(|e| format!("round {round}: {e}"))?;
        run.record(&format!("returned{round}"), &a);
    }
    for mut n in [a, b, c] {
        n.proc_.alive()?;
    }
    Ok(())
}

/// a and b write; c starts afterwards holding nothing and catches up; then
/// writes.
fn fresh_late_joiner(run: &mut Run, boot_bin: &Path) -> Result<(), String> {
    let _boot = bootnode(boot_bin, &run.dir, run.boot_port, "bootnode");
    let (a, b) = (run.start("a")?, run.start("b")?);
    run.mesh(&[&a, &b])?;
    run.host(&a)?;
    run.host(&b)?;
    run.write(&a, "a1")?;
    run.converge(&[&a, &b], &["a1"])?;
    run.write(&b, "b1")?;
    run.converge(&[&a, &b], &["a1", "b1"])?;
    thread::sleep(Duration::from_secs(2));
    run.record("before_c", &a);
    run.record("before_c", &b);
    let c = run.start("c")?;
    run.mesh(&[&a, &b, &c])?;
    run.host(&c)?;
    run.converge(&[&a, &b, &c], &["a1", "b1"])?;
    run.write(&c, "c1")?;
    run.converge(&[&a, &b, &c], &["a1", "b1", "c1"])?;
    run.record("end", &a);
    run.record("end", &c);
    Ok(())
}

/// a and b write; the bootnode stops; c starts, finds nobody and writes c1
/// (model column: tries to); the bootnode returns on its port.
fn late_joiner_with_history(run: &mut Run, boot_bin: &Path) -> Result<(), String> {
    let mut boot = bootnode(boot_bin, &run.dir, run.boot_port, "bootnode");
    let (a, b) = (run.start("a")?, run.start("b")?);
    run.mesh(&[&a, &b])?;
    run.host(&a)?;
    run.host(&b)?;
    run.write(&a, "a1")?;
    run.converge(&[&a, &b], &["a1"])?;
    run.write(&b, "b1")?;
    run.converge(&[&a, &b], &["a1", "b1"])?;
    let _ = boot.child.kill();
    let _ = boot.child.wait();
    let c = run.start("c")?;
    run.host(&c)?;
    thread::sleep(Duration::from_secs(2));
    let (wrote, answer) = run.try_write(&c, "c1")?;
    run.facts.insert(
        "c_offline_write".into(),
        json!({ "success": wrote, "answer": answer }),
    );
    let c_alone = run.keys(&c)?;
    run.facts.insert("c_alone_serves".into(), json!(c_alone));
    run.record("before_return", &a);
    run.record("before_return", &b);
    run.record("before_return", &c);
    let _boot = bootnode(boot_bin, &run.dir, run.boot_port, "bootnode-again");
    run.mesh(&[&a, &b, &c])?;
    let want: &[&str] = if wrote {
        &["a1", "b1", "c1"]
    } else {
        &["a1", "b1"]
    };
    let verdict = run.converge(&[&a, &b, &c], want);
    run.record("after_return", &a);
    run.record("after_return", &c);
    verdict?;
    if !wrote {
        run.write(&c, "c1")?;
        run.converge(&[&a, &b, &c], &["a1", "b1", "c1"])?;
    }
    Ok(())
}

fn refs(v: &[String]) -> Vec<&str> {
    v.iter().map(String::as_str).collect()
}

type Schedule = fn(&mut Run, &Path) -> Result<(), String>;

fn main() {
    let node_bin = var("NW34_NODE_BIN");
    let model_bin = var("NW34_MODEL_NODE_BIN");
    let boot_bin = var("NW34_BOOTNODE_BIN");
    let dir = var("NW34_DIR");
    let facts_path = var("NW34_FACTS");
    let metamodels = var("NW34_METAMODEL_DIR");
    let model: Value = serde_json::from_str(
        &fs::read_to_string(var("NW34_MODEL_OPS")).unwrap_or_else(|e| panic!("set-up: {e}")),
    )
    .unwrap_or_else(|e| panic!("set-up: NW34_MODEL_OPS: {e}"));
    let (ops, digest) = (
        model["ops"].clone(),
        model["digest"].as_str().unwrap_or_default().to_string(),
    );
    let only: Vec<String> = std::env::var("NW34_ONLY")
        .map(|s| s.split(',').map(String::from).collect())
        .unwrap_or_default();
    let columns: Vec<(&str, Column, &Path)> = vec![
        (
            "netstack/discovery",
            Column::Netstack { members: false },
            node_bin.as_path(),
        ),
        (
            "netstack/members",
            Column::Netstack { members: true },
            node_bin.as_path(),
        ),
        (
            "model_node/discovery",
            Column::Model {
                ops,
                digest,
                metamodels,
            },
            model_bin.as_path(),
        ),
    ];
    let schedules: [(&str, Schedule); 3] = [
        ("online_then_paused", online_then_paused),
        ("fresh_late_joiner", fresh_late_joiner),
        ("late_joiner_with_history", late_joiner_with_history),
    ];
    let mut all = Map::new();
    let mut failed = false;
    for (name, column, bin) in &columns {
        for (schedule, f) in schedules {
            let tag = format!("{name} {schedule}");
            if !only.is_empty() && !only.iter().any(|o| tag.contains(o.as_str())) {
                continue;
            }
            let mut run = Run {
                column,
                bin,
                dir: dir.join(name.replace('/', "-")).join(schedule),
                boot_port: free_port(),
                closed: free_port(),
                model: None,
                facts: Map::new(),
            };
            let started = Instant::now();
            let verdict = f(&mut run, &boot_bin);
            let mut facts = run.facts;
            facts.insert("seconds".into(), json!(started.elapsed().as_secs()));
            match &verdict {
                Ok(()) => println!("NW34 {tag} PASS"),
                Err(why) if why.starts_with("set-up:") => {
                    println!("NW34 {tag} SETUP: {why}");
                    std::process::exit(2);
                }
                Err(why) => {
                    failed = true;
                    println!("NW34 {tag} FAIL: {why}");
                }
            }
            facts.insert(
                "verdict".into(),
                json!(verdict.err().unwrap_or_else(|| "PASS".into())),
            );
            all.insert(tag, Value::Object(facts));
        }
    }
    let text = serde_json::to_string_pretty(&Value::Object(all)).expect("facts serialize");
    fs::write(&facts_path, text).unwrap_or_else(|e| panic!("set-up: {e}"));
    if failed {
        std::process::exit(1);
    }
    println!("NW34 E2E OK");
}
