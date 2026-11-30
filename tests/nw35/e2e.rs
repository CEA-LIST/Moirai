//! NW.35 end to end (vault spec/items/NW.35.md): join before write for a TCP
//! node started by moirai_netstack_start::run with BOOTNODE_URL and no PEERS
//! (NW35_NODE_BIN: tests/nw31k/node.rs, the start crate's bootnode feature,
//! moirai-netstack-crdt's add-wins set on the default log). NW35_BOOTNODE_BIN
//! is this lane's moirai-bootnode; the gate runs this binary in a network
//! namespace with only loopback (unshare -rn).
//!
//! Schedules, each printed "NW35 <schedule> PASS" or "NW35 <schedule> FAIL: <why>":
//! - lone_first_node: alone in its session, a node's write is accepted within
//!   5 s of its health answer.
//! - offline_write_refused: a and b write; the bootnode stops; c starts and
//!   finds nobody; its write is refused with a cause naming the join, which its
//!   log also carries; the bootnode returns; all three serve a1, b1 within 30 s;
//!   c's next write is accepted at once; all three serve a1, b1, c1.
//! - joiner_with_silent_peer: a writes a1 and is stopped (SIGSTOP); c's first
//!   roster names a; c's writes 1.5 s and 3 s later are refused naming the
//!   join; a continues (SIGCONT); a and c converge on a1 then a1, c1.
//! - joiner_leaves_before_b_hears: a and b write; b leaves the bootnode
//!   session and a and b pause each other; c joins through a, writes c1 and,
//!   once a lists c (10 s at most, else set-up), goes offline while b still
//!   serves a1, b1; a and b resume and each write
//!   twice; c returns; all three serve the seven keys within 30 s.
//! - ungated_nodes_write_at_once: a node with PEERS (and BOOTNODE_URL at a
//!   closed port) and a node with neither write at their first attempt.
//! Facts to NW35_FACTS. Exit 0 when every schedule passes (last line
//! "NW35 E2E OK"), 1 when one fails, 2 on a set-up failure ("set-up:").

use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Map, Value, json};

const LOG_ID: &str = "00000000000000000000000000003500";
const LIMIT: Duration = Duration::from_secs(30);
const SESSION: &str = "nw35";

struct Proc {
    id: String,
    child: Child,
    log: PathBuf,
    ports: PathBuf,
}

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = Command::new("kill")
            .args(["-CONT", &self.child.id().to_string()])
            .status();
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn var(name: &str) -> PathBuf {
    std::env::var_os(name)
        .map(PathBuf::from)
        .unwrap_or_else(|| panic!("set-up: {name} is not set"))
}

/// A program on a cleared environment (PATH kept), PORTS_FILE and LISTEN_PORT=0, then env.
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
    fn text(&self) -> String {
        fs::read_to_string(&self.log).unwrap_or_default()
    }

    fn tail(&self) -> String {
        let text = self.text();
        let lines: Vec<&str> = text.lines().collect();
        lines[lines.len().saturating_sub(15)..].join("\n")
    }

    /// The http_port from the ports file.
    fn http_port(&mut self) -> Result<u16, String> {
        let deadline = Instant::now() + LIMIT;
        loop {
            match fs::read_to_string(&self.ports) {
                Ok(text) => {
                    if let Ok(v) = serde_json::from_str::<Value>(&text) {
                        return Ok(v["http_port"].as_u64().unwrap_or(0) as u16);
                    }
                }
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(format!("{}'s PORTS_FILE: {e}", self.id)),
            }
            if let Ok(Some(status)) = self.child.try_wait() {
                return Err(format!(
                    "{} exited with {status}:\n{}",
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

    fn signal(&self, sig: &str) -> Result<(), String> {
        let ok = Command::new("kill")
            .args([sig, &self.child.id().to_string()])
            .status()
            .is_ok_and(|s| s.success());
        if ok {
            Ok(())
        } else {
            Err(format!("set-up: kill {sig} {}", self.id))
        }
    }
}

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

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .unwrap_or_else(|e| panic!("set-up: {e}"))
        .port()
}

struct Up {
    id: &'static str,
    proc_: Proc,
    http: u16,
}

struct Run {
    bin: PathBuf,
    boot_bin: PathBuf,
    dir: PathBuf,
    boot_port: u16,
    facts: Map<String, Value>,
}

impl Run {
    fn bootnode(&self, name: &str) -> Result<Proc, String> {
        let mut boot = spawn(
            &self.boot_bin,
            &self.dir,
            name,
            &[("BOOTNODE_PORT", self.boot_port.to_string())],
        );
        until(LIMIT, || {
            match http(self.boot_port, "GET", "/health", None)? {
                (200, _) => Ok(()),
                other => Err(format!("/health answered {other:?}")),
            }
        })
        .map_err(|e| format!("set-up: the bootnode never answered: {e}\n{}", boot.tail()))?;
        let _ = boot.child.try_wait();
        Ok(boot)
    }

    /// A TCP node on the item's log, BOOTNODE_URL at this run's bootnode unless
    /// the extra variables set it (or NO_BOOTNODE, which is not passed on).
    fn start(&self, id: &'static str, extra: &[(&str, String)]) -> Result<Up, String> {
        let mut env = vec![
            ("REPLICA_ID", id.to_string()),
            ("HTTP_PORT", "0".to_string()),
            ("HTTP_BIND_ADDR", "127.0.0.1".to_string()),
            ("LOG_ID", LOG_ID.to_string()),
            ("MOIRAI_TRANSPORT", "tcp".to_string()),
            ("HOSTNAME", "127.0.0.1".to_string()),
            ("SESSION_ID", SESSION.to_string()),
            ("RECONCILE_SECS", "1".to_string()),
        ];
        if !extra
            .iter()
            .any(|(k, _)| *k == "BOOTNODE_URL" || *k == "NO_BOOTNODE")
        {
            env.push((
                "BOOTNODE_URL",
                format!("http://127.0.0.1:{}", self.boot_port),
            ));
        }
        env.extend(extra.iter().filter(|(k, _)| *k != "NO_BOOTNODE").cloned());
        let mut proc_ = spawn(&self.bin, &self.dir, id, &env);
        let http_port = proc_.http_port().map_err(|e| format!("set-up: {e}"))?;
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

    /// POST /api/op {"Add": key}: accepted or not, and the answer.
    fn try_write(&self, node: &Up, key: &str) -> Result<(bool, Value), String> {
        let (status, answer) = http(
            node.http,
            "POST",
            "/api/op",
            Some(&json!({ "Add": key }).to_string()),
        )?;
        Ok((status == 200 && answer["success"] == json!(true), answer))
    }

    /// Retry a write until accepted (LIMIT); every refusal on the way must name the join.
    fn write(&mut self, node: &Up, key: &str) -> Result<(), String> {
        let mut refusals = 0;
        let deadline = Instant::now() + LIMIT;
        loop {
            let (ok, answer) = self.try_write(node, key)?;
            if ok {
                self.facts
                    .insert(format!("{}/{key}/refusals", node.id), json!(refusals));
                return Ok(());
            }
            join_refusal(node, &answer)?;
            refusals += 1;
            if Instant::now() > deadline {
                return Err(format!(
                    "{} never accepted {key} in {LIMIT:?}: {answer}",
                    node.id
                ));
            }
            thread::sleep(Duration::from_millis(100));
        }
    }

    fn keys(&self, node: &Up) -> Result<Vec<String>, String> {
        let (status, state) = http(node.http, "GET", "/api/state", None)?;
        if status != 200 {
            return Err(format!(
                "{} GET /api/state answered {status}: {state}",
                node.id
            ));
        }
        let mut keys: Vec<String> = state
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default();
        keys.sort();
        Ok(keys)
    }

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

    /// Every pair lists the other Connected on GET /api/peers.
    fn mesh(&self, nodes: &[&Up]) -> Result<(), String> {
        until(LIMIT, || {
            for n in nodes {
                for other in nodes.iter().filter(|o| o.id != n.id) {
                    if peer_status(n, other.id)? != Some(json!("Connected")) {
                        return Err(format!("{} does not list {} Connected", n.id, other.id));
                    }
                }
            }
            Ok(())
        })
        .map_err(|e| format!("set-up: mesh: {e}"))
    }

    fn post(&self, node: &Up, path: &str) -> Result<(), String> {
        let (status, answer) = http(node.http, "POST", path, None)?;
        if status != 200 || answer["success"] == json!(false) {
            return Err(format!(
                "set-up: {} POST {path} answered {status}: {answer}",
                node.id
            ));
        }
        Ok(())
    }

    /// The ids in the bootnode's roster for the session.
    fn roster(&self) -> Result<Vec<String>, String> {
        let (_, r) = http(
            self.boot_port,
            "GET",
            &format!("/session/{SESSION}/peers"),
            None,
        )?;
        Ok(r["peers"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|p| p["id"].as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default())
    }
}

fn peer_status(node: &Up, peer: &str) -> Result<Option<Value>, String> {
    let (_, peers) = http(node.http, "GET", "/api/peers", None)?;
    Ok(peers["peers"]
        .as_array()
        .and_then(|l| l.iter().find(|p| p["id"] == json!(peer)))
        .map(|p| p["status"].clone()))
}

/// Waits, 10 s at most, until `node` lists `peer` on GET /api/peers.
fn listed(node: &Up, peer: &str) -> Result<(), String> {
    until(Duration::from_secs(10), || match peer_status(node, peer)? {
        Some(_) => Ok(()),
        None => Err(format!("{} does not list {peer}", node.id)),
    })
    .map_err(|e| format!("set-up: waited 10 s for {} to list {peer}: {e}", node.id))
}

/// A refused write: its answer carries a cause naming the join ("join" in any
/// case), and that cause is, verbatim, part of a line of the node's log.
fn join_refusal(node: &Up, answer: &Value) -> Result<(), String> {
    if answer["success"] == json!(true) {
        return Err(format!(
            "{}'s write was accepted, not refused: {answer}",
            node.id
        ));
    }
    let cause = ["message", "error"]
        .iter()
        .find_map(|k| answer[*k].as_str())
        .unwrap_or("")
        .to_string();
    if !cause.to_lowercase().contains("join") {
        return Err(format!(
            "{}'s refusal does not name the join: {answer}",
            node.id
        ));
    }
    thread::sleep(Duration::from_millis(200));
    if !node.proc_.text().contains(&cause) {
        return Err(format!(
            "{}'s log does not carry the refusal {cause:?}",
            node.id
        ));
    }
    Ok(())
}

fn lone_first_node(run: &mut Run) -> Result<(), String> {
    let _boot = run.bootnode("bootnode")?;
    let a = run.start("a", &[])?;
    let started = Instant::now();
    let mut refusals = 0;
    loop {
        let (ok, answer) = run.try_write(&a, "a1")?;
        if ok {
            break;
        }
        join_refusal(&a, &answer)?;
        refusals += 1;
        if started.elapsed() > Duration::from_secs(5) {
            return Err(format!(
                "a, alone in its session, was refused for 5 s: {answer}"
            ));
        }
        thread::sleep(Duration::from_millis(100));
    }
    run.facts.insert(
        "a1".into(),
        json!({ "refusals": refusals, "ms": started.elapsed().as_millis() as u64 }),
    );
    run.converge(&[&a], &["a1"])
}

fn offline_write_refused(run: &mut Run) -> Result<(), String> {
    let mut boot = run.bootnode("bootnode")?;
    let (a, b) = (run.start("a", &[])?, run.start("b", &[])?);
    run.mesh(&[&a, &b])?;
    run.write(&a, "a1")?;
    run.write(&b, "b1")?;
    run.converge(&[&a, &b], &["a1", "b1"])?;
    let _ = boot.child.kill();
    let _ = boot.child.wait();
    let c = run.start("c", &[])?;
    thread::sleep(Duration::from_secs(2));
    let (wrote, answer) = run.try_write(&c, "c1")?;
    run.facts.insert(
        "c_offline_write".into(),
        json!({ "success": wrote, "answer": answer }),
    );
    join_refusal(&c, &answer)?;
    let alone = run.keys(&c)?;
    if !alone.is_empty() {
        return Err(format!(
            "c serves {alone:?} after its offline write was refused"
        ));
    }
    let _boot = run.bootnode("bootnode-again")?;
    run.mesh(&[&a, &b, &c])?;
    run.converge(&[&a, &b, &c], &["a1", "b1"])?;
    let (wrote, answer) = run.try_write(&c, "c1")?;
    if !wrote {
        return Err(format!(
            "c serves a1, b1 (it has joined) but its write was refused: {answer}"
        ));
    }
    run.converge(&[&a, &b, &c], &["a1", "b1", "c1"])
}

fn joiner_with_silent_peer(run: &mut Run) -> Result<(), String> {
    let _boot = run.bootnode("bootnode")?;
    let a = run.start("a", &[])?;
    run.write(&a, "a1")?;
    a.proc_.signal("-STOP")?;
    let c = run.start("c", &[])?;
    let outcome = (|| {
        until(LIMIT, || match peer_status(&c, "a")? {
            Some(_) => Ok(()),
            None => Err("c does not list a".to_string()),
        })
        .map_err(|e| format!("set-up: c never heard of a from the bootnode: {e}"))?;
        for (i, wait) in [1500u64, 1500].iter().enumerate() {
            thread::sleep(Duration::from_millis(*wait));
            let (wrote, answer) = run.try_write(&c, "c1")?;
            run.facts.insert(
                format!("c_write_{i}"),
                json!({ "success": wrote, "answer": answer }),
            );
            join_refusal(&c, &answer).map_err(|e| {
                format!("while a, the only peer c's roster names, was stopped: {e}")
            })?;
        }
        Ok::<(), String>(())
    })();
    a.proc_.signal("-CONT")?;
    outcome?;
    run.converge(&[&a, &c], &["a1"])?;
    run.write(&c, "c1")?;
    run.converge(&[&a, &c], &["a1", "c1"])
}

fn joiner_leaves_before_b_hears(run: &mut Run) -> Result<(), String> {
    let _boot = run.bootnode("bootnode")?;
    let (a, b) = (run.start("a", &[])?, run.start("b", &[])?);
    run.mesh(&[&a, &b])?;
    run.write(&a, "a1")?;
    run.write(&b, "b1")?;
    run.converge(&[&a, &b], &["a1", "b1"])?;
    run.post(&b, "/api/leave")?;
    until(LIMIT, || match run.roster()? {
        r if r.iter().any(|id| id == "b") => Err(format!("roster still names b: {r:?}")),
        _ => Ok(()),
    })
    .map_err(|e| format!("set-up: {e}"))?;
    run.post(&a, "/api/pause/b")?;
    run.post(&b, "/api/pause-all")?;
    let c = run.start("c", &[])?;
    run.write(&c, "c1")?;
    run.converge(&[&a], &["a1", "b1", "c1"])?;
    if peer_status(&c, "b")?.is_some() {
        return Err("set-up: c reached b, so it did not join through a only".into());
    }
    // a learns c's address from the roster at its next reconcile; pausing c before then fails.
    listed(&a, "c")?;
    run.post(&c, "/api/pause-all")?;
    run.post(&a, "/api/pause/c")?;
    let b_then = run.keys(&b)?;
    run.facts.insert("b_when_c_left".into(), json!(b_then));
    if b_then != ["a1", "b1"] {
        return Err(format!(
            "set-up: b serves {b_then:?} when c goes offline, not a1, b1"
        ));
    }
    run.post(&a, "/api/resume/b")?;
    run.post(&b, "/api/resume-all")?;
    for (n, k) in [(&a, "a2"), (&b, "b2"), (&a, "a3"), (&b, "b3")] {
        run.write(n, k)?;
    }
    run.post(&c, "/api/resume-all")?;
    run.post(&a, "/api/resume/c")?;
    run.converge(&[&a, &b, &c], &["a1", "a2", "a3", "b1", "b2", "b3", "c1"])
}

fn ungated_nodes_write_at_once(run: &mut Run) -> Result<(), String> {
    let closed = free_port();
    let x = run.start(
        "x",
        &[
            ("BOOTNODE_URL", format!("http://127.0.0.1:{closed}")),
            ("PEERS", format!("y:127.0.0.1:{closed}")),
        ],
    )?;
    let z = run.start("z", &[("NO_BOOTNODE", String::new())])?;
    for (n, k) in [(&x, "x1"), (&z, "z1")] {
        let (ok, answer) = run.try_write(n, k)?;
        run.facts.insert(
            format!("{}_first_write", n.id),
            json!({ "success": ok, "answer": answer }),
        );
        if !ok {
            return Err(format!("{}'s first write was refused: {answer}", n.id));
        }
    }
    Ok(())
}

type Schedule = fn(&mut Run) -> Result<(), String>;

fn main() {
    let (bin, boot_bin, dir, facts_path) = (
        var("NW35_NODE_BIN"),
        var("NW35_BOOTNODE_BIN"),
        var("NW35_DIR"),
        var("NW35_FACTS"),
    );
    let schedules: [(&str, Schedule); 5] = [
        ("lone_first_node", lone_first_node),
        ("offline_write_refused", offline_write_refused),
        ("joiner_with_silent_peer", joiner_with_silent_peer),
        ("joiner_leaves_before_b_hears", joiner_leaves_before_b_hears),
        ("ungated_nodes_write_at_once", ungated_nodes_write_at_once),
    ];
    let (mut all, mut failed) = (Map::new(), false);
    for (name, f) in schedules {
        let mut run = Run {
            bin: bin.clone(),
            boot_bin: boot_bin.clone(),
            dir: dir.join(name),
            boot_port: free_port(),
            facts: Map::new(),
        };
        let started = Instant::now();
        let verdict = f(&mut run);
        let mut facts = run.facts;
        facts.insert("seconds".into(), json!(started.elapsed().as_secs()));
        match &verdict {
            Ok(()) => println!("NW35 {name} PASS"),
            Err(why) if why.starts_with("set-up:") => {
                println!("NW35 {name} SETUP: {why}");
                std::process::exit(2);
            }
            Err(why) => {
                failed = true;
                println!("NW35 {name} FAIL: {why}");
            }
        }
        facts.insert(
            "verdict".into(),
            json!(verdict.err().unwrap_or_else(|| "PASS".into())),
        );
        all.insert(name.to_string(), Value::Object(facts));
    }
    let text = serde_json::to_string_pretty(&Value::Object(all)).expect("facts serialize");
    fs::write(&facts_path, text).unwrap_or_else(|e| panic!("set-up: {e}"));
    if failed {
        std::process::exit(1);
    }
    println!("NW35 E2E OK");
}
