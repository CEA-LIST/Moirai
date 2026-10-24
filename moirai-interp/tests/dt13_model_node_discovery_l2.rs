//! DT.13 oracle, clause 8 at one `model_node` process (L2): an ungoverned
//! `model_node` registers with a bootnode exactly as before, its id and its
//! advertised address and no membership head (vault `spec/items/DT.13.md`).
//! The governed half of the clause is in process
//! (`moirai-network/tests/dt13_discovery.rs`) and, for `model_node`'s
//! configuration line, a static check of `tests/dt13/oracle.sh`.
//!
//! The node binary is `MOIRAI_E2E_INTERP_NODE_BIN` or the one this tree builds
//! (`cargo build -p moirai-interp --features network --example model_node`).
//! A missing binary prints `E2E-SKIP` and fails: a skip is not a pass.
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-interp --features network --test dt13_model_node_discovery_l2 -- --test-threads=1 --nocapture
//! ```

use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

use serde_json::Value;

const REPLICA_ID: &str = "dt13-ungoverned";
const ADVERTISE: &str = "127.0.0.1:19999";
const LOG_ID: &str = "d13d13d13d13d13d13d13d13d13d13d1";

fn node_binary() -> Result<PathBuf, String> {
    if let Ok(raw) = std::env::var("MOIRAI_E2E_INTERP_NODE_BIN") {
        let path = PathBuf::from(&raw);
        return if path.is_file() {
            Ok(path)
        } else {
            Err(format!(
                "MOIRAI_E2E_INTERP_NODE_BIN points at `{raw}`, which is not a file"
            ))
        };
    }
    let built =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../target/debug/examples/model_node");
    if built.is_file() {
        Ok(built)
    } else {
        Err(format!("no `model_node` at {}", built.display()))
    }
}

struct Killed(Child);

impl Drop for Killed {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A directory that answers every request with an empty roster and records
/// each request's path and JSON body.
fn directory() -> (String, Arc<Mutex<Vec<(String, Value)>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("DT.13 HARNESS ERROR bootnode: bind");
    let port = listener
        .local_addr()
        .expect("DT.13 HARNESS ERROR bootnode: addr")
        .port();
    let seen: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let record = Arc::clone(&seen);
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
            let Ok(clone) = stream.try_clone() else {
                continue;
            };
            let mut reader = BufReader::new(clone);
            let mut request_line = String::new();
            if reader.read_line(&mut request_line).is_err() {
                continue;
            }
            let mut length = 0usize;
            loop {
                let mut header = String::new();
                if reader.read_line(&mut header).is_err() {
                    break;
                }
                let trimmed = header.trim_end();
                if trimmed.is_empty() {
                    break;
                }
                if let Some((name, value)) = trimmed.split_once(':') {
                    if name.eq_ignore_ascii_case("content-length") {
                        length = value.trim().parse().unwrap_or(0);
                    }
                }
            }
            let mut body = vec![0u8; length];
            let _ = reader.read_exact(&mut body);
            let path = request_line
                .split_whitespace()
                .nth(1)
                .unwrap_or("")
                .to_owned();
            if let Ok(mut seen) = record.lock() {
                seen.push((path, serde_json::from_slice(&body).unwrap_or(Value::Null)));
            }
            let answer = r#"{"peers":[],"epoch":0}"#;
            let _ = write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                answer.len(),
                answer
            );
            let _ = stream.flush();
        }
    });
    (format!("http://127.0.0.1:{port}"), seen)
}

#[test]
fn dt13_n_an_ungoverned_model_node_registers_as_before() {
    let binary = match node_binary() {
        Ok(binary) => binary,
        Err(why) => {
            println!("E2E-SKIP dt13_n: {why}");
            panic!("DT.13 model_node scenario skipped: {why}");
        }
    };
    let (url, seen) = directory();
    let scratch = std::env::var_os("DT13_SCRATCH")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir)
        .join(format!("dt13-node-{}", std::process::id()));
    fs::create_dir_all(&scratch).expect("DT.13 HARNESS ERROR scratch");
    let log = scratch.join("node.log");
    let out = fs::File::create(&log).expect("DT.13 HARNESS ERROR log");
    let err = out.try_clone().expect("DT.13 HARNESS ERROR log");
    let mut command = Command::new(&binary);
    for var in [
        "PEERS",
        "PEERS_FILE",
        "PORTS_FILE",
        "DASHBOARD_URL",
        "METAMODEL_PATH",
        "METAMODEL_DIR",
        "HTTP_PORT",
        "HTTP_BIND_ADDR",
        "HTTP_ALLOWED_ORIGINS",
    ] {
        command.env_remove(var);
    }
    let child = command
        .current_dir(&scratch)
        .env("REPLICA_ID", REPLICA_ID)
        .env("LISTEN_PORT", "0")
        .env("LOG_ID", LOG_ID)
        .env("PEERS", "")
        .env("BOOTNODE_URL", &url)
        .env("SESSION_ID", "dt13")
        .env("ADVERTISE_ADDR", ADVERTISE)
        .env("RECONCILE_SECS", "1")
        // NW.20 pin P-02 (vault spec/items/NW.20.md, section 4): discovery
        // through the bootnode is TCP's, and a node under Zenoh refuses
        // BOOTNODE_URL.
        .env("MOIRAI_TRANSPORT", "tcp")
        .stdin(Stdio::null())
        .stdout(Stdio::from(out))
        .stderr(Stdio::from(err))
        .spawn()
        .expect("DT.13 HARNESS ERROR spawn model_node");
    let _node = Killed(child);

    let deadline = Instant::now() + Duration::from_secs(30);
    let body = loop {
        let found = seen.lock().ok().and_then(|seen| {
            seen.iter()
                .find(|(path, _)| path == "/session/dt13/register")
                .map(|(_, body)| body.clone())
        });
        if let Some(body) = found {
            break Some(body);
        }
        if Instant::now() >= deadline {
            break None;
        }
        thread::sleep(Duration::from_millis(100));
    };
    let mut failed = Vec::new();
    let mut check = |id: &str, ok: bool, detail: String| {
        println!(
            "DT.13 CHECK n {id} {} {detail}",
            if ok { "PASS" } else { "FAIL" }
        );
        if !ok {
            failed.push(id.to_owned());
        }
    };
    check(
        "N-1-registered",
        body.is_some(),
        format!(
            "a register request reached the directory within 30 s; node log {}",
            log.display()
        ),
    );
    let body = body.unwrap_or(Value::Null);
    check(
        "N-2-id-and-address",
        body.get("id").and_then(Value::as_str) == Some(REPLICA_ID)
            && body.get("addr").and_then(Value::as_str) == Some(ADVERTISE),
        format!("the body names the replica and its address: {body}"),
    );
    check(
        "N-3-no-head",
        body.get("head").is_none_or(Value::is_null),
        format!(
            "an ungoverned model_node presents no membership head: {:?}",
            body.get("head")
        ),
    );
    if failed.is_empty() {
        println!("DT.13 CASE n: PASS (3 checks)");
    } else {
        println!("DT.13 CASE n: FAIL ({})", failed.join(" "));
        panic!("DT.13 case n failed: {}", failed.join(" "));
    }
}
