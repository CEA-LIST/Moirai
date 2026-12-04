//! NW.49 end to end (vault spec/items/NW.49.md): a model_node waiting for the
//! state of a model refuses a state answer from a peer it never asked, and
//! still takes the state of the donor it asked. Two model_node processes on
//! TCP, governance off, and a third peer that is only a socket:
//!
//! 1. a creates a model and writes a0. The socket, as "cy", asks a for the
//!    model's state and keeps a's answer; a then writes a1.
//! 2. b starts behind a closed link to a (nw03's proxy) and joins the model by
//!    id; b's request for its state is held in the link.
//! 3. The socket connects to b and sends it the kept answer, with no Hello, so
//!    b has never met it, let alone asked it.
//! 4. The link opens; a answers b.
//!
//! Each check prints "NW49 E2E CHECK <name> PASS|FAIL: <why>":
//! - refused: within 10 s of step 3, b logs a line with "refused a state answer
//!   from <sender>" where the sender is not a, naming the model and "donor a".
//! - not_adopted: b logs no "adopted state from" line for a sender other than
//!   a, and 3 s after step 3 b does not serve a's stale document {a0}.
//! - joined: within 30 s of step 4 b logs "adopted state from a for log
//!   <model>" and serves {a0, a1}.
//! - writes: b's write b0 is accepted and a serves {a0, a1, b0} within 30 s.
//! Last line "NW49 E2E OK" when all pass. A missing binary prints E2E-SKIP and
//! returns, which the gate counts as a failure. Run it in a network namespace
//! with only loopback (tests/nw49/gate.sh does).
#![cfg(feature = "network")]

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use moirai_interp::leaf::{LeafOp, Scalar};
use moirai_interp::testing::JSON_DESCRIPTOR;
use moirai_interp::{InstanceOp, ModelOp};
use moirai_semantics::{MetamodelSemantics, from_descriptor, metamodel_digest};
use serde_json::{Value, json};

#[path = "nw02/launch.rs"]
mod launch;
#[path = "nw03/proxy.rs"]
mod proxy;

const LOG_ID: &str = "49a049a049a049a049a049a049a049a0";
const STEP: Duration = Duration::from_secs(30);
const POLL: Duration = Duration::from_millis(100);

#[test]
fn nw49_a_joiner_refuses_an_unasked_state_answer_and_joins_from_its_donor() {
    let binary = match node_binary() {
        Ok(binary) => binary,
        Err(why) => {
            eprintln!("\nE2E-SKIP nw49: {why}");
            return;
        }
    };
    println!(); // the harness's "test ... " prefix ends here, so every CHECK line starts a line
    match scenario(&binary) {
        Ok(failed) if failed.is_empty() => println!("NW49 E2E OK"),
        Ok(failed) => panic!("NW49 checks failed: {}", failed.join(", ")),
        Err(why) => panic!("NW49 HARNESS ERROR {why}"),
    }
}

fn check(failed: &mut Vec<String>, name: &str, ok: bool, why: String) {
    println!(
        "NW49 E2E CHECK {name} {}: {why}",
        if ok { "PASS" } else { "FAIL" }
    );
    if !ok {
        failed.push(name.to_string());
    }
}

fn scenario(binary: &Path) -> Result<Vec<String>, String> {
    let scratch = std::env::temp_dir().join(format!("moirai-nw49-{}", std::process::id()));
    let metamodels = scratch.join("metamodels");
    fs::create_dir_all(&metamodels).map_err(|e| e.to_string())?;
    fs::write(metamodels.join("json.json"), JSON_DESCRIPTOR).map_err(|e| e.to_string())?;
    let metamodels = metamodels.to_string_lossy().into_owned();
    let env = [
        ("LOG_ID", LOG_ID),
        ("METAMODEL_DIR", metamodels.as_str()),
        ("MOIRAI_TRANSPORT", "tcp"),
        ("HTTP_BIND_ADDR", "127.0.0.1"),
    ];
    let js = Json::new();
    let digest = metamodel_digest(&serde_json::from_str::<Value>(JSON_DESCRIPTOR).unwrap());
    let http = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|e| e.to_string())?;
    let mut failed = Vec::new();

    // ---- 1. a, its model, and a's answer to cy, kept ----
    let launched = launch::launch(binary, &scratch, &[launch::NodeSpec::new("a", &env)])?;
    let a = launched.into_iter().next().ok_or("a did not start")?;
    let a = Node {
        id: a.id,
        http: a.http,
        listen: a.listen,
        child: a.child,
        log: a.log,
    };
    await_health(&http, &a)?;
    let model = register(&http, &a, None, &digest)?;
    submit(&http, &a, &model, &js.put("a0", 'a'))?;
    let kept = ask_as_cy(a.listen, &model)?;
    submit(&http, &a, &model, &js.put("a1", 'a'))?;
    let full = json!({"a0": "a", "a1": "a"});
    until_serves(&http, &a, &model, &full)?;

    // ---- 2. b, behind a closed link to a, joins the model ----
    let link = proxy::Proxy::start(&[("a", a.listen)])?;
    let b = spawn_joiner(
        binary,
        &scratch,
        "b",
        &env,
        &format!("a:127.0.0.1:{}", link.port("a")),
    )?;
    await_health(&http, &b)?;
    register(&http, &b, Some(&model), &digest)?;
    wait_until("b to ask a for the model's state", STEP, || {
        Ok(link.first("StateRequest", &model))
    })?;

    // ---- 3. the socket hands b the kept answer, unasked ----
    let mut cy = TcpStream::connect(("127.0.0.1", b.listen)).map_err(|e| format!("dial b: {e}"))?;
    cy.write_all(format!("{kept}\n").as_bytes())
        .map_err(|e| format!("send to b: {e}"))?;
    let sent = Instant::now();
    let refusal = wait_until("b to log the refusal", Duration::from_secs(10), || {
        Ok(refusal_line(&b.log_text(), &model))
    });
    check(
        &mut failed,
        "refused",
        refusal.is_ok(),
        match &refusal {
            Ok(line) => line.clone(),
            Err(why) => format!(
                "{why}; b's lines naming the model: {}",
                naming(&b.log_text(), &model)
            ),
        },
    );
    std::thread::sleep(Duration::from_secs(3).saturating_sub(sent.elapsed()));
    let stale = json!({"a0": "a"});
    let served = state(&http, &b, &model).unwrap_or(Value::Null);
    let adopted_unasked: Vec<String> = b
        .log_text()
        .lines()
        .filter(|l| l.contains("adopted state from") && !l.contains("adopted state from a "))
        .map(str::to_string)
        .collect();
    check(
        &mut failed,
        "not_adopted",
        adopted_unasked.is_empty() && served != stale,
        format!("b serves {served}; adoption lines not from a: {adopted_unasked:?}"),
    );

    // ---- 4. the link opens; b takes a's state ----
    link.release("a");
    let adopted_line = format!("adopted state from a for log {model}");
    let joined = wait_until("b to adopt a's state", STEP, || {
        Ok(b.log_text().contains(&adopted_line).then_some(()))
    })
    .and_then(|()| until_serves(&http, &b, &model, &full));
    check(
        &mut failed,
        "joined",
        joined.is_ok(),
        match joined {
            Ok(()) => format!("b logged \"{adopted_line}\" and serves {full}"),
            Err(why) => format!(
                "{why}; b's lines naming the model: {}",
                naming(&b.log_text(), &model)
            ),
        },
    );
    let all = json!({"a0": "a", "a1": "a", "b0": "b"});
    let writes = submit(&http, &b, &model, &js.put("b0", 'b'))
        .and_then(|()| until_serves(&http, &a, &model, &all));
    check(
        &mut failed,
        "writes",
        writes.is_ok(),
        match writes {
            Ok(()) => format!("a serves {all}"),
            Err(why) => why,
        },
    );
    drop(cy);
    Ok(failed)
}

/// b's line refusing a state answer for the model from a sender that is not a.
fn refusal_line(log: &str, model: &str) -> Option<String> {
    log.lines()
        .find(|l| {
            l.contains(model)
                && l.contains("donor a")
                && l.split("refused a state answer from ")
                    .nth(1)
                    .and_then(|rest| rest.split_whitespace().next())
                    .is_some_and(|sender| sender != "a")
        })
        .map(str::to_string)
}

fn naming(log: &str, model: &str) -> String {
    let lines: Vec<&str> = log.lines().filter(|l| l.contains(model)).collect();
    lines.join(" | ").chars().take(2000).collect()
}

/// Dial a as "cy", ask for the model's state, and keep the answer's frame.
fn ask_as_cy(port: u16, model: &str) -> Result<String, String> {
    let mut s = TcpStream::connect(("127.0.0.1", port)).map_err(|e| format!("dial a: {e}"))?;
    s.set_read_timeout(Some(STEP)).map_err(|e| e.to_string())?;
    let hello = json!({"type": "Hello", "id": "cy", "metadata": "1"});
    let ask = json!({"type": "StateRequest", "id": "cy", "log_id": model});
    s.write_all(format!("{hello}\n{ask}\n").as_bytes())
        .map_err(|e| format!("ask a: {e}"))?;
    let mut reader = BufReader::new(s);
    loop {
        let mut line = String::new();
        if reader
            .read_line(&mut line)
            .map_err(|e| format!("read a: {e}"))?
            == 0
        {
            return Err("a closed the link before answering".into());
        }
        let frame: Value = serde_json::from_str(line.trim()).unwrap_or(Value::Null);
        if frame["type"] == "StateResponse" && frame["log_id"] == json!(model) {
            return Ok(line.trim().to_string());
        }
        if frame["type"] == "StateUnavailable" {
            return Err(format!("a has no state for cy: {frame}"));
        }
    }
}

// ---- nodes and HTTP, as nw03_joiner_writes_l3.rs ----

fn node_binary() -> Result<PathBuf, String> {
    match std::env::var("MOIRAI_E2E_INTERP_NODE_BIN") {
        Ok(raw) if Path::new(&raw).is_file() => Ok(PathBuf::from(raw)),
        Ok(raw) => Err(format!("MOIRAI_E2E_INTERP_NODE_BIN {raw} is not a file")),
        Err(_) => Err("MOIRAI_E2E_INTERP_NODE_BIN is not set".into()),
    }
}

struct Node {
    id: String,
    http: u16,
    listen: u16,
    child: Child,
    log: PathBuf,
}

impl Node {
    fn url(&self, path: &str) -> String {
        format!("http://127.0.0.1:{}{path}", self.http)
    }
    fn log_text(&self) -> String {
        fs::read_to_string(&self.log).unwrap_or_default()
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The joiner on ports it binds itself, its peers given once it has reported them.
fn spawn_joiner(
    binary: &Path,
    scratch: &Path,
    id: &str,
    env: &[(&str, &str)],
    peers: &str,
) -> Result<Node, String> {
    let log = scratch.join(format!("{id}.log"));
    let ports = scratch.join(format!("{id}.ports.json"));
    let peers_file = scratch.join(format!("{id}.peers"));
    let out = fs::File::create(&log).map_err(|e| e.to_string())?;
    let err_out = out.try_clone().map_err(|e| e.to_string())?;
    let mut child = Command::new(binary)
        .env("REPLICA_ID", id)
        .env("LISTEN_PORT", "0")
        .env("HTTP_PORT", "0")
        .env("PORTS_FILE", &ports)
        .env("PEERS_FILE", &peers_file)
        .env_remove("PEERS")
        .env_remove("BOOTNODE_URL")
        .env_remove("DASHBOARD_URL")
        .env_remove("MOIRAI_GOVERNANCE")
        .envs(env.iter().copied())
        .stdin(Stdio::null())
        .stdout(Stdio::from(out))
        .stderr(Stdio::from(err_out))
        .spawn()
        .map_err(|e| format!("spawning {id}: {e}"))?;
    let reported = wait_until(
        &format!("{id} to report its ports"),
        launch::PORTS_TIMEOUT,
        || match launch::read_ports_file(&ports) {
            Some(parsed) => parsed.map(Some),
            None => Ok(None),
        },
    );
    let reported = match reported {
        Ok(r) => r,
        Err(why) => {
            let _ = child.kill();
            return Err(format!("{why}\n{}", launch::tail(&log, 25)));
        }
    };
    launch::write_atomically(&peers_file, peers)?;
    Ok(Node {
        id: id.to_string(),
        http: reported.http_port.ok_or("no HTTP port reported")?,
        listen: reported.listen_port,
        child,
        log,
    })
}

type Http = reqwest::blocking::Client;

fn call(
    http: &Http,
    node: &Node,
    path: &str,
    body: Option<String>,
) -> Result<(u16, Value), String> {
    let request = match body {
        Some(body) => http
            .post(node.url(path))
            .header("Content-Type", "application/json")
            .body(body),
        None => http.get(node.url(path)),
    };
    let response = request
        .send()
        .map_err(|e| format!("{path} on {}: {e}", node.id))?;
    let status = response.status().as_u16();
    let text = response.text().map_err(|e| e.to_string())?;
    Ok((
        status,
        serde_json::from_str(&text).unwrap_or(Value::String(text)),
    ))
}

fn await_health(http: &Http, node: &Node) -> Result<(), String> {
    wait_until(&format!("{} to answer /api/health", node.id), STEP, || {
        Ok(matches!(call(http, node, "/api/health", None), Ok((200, ref b)) if b["replica_id"] == json!(node.id)).then_some(()))
    })
    .map_err(|why| format!("{why}\n{}", launch::tail(&node.log, 25)))
}

fn register(http: &Http, node: &Node, model: Option<&str>, key: &str) -> Result<String, String> {
    let body = match model {
        Some(id) => json!({ "model_id": id, "metamodel_id": key }),
        None => json!({ "metamodel_id": key }),
    };
    let (status, answer) = call(http, node, "/api/models", Some(body.to_string()))?;
    if !(200..300).contains(&status) {
        return Err(format!(
            "registering on {} answered {status}: {answer}",
            node.id
        ));
    }
    answer["model_id"]
        .as_str()
        .map(str::to_string)
        .ok_or_else(|| format!("no model id in {answer}"))
}

fn submit(http: &Http, node: &Node, model: &str, op: &ModelOp) -> Result<(), String> {
    let body = serde_json::to_string(op).map_err(|e| e.to_string())?;
    let (status, answer) = call(http, node, &format!("/api/model/{model}/op"), Some(body))?;
    if status != 200 || answer["success"] != Value::Bool(true) {
        return Err(format!("{} refused a write ({status}): {answer}", node.id));
    }
    Ok(())
}

fn state(http: &Http, node: &Node, model: &str) -> Result<Value, String> {
    match call(http, node, &format!("/api/model/{model}/state"), None)? {
        (200, body) => Ok(body),
        (status, body) => Err(format!("{} answered {status}: {body}", node.id)),
    }
}

fn until_serves(http: &Http, node: &Node, model: &str, want: &Value) -> Result<(), String> {
    let mut last = Value::Null;
    wait_until(&format!("{} to serve {want}", node.id), STEP, || {
        if let Ok(s) = state(http, node, model) {
            last = s;
        }
        Ok((&last == want).then_some(()))
    })
    .map_err(|why| format!("{why}; it served {last}"))
}

fn wait_until<T>(
    what: &str,
    timeout: Duration,
    mut probe: impl FnMut() -> Result<Option<T>, String>,
) -> Result<T, String> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(value) = probe()? {
            return Ok(value);
        }
        if Instant::now() > deadline {
            return Err(format!(
                "timed out after {} s waiting for {what}",
                timeout.as_secs()
            ));
        }
        std::thread::sleep(POLL);
    }
}

/// json.ecore's one operation used here: a one-character string under a key
/// of the root object.
struct Json(MetamodelSemantics);

impl Json {
    fn new() -> Self {
        Json(
            from_descriptor(&serde_json::from_str(JSON_DESCRIPTOR).expect("JSON"))
                .expect("a descriptor"),
        )
    }
    fn is(&self, class: &str, inner: InstanceOp) -> InstanceOp {
        InstanceOp::variant(moirai_interp::testing::class_slot(&self.0, class), inner)
    }
    fn at(&self, class: &str, feature: &str, inner: InstanceOp) -> InstanceOp {
        let slot = moirai_interp::testing::class_slot(&self.0, class);
        InstanceOp::field(
            moirai_interp::testing::feature_slot(&self.0, slot, feature),
            inner,
        )
    }
    fn put(&self, key: &str, ch: char) -> ModelOp {
        let string = self.is(
            "String",
            self.at(
                "String",
                "value",
                InstanceOp::Leaf(LeafOp::InsertChar { pos: 0, ch }),
            ),
        );
        self.is(
            "Object",
            self.at(
                "Object",
                "entry",
                InstanceOp::entry(Scalar::text(key), string),
            ),
        )
        .into_model_op()
    }
}
