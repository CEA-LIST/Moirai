//! NW.31x oracle, the HTTP API (vault spec/items/NW.31x.md): model_node on
//! the netstack library answers a fixed request script as model_node at
//! b35602e answers it: same status, same content type, ETag and CORS headers, same
//! body, route by route, on two meshed nodes, under Zenoh and under TCP. It
//! also never prints the "cannot compare a frontier" line.
//!
//! The reference binary is `NW31X_REF_BIN` (pinned by sha256 in the spec; the
//! gate checks it); the candidate is `MOIRAI_E2E_INTERP_NODE_BIN`, else
//! `target/debug/examples/model_node`. A missing binary fails the test.
//!
//! What may differ between two runs of one binary is normalized, and nothing
//! else: every 32-hex id and every 8-hex incarnation (before `.<seq>` in a
//! version) becomes its rank of first appearance, the port after
//! `127.0.0.1:` becomes `PORT`, the count in a resume's "delivered N buffered"
//! reads `*`, and the counters in `VOLATILE` read `"*"`.

#[path = "nw02/launch.rs"]
mod launch;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use moirai_interp::testing::{JSON_DESCRIPTOR, class_slot, feature_slot};
use moirai_interp::{InstanceOp, LeafOp, ModelOp, Scalar};
use moirai_semantics::{MetamodelSemantics, from_descriptor, metamodel_digest};
use serde_json::{Value, json};

/// Sorts before any minted model id (`/api/models` lists by id).
const LOG_ID: &str = "000000000000000000000000000031a0";
const ORIGIN_OK: &str = "http://localhost:5173";
const ORIGIN_OTHER: &str = "http://other.example";
const CONVERGE: Duration = Duration::from_secs(60);
/// Counters that read arrival timing: b counts the model's frames that reach
/// it before its join lands. Their value reads `"*"`.
const VOLATILE: &[&str] = &["frames_not_hosted"];
const SECOND_DESCRIPTOR: &str = include_str!("fixtures/st01.metamodel.json");

fn binary(var: &str) -> PathBuf {
    match std::env::var(var) {
        Ok(raw) => PathBuf::from(raw),
        Err(_) if var == "MOIRAI_E2E_INTERP_NODE_BIN" => {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../target/debug/examples/model_node")
        }
        Err(_) => panic!("{var} is not set"),
    }
}

/// `{key: "<ch>"}` on the root object of json.metamodel.json.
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

/// One answer as recorded: status, content type, ETag, CORS headers, body.
fn record(response: reqwest::blocking::Response) -> Value {
    let status = response.status().as_u16();
    let mut headers = BTreeMap::new();
    for (name, value) in response.headers() {
        let name = name.as_str().to_ascii_lowercase();
        if name == "content-type"
            || name == "etag"
            || name.starts_with("access-control-")
            || name == "vary"
        {
            headers.insert(name, value.to_str().unwrap_or("?").to_string());
        }
    }
    let text = response.text().unwrap_or_default();
    let body = serde_json::from_str::<Value>(&text).unwrap_or(Value::String(text));
    json!({ "status": status, "headers": headers, "body": body })
}

impl Nodes {
    fn start(bin: &Path, scratch: &Path, transport: &str) -> Self {
        let dir = scratch.join("metamodels");
        std::fs::create_dir_all(&dir).expect("scratch");
        std::fs::write(dir.join("json.metamodel.json"), JSON_DESCRIPTOR).expect("descriptor");
        let dir = dir.to_string_lossy().into_owned();
        let mut env = vec![
            ("LOG_ID", LOG_ID),
            ("METAMODEL_DIR", dir.as_str()),
            ("HTTP_BIND_ADDR", "127.0.0.1"),
        ];
        if transport == "tcp" {
            env.push(("MOIRAI_TRANSPORT", "tcp"));
        }
        let specs: Vec<launch::NodeSpec> = ["nwx-a", "nwx-b"]
            .iter()
            .map(|id| launch::NodeSpec::new(id, &env))
            .collect();
        let nodes = launch::launch(bin, scratch, &specs).unwrap_or_else(|e| panic!("launch: {e}"));
        let me = Nodes {
            nodes,
            http: reqwest::blocking::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .expect("a client"),
        };
        let deadline = Instant::now() + CONVERGE;
        for i in 0..2 {
            while me
                .raw(i, "GET", "/api/health", None, &[])
                .map(|r| r["status"] != 200)
                .unwrap_or(true)
            {
                assert!(
                    Instant::now() < deadline,
                    "node {i} never answered /api/health"
                );
                std::thread::sleep(Duration::from_millis(100));
            }
        }
        // Meshed: each node lists the other as connected.
        for i in 0..2 {
            while !me
                .get(i, "/api/peers")
                .to_string()
                .contains("\"Connected\"")
            {
                assert!(Instant::now() < deadline, "node {i} never saw its peer");
                std::thread::sleep(Duration::from_millis(100));
            }
        }
        me
    }

    fn raw(
        &self,
        i: usize,
        method: &str,
        path: &str,
        body: Option<&str>,
        headers: &[(&str, &str)],
    ) -> Result<Value, String> {
        let url = format!("http://127.0.0.1:{}{path}", self.nodes[i].http);
        let method = reqwest::Method::from_bytes(method.as_bytes()).expect("a method");
        let mut req = self.http.request(method, url);
        for (k, v) in headers {
            req = req.header(*k, *v);
        }
        if let Some(body) = body {
            req = req
                .header("Content-Type", "application/json")
                .body(body.to_string());
        }
        req.send().map(record).map_err(|e| e.to_string())
    }

    fn get(&self, i: usize, path: &str) -> Value {
        self.raw(i, "GET", path, None, &[])
            .unwrap_or_else(|e| panic!("GET {path}: {e}"))["body"]
            .clone()
    }

    /// Wait until node 1 serves what node 0 serves at `path`.
    fn converge(&self, path: &str) {
        let deadline = Instant::now() + CONVERGE;
        loop {
            let (a, b) = (self.get(0, path), self.get(1, path));
            if a == b {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "{path} never converged:\n{a}\n{b}"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

/// The script; every answer it gets, in order.
fn script(bin: &Path, scratch: &Path, transport: &str) -> (Vec<(String, Value)>, String) {
    let n = Nodes::start(bin, scratch, transport);
    let mut t: Vec<(String, Value)> = Vec::new();
    let mut ask = |i: usize,
                   method: &str,
                   path: &str,
                   body: Option<&str>,
                   headers: &[(&str, &str)]|
     -> Value {
        let answer = n
            .raw(i, method, path, body, headers)
            .unwrap_or_else(|e| panic!("{method} {path}: {e}"));
        t.push((
            format!("{} {method} {path} {}", ["a", "b"][i], body.unwrap_or("")),
            answer.clone(),
        ));
        answer
    };
    let digest = metamodel_digest(&serde_json::from_str(JSON_DESCRIPTOR).expect("JSON"));
    for path in [
        "/api/health",
        "/api/log-id",
        "/api/metamodels",
        "/api/metamodel",
        "/api/models",
        "/api/peers",
        "/api/state",
        "/api/metrics",
        "/api/operations",
    ] {
        ask(0, "GET", path, None, &[]);
    }
    let created = ask(
        0,
        "POST",
        "/api/models",
        Some(&json!({ "metamodel_id": digest }).to_string()),
        &[],
    );
    let m = created["body"]["model_id"]
        .as_str()
        .unwrap_or_else(|| panic!("no model id: {created}"))
        .to_string();
    ask(
        0,
        "POST",
        "/api/models",
        Some(&json!({ "metamodel_id": "00".repeat(32) }).to_string()),
        &[],
    );
    ask(0, "POST", "/api/models", Some("not json"), &[]);
    ask(
        1,
        "POST",
        "/api/models",
        Some(&json!({ "model_id": m, "metamodel_id": digest }).to_string()),
        &[],
    );
    let state = format!("/api/model/{m}/state");
    n.converge(&state);
    ask(
        0,
        "POST",
        &format!("/api/model/{m}/op"),
        Some(&put("k1", 'x').to_string()),
        &[],
    );
    ask(0, "POST", &format!("/api/model/{m}/op"), Some("{}"), &[]);
    ask(0, "POST", &format!("/api/model/{m}/op"), Some("[1"), &[]);
    ask(
        0,
        "POST",
        &format!("/api/model/{m}/ops"),
        Some(&json!({ "ops": [put("k2", 'y'), put("k3", 'z')] }).to_string()),
        &[],
    );
    ask(
        0,
        "POST",
        &format!("/api/model/{m}/ops"),
        Some(&json!({ "ops": [] }).to_string()),
        &[],
    );
    ask(0, "POST", "/api/op", Some(&put("d1", 'q').to_string()), &[]);
    ask(
        0,
        "POST",
        "/api/ops",
        Some(&json!({ "ops": [put("d2", 'r')] }).to_string()),
        &[],
    );
    n.converge(&state);
    for i in 0..2 {
        for path in [
            state.clone(),
            format!("{state}/identified"),
            format!("/api/model/{m}/metamodel"),
            format!("/api/model/{m}/migration"),
            "/api/models".to_string(),
            "/api/state".to_string(),
        ] {
            ask(i, "GET", &path, None, &[]);
        }
    }
    ask(0, "GET", "/api/model/0123/state", None, &[]);
    ask(
        0,
        "GET",
        &format!("/api/model/{}/state", "ab".repeat(16)),
        None,
        &[],
    );
    ask(
        0,
        "POST",
        &format!("/api/model/{}/op", "ab".repeat(16)),
        Some(&put("k9", 'n').to_string()),
        &[],
    );
    ask(0, "GET", "/api/nope", None, &[]);
    ask(0, "DELETE", "/api/models", None, &[]);
    ask(0, "GET", &format!("/api/model/{m}/op"), None, &[]);
    // A partition by hand, then healed.
    ask(0, "POST", "/api/pause/nwx-b", None, &[]);
    ask(1, "POST", "/api/pause/nwx-a", None, &[]);
    ask(
        0,
        "POST",
        &format!("/api/model/{m}/op"),
        Some(&put("k4", 'p').to_string()),
        &[],
    );
    std::thread::sleep(Duration::from_secs(1));
    ask(1, "GET", &state, None, &[]);
    ask(0, "POST", "/api/resume/nwx-b", None, &[]);
    ask(1, "POST", "/api/resume/nwx-a", None, &[]);
    n.converge(&state);
    ask(1, "GET", &state, None, &[]);
    ask(0, "POST", "/api/pause/nobody", None, &[]);
    ask(0, "POST", "/api/pause-all", None, &[]);
    ask(0, "POST", "/api/resume-all", None, &[]);
    n.converge(&state);
    ask(0, "POST", "/api/leave", None, &[]);
    ask(0, "POST", "/api/metamodels", Some(SECOND_DESCRIPTOR), &[]);
    ask(0, "POST", "/api/metamodels", Some(SECOND_DESCRIPTOR), &[]);
    ask(0, "POST", "/api/metamodels", Some("{}"), &[]);
    ask(0, "GET", "/api/metamodels", None, &[]);
    ask(
        0,
        "OPTIONS",
        "/api/models",
        None,
        &[
            ("Origin", ORIGIN_OK),
            ("Access-Control-Request-Method", "POST"),
            ("Access-Control-Request-Headers", "content-type"),
        ],
    );
    ask(0, "GET", "/api/models", None, &[("Origin", ORIGIN_OK)]);
    ask(0, "GET", "/api/models", None, &[("Origin", ORIGIN_OTHER)]);
    ask(
        0,
        "POST",
        &format!("/api/model/{m}/op"),
        Some(&put("k5", 'o').to_string()),
        &[("Origin", ORIGIN_OTHER)],
    );
    n.converge(&state);
    for i in 0..2 {
        for path in [
            format!("/api/model/{m}/metrics"),
            "/api/metrics".to_string(),
            "/api/peers".to_string(),
            "/api/health".to_string(),
        ] {
            ask(i, "GET", &path, None, &[]);
        }
    }
    drop(n);
    let logs: String = ["nwx-a", "nwx-b"]
        .iter()
        .map(|id| std::fs::read_to_string(scratch.join(format!("{id}.log"))).unwrap_or_default())
        .collect();
    (t, logs)
}

/// The normalized transcript, one line per answer.
fn normalize(t: &[(String, Value)]) -> Vec<String> {
    fn mask(v: &mut Value) {
        match v {
            Value::Object(map) => {
                for (k, x) in map.iter_mut() {
                    if VOLATILE.contains(&k.as_str()) {
                        *x = json!("*");
                    } else {
                        mask(x);
                    }
                }
            }
            Value::Array(items) => items.iter_mut().for_each(mask),
            _ => {}
        }
    }
    let mut ranks: BTreeMap<String, usize> = BTreeMap::new();
    let mut ids = |s: &str| -> String {
        let (mut out, mut run) = (String::new(), String::new());
        for c in s.chars().chain(std::iter::once(' ')) {
            if c.is_ascii_digit() || ('a'..='f').contains(&c) {
                run.push(c);
                continue;
            }
            // A 32-hex id, or an 8-hex incarnation before its `.<seq>`.
            if run.len() == 32 || (run.len() == 8 && c == '.') {
                let next = ranks.len();
                out.push_str(&format!("<id{}>", ranks.entry(run.clone()).or_insert(next)));
            } else {
                out.push_str(&run);
            }
            run.clear();
            out.push(c);
        }
        out.pop();
        out
    };
    t.iter()
        .map(|(step, answer)| {
            let mut answer = answer.clone();
            mask(&mut answer);
            let line = format!("{step} => {answer}");
            let line = ids(&line);
            let mut out = String::new();
            let mut rest = line.as_str();
            while let Some(at) = rest.find("127.0.0.1:") {
                out.push_str(&rest[..at + 10]);
                rest = rest[at + 10..].trim_start_matches(|c: char| c.is_ascii_digit());
                out.push_str("PORT");
            }
            out.push_str(rest);
            // How many frames a resumed pause had buffered reads arrival timing.
            let mut rest = std::mem::take(&mut out);
            while let Some(at) = rest.find("delivered ") {
                out.push_str(&rest[..at + 10]);
                let tail = rest[at + 10..].trim_start_matches(|c: char| c.is_ascii_digit());
                if tail.starts_with(" buffered") && tail.len() < rest.len() - at - 10 {
                    out.push('*');
                } else {
                    out.push_str(&rest[at + 10..rest.len() - tail.len()]);
                }
                rest = tail.to_string();
            }
            out.push_str(&rest);
            out
        })
        .collect()
}

fn equals_b35602e(transport: &str) {
    let (reference, candidate) = (
        binary("NW31X_REF_BIN"),
        binary("MOIRAI_E2E_INTERP_NODE_BIN"),
    );
    for bin in [&reference, &candidate] {
        assert!(bin.is_file(), "no model_node at {}", bin.display());
    }
    let scratch =
        std::env::temp_dir().join(format!("nw31x-http-{transport}-{}", std::process::id()));
    let (r, _) = script(&reference, &scratch.join("reference"), transport);
    let (c, logs) = script(&candidate, &scratch.join("candidate"), transport);
    let (r, c) = (normalize(&r), normalize(&c));
    for (n, (r, c)) in r.iter().zip(&c).enumerate() {
        assert_eq!(
            c, r,
            "answer {n} differs (left the candidate, right b35602e)"
        );
    }
    assert_eq!(c.len(), r.len(), "answer count");
    let frontier: Vec<&str> = logs
        .lines()
        .filter(|l| l.contains("cannot compare a frontier"))
        .collect();
    assert!(
        frontier.is_empty(),
        "the candidate printed {} frontier lines, first: {}",
        frontier.len(),
        frontier[0]
    );
    let _ = std::fs::remove_dir_all(&scratch);
}

#[test]
fn nw31x_http_api_zenoh_equals_b35602e() {
    equals_b35602e("zenoh");
}

#[test]
fn nw31x_http_api_tcp_equals_b35602e() {
    equals_b35602e("tcp");
}
