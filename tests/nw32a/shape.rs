//! NW.32a record shape (vault spec/items/NW.32a.md, round 2, D1 ruled P),
//! built against moirai-netstack-start with its dashboard feature.
//! DashboardSink is generic over the record it posts (E: Serialize + Send +
//! 'static): each offered record is posted in the payload's events as serde
//! serializes it. The narrow EventRecord<O> has exactly id, origin, seq,
//! lamport, ts_ms, local and op (the struct literals below do not compile
//! with a field more or less). Prints "NW32A record_shape PASS" or
//! "NW32A record_shape FAIL: <why>"; exit 0 or 1.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::mpsc::{Receiver, channel};
use std::thread;
use std::time::{Duration, Instant};

use moirai_netstack_start::dashboard::{DashboardConfig, DashboardSink, EventRecord};
use serde::Serialize;
use serde_json::{Value, json};

#[derive(Serialize)]
struct Other {
    kind: &'static str,
    n: u32,
}

/// HTTP/1.1 on 127.0.0.1:0, keep-alive served in turn: every request body
/// goes to the channel, every answer is 200 {"ok":true}.
fn capture() -> (String, Receiver<Value>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let url = format!("http://{}", listener.local_addr().expect("addr"));
    let (tx, rx) = channel();
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let tx = tx.clone();
            thread::spawn(move || {
                let mut out = stream.try_clone().expect("clone");
                let mut reader = BufReader::new(stream);
                loop {
                    let mut length = 0;
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        return;
                    }
                    loop {
                        let mut header = String::new();
                        if reader.read_line(&mut header).unwrap_or(0) == 0 {
                            return;
                        }
                        let header = header.trim();
                        if header.is_empty() {
                            break;
                        }
                        if let Some((k, v)) = header.split_once(':')
                            && k.eq_ignore_ascii_case("content-length")
                        {
                            length = v.trim().parse().unwrap_or(0);
                        }
                    }
                    let mut body = vec![0; length];
                    if reader.read_exact(&mut body).is_err() {
                        return;
                    }
                    let _ = tx.send(serde_json::from_slice(&body).unwrap_or(Value::Null));
                    let answer = r#"{"ok":true}"#;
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
    (url, rx)
}

fn check() -> Result<(), String> {
    let (url, rx) = capture();
    let config = |id: &str| DashboardConfig {
        url: url.clone(),
        replica_id: id.to_string(),
        interval: Duration::from_millis(200),
        state_interval: Duration::from_millis(200),
    };
    let narrow: DashboardSink<EventRecord<Value>> = DashboardSink::spawn(config("shape-a"));
    narrow.offer_event(EventRecord {
        id: "a:1".to_string(),
        origin: "a".to_string(),
        seq: 1,
        lamport: 7,
        ts_ms: 42,
        local: true,
        op: Some(json!({ "k": 1 })),
    });
    narrow.offer_event(EventRecord {
        id: "b:2".to_string(),
        origin: "b".to_string(),
        seq: 2,
        lamport: 9,
        ts_ms: 43,
        local: false,
        op: None,
    });
    let other: DashboardSink<Other> = DashboardSink::spawn(config("shape-b"));
    other.offer_event(Other {
        kind: "custom",
        n: 5,
    });
    let want: BTreeMap<String, Vec<Value>> = BTreeMap::from([
        (
            "shape-a".to_string(),
            vec![
                json!({ "id": "a:1", "origin": "a", "seq": 1, "lamport": 7, "ts_ms": 42, "local": true, "op": { "k": 1 } }),
                json!({ "id": "b:2", "origin": "b", "seq": 2, "lamport": 9, "ts_ms": 43, "local": false, "op": null }),
            ],
        ),
        (
            "shape-b".to_string(),
            vec![json!({ "kind": "custom", "n": 5 })],
        ),
    ]);
    let mut got: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    while got != want && Instant::now() < deadline {
        let Ok(payload) = rx.recv_timeout(Duration::from_millis(100)) else {
            continue;
        };
        let id = payload["replica_id"].as_str().unwrap_or("").to_string();
        let events = payload["events"].as_array().cloned().unwrap_or_default();
        got.entry(id).or_default().extend(events);
    }
    if got == want {
        Ok(())
    } else {
        Err(format!("posted events {got:?}, not {want:?}"))
    }
}

fn main() {
    match check() {
        Ok(()) => println!("NW32A record_shape PASS"),
        Err(why) => {
            println!("NW32A record_shape FAIL: {why}");
            std::process::exit(1);
        }
    }
}
