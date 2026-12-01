//! NW.40 (vault spec/items/NW.40.md): DashboardSink, through its public API with the
//! dashboard feature, against a stub dashboard on 127.0.0.1:0 that this file controls.
//! - A full queue drops records, counts them in dropped(), and the next post reports
//!   that count in dropped_reports; every offered record is either posted or counted.
//! - A batch the dashboard refuses (400) is discarded and counted, never posted again,
//!   and the next accepted post reports the count.
#![cfg(feature = "dashboard")]

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use moirai_netstack_start::dashboard::{DashboardConfig, DashboardSink, EventRecord};
use serde_json::Value;

/// One request the stub received: its position, the status it answered, its body.
#[derive(Clone, Debug)]
struct Seen {
    status: u16,
    body: Value,
}

impl Seen {
    fn ids(&self) -> BTreeSet<String> {
        self.body["events"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|e| e["id"].as_str().map(String::from))
            .collect()
    }
    fn dropped(&self) -> u64 {
        self.body["dropped_reports"].as_u64().unwrap_or(u64::MAX)
    }
}

struct Stub {
    url: String,
    seen: Arc<Mutex<Vec<Seen>>>,
}

/// Serves one connection at a time, one request per connection (Connection: close).
/// `answer(n)` runs before the n-th request (from 0) is answered and returns its status.
fn stub(answer: impl Fn(usize) -> u16 + Send + 'static) -> Stub {
    let listener = TcpListener::bind("127.0.0.1:0").expect("set-up: bind");
    let url = format!("http://{}", listener.local_addr().expect("set-up: addr"));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&seen);
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let mut out = stream.try_clone().expect("set-up: clone");
            let mut reader = BufReader::new(stream);
            let mut length = 0;
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                continue;
            }
            loop {
                let mut header = String::new();
                if reader.read_line(&mut header).unwrap_or(0) == 0 {
                    break;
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
                continue;
            }
            let n = log.lock().unwrap().len();
            let body = serde_json::from_slice(&body).unwrap_or(Value::Null);
            log.lock().unwrap().push(Seen { status: 0, body });
            let status = answer(n);
            log.lock().unwrap()[n].status = status;
            let reply = format!(
                "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
            );
            let _ = out.write_all(reply.as_bytes());
        }
    });
    Stub { url, seen }
}

impl Stub {
    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }
    /// Waits up to 10 s for `done` over what the stub has seen.
    fn until(&self, what: &str, done: impl Fn(&[Seen]) -> bool) -> Vec<Seen> {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let seen = self.seen();
            if done(&seen) {
                return seen;
            }
            assert!(
                Instant::now() < deadline,
                "{what} within 10 s; seen {seen:?}"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }
}

fn sink(url: &str) -> DashboardSink<EventRecord<Value>> {
    DashboardSink::spawn(DashboardConfig {
        url: url.to_string(),
        replica_id: "q".to_string(),
        interval: Duration::from_secs(1),
        state_interval: Duration::from_secs(5),
    })
}

fn record(i: usize) -> EventRecord<Value> {
    EventRecord {
        id: format!("q:{i}"),
        origin: "q".to_string(),
        seq: i,
        lamport: i,
        ts_ms: 0,
        local: true,
        op: None,
    }
}

const OFFERED: usize = 3000;

#[test]
fn nw40_a_full_queue_drops_records_counts_them_and_reports_the_count_in_the_next_post() {
    // The first post is held until every record is offered, so the sender is blocked
    // while the queue fills. Held at most 1.5 s, under the sink's 2 s request timeout.
    let release = Arc::new(AtomicBool::new(false));
    let hold = Arc::clone(&release);
    let stub = stub(move |n| {
        let deadline = Instant::now() + Duration::from_millis(1500);
        while n == 0 && !hold.load(Ordering::SeqCst) && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        200
    });
    let sink = sink(&stub.url);
    sink.offer_event(record(0));
    stub.until("the first post", |seen| !seen.is_empty());
    for i in 1..=OFFERED {
        sink.offer_event(record(i));
    }
    release.store(true, Ordering::SeqCst);
    let dropped = sink.dropped();
    assert!(
        dropped > 0,
        "{OFFERED} records offered while the sender was held, none dropped"
    );

    // Every record offered is either posted (and accepted) or counted as dropped.
    let total = OFFERED as u64 + 1;
    let posted = |seen: &[Seen]| -> u64 {
        let ids: BTreeSet<String> = seen
            .iter()
            .filter(|s| s.status == 200)
            .flat_map(Seen::ids)
            .collect();
        ids.len() as u64
    };
    let seen = stub.until("every record posted or counted", |seen| {
        seen.iter().all(|s| s.status != 0) && posted(seen) + sink.dropped() >= total
    });
    assert_eq!(
        sink.dropped(),
        dropped,
        "dropped() moved after the last offer"
    );
    assert_eq!(
        posted(&seen) + dropped,
        total,
        "posted plus dropped is not what was offered"
    );
    assert!(seen.len() >= 2, "no post after the drops: {seen:?}");
    assert_eq!(
        seen[1].dropped(),
        dropped,
        "the next post after the drops does not report them: {}",
        seen[1].body["dropped_reports"]
    );
    assert!(
        seen.iter().skip(1).all(|s| s.dropped() == dropped),
        "a later post reports another count"
    );
}

#[test]
fn nw40_a_batch_the_dashboard_refuses_is_discarded_and_reported_never_posted_again() {
    let stub = stub(|n| if n == 0 { 400 } else { 200 });
    let sink = sink(&stub.url);
    sink.offer_event(record(0));
    let seen = stub.until("the refused post", |seen| {
        seen.first().is_some_and(|s| s.status == 400)
    });
    let refused = seen[0].ids();
    assert!(
        !refused.is_empty(),
        "the refused post carried no record: {:?}",
        seen[0]
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while sink.dropped() != refused.len() as u64 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        sink.dropped(),
        refused.len() as u64,
        "the refused batch is not counted"
    );

    sink.offer_event(record(1));
    let seen = stub.until("an accepted post carrying q:1", |seen| {
        seen.iter()
            .any(|s| s.status == 200 && s.ids().contains("q:1"))
    });
    // Time for a retry, were there one: past the sink's first backoff and several flushes.
    thread::sleep(Duration::from_millis(1500));
    let seen_later = stub.seen();
    let next = seen
        .iter()
        .find(|s| s.status == 200)
        .expect("an accepted post");
    assert_eq!(
        next.dropped(),
        refused.len() as u64,
        "the next accepted post does not report the refused batch: {}",
        next.body["dropped_reports"]
    );
    for (n, s) in seen_later.iter().enumerate().skip(1) {
        assert!(
            s.ids().is_disjoint(&refused),
            "post {n} carries the refused batch again: {:?}",
            s.body
        );
    }
    assert_eq!(
        sink.dropped(),
        refused.len() as u64,
        "the count moved with no new refusal"
    );
}
