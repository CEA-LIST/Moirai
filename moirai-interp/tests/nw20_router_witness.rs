//! NW.20, P6 run Z's witness (vault `spec/items/NW.20.md`, section 6): a raw
//! Zenoh session, written here and not taken from the code under test, that
//! connects as a client to one router and lists the liveliness tokens it
//! sees there. Run by the router twin inside a container on the session's
//! network, so it reaches the router by its alias, as dt-carol does.
//!
//! - `NW20_RW_ROUTER`: the router's endpoint, `tcp/<host>:<port>`.
//! - `NW20_RW_KEY`: the key expression to watch (default `moirai/*/node/*`).
//! - `NW20_RW_EXPECT`: ids, comma-separated; the program ends early once a
//!   token `.../node/<id>` has been seen for each.
//! - `NW20_RW_WAIT_MS`: how long to watch at most (default 20000).
//!
//! It prints `NW20 RW OPEN zid=<zid>`, one `NW20 RW TOKEN <key>` line per
//! token put, `NW20 RW GONE <key>` per token deleted, and `NW20 RW END
//! seen=<n> missing=[...]`, and exits 0 when nothing expected is missing, 1
//! when something is, 2 when the session cannot open. Multicast scouting and
//! gossip off; it listens on nothing.
//!
//! No harness, for DT.15's writer's reason (the container's glibc 2.36).
//! Without `NW20_RW_ROUTER` it exits 0 at once.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use zenoh::sample::{Sample, SampleKind};
use zenoh::{Config, Wait};

fn main() {
    let Ok(router) = std::env::var("NW20_RW_ROUTER") else {
        return;
    };
    let key = std::env::var("NW20_RW_KEY").unwrap_or_else(|_| "moirai/*/node/*".into());
    let expect: BTreeSet<String> = std::env::var("NW20_RW_EXPECT")
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect();
    let wait = Duration::from_millis(
        std::env::var("NW20_RW_WAIT_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(20_000),
    );

    let mut config = Config::default();
    let set = |config: &mut Config, k: &str, v: &str| {
        if let Err(e) = config.insert_json5(k, v) {
            println!("NW20 RW ERROR config {k}={v}: {e}");
            std::process::exit(2);
        }
    };
    set(&mut config, "mode", "\"client\"");
    set(&mut config, "connect/endpoints", &format!("[\"{router}\"]"));
    set(&mut config, "listen/endpoints", "[]");
    set(&mut config, "scouting/multicast/enabled", "false");
    set(&mut config, "scouting/gossip/enabled", "false");
    set(&mut config, "connect/timeout_ms", "10000");
    let session = match zenoh::open(config).wait() {
        Ok(s) => s,
        Err(e) => {
            println!("NW20 RW ERROR open {router}: {e}");
            std::process::exit(2);
        }
    };
    println!("NW20 RW OPEN zid={} router={router}", session.zid());

    let seen: Arc<Mutex<BTreeSet<String>>> = Arc::default();
    let into = Arc::clone(&seen);
    let _sub = match session
        .liveliness()
        .declare_subscriber(key.as_str())
        .history(true)
        .callback(move |sample: Sample| {
            let k = sample.key_expr().as_str().to_string();
            match sample.kind() {
                SampleKind::Put => {
                    println!("NW20 RW TOKEN {k}");
                    into.lock().unwrap().insert(k);
                }
                SampleKind::Delete => println!("NW20 RW GONE {k}"),
            }
        })
        .wait()
    {
        Ok(s) => s,
        Err(e) => {
            println!("NW20 RW ERROR subscriber {key}: {e}");
            std::process::exit(2);
        }
    };

    let missing = |seen: &BTreeSet<String>| -> Vec<String> {
        expect
            .iter()
            .filter(|id| !seen.iter().any(|k| k.ends_with(&format!("/node/{id}"))))
            .cloned()
            .collect()
    };
    let deadline = Instant::now() + wait;
    loop {
        let now_missing = missing(&seen.lock().unwrap());
        if (!expect.is_empty() && now_missing.is_empty()) || Instant::now() > deadline {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let seen_now = seen.lock().unwrap().clone();
    let gone = missing(&seen_now);
    println!("NW20 RW END seen={} missing={gone:?}", seen_now.len());
    let _ = session.close().wait();
    std::process::exit(if gone.is_empty() { 0 } else { 1 });
}
