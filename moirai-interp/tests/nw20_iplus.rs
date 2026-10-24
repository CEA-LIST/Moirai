//! NW.20, P7's positive control I+ (vault `spec/items/NW.20.md`, section 7):
//! a Zenoh session of the candidate's own Zenoh (zenoh 1.10.1 with PR 2779,
//! the workspace's vendored copy, the version every `model_node` and
//! `moirai-router` of the branch is built with), opened in router mode on
//! Zenoh's own defaults for everything else: multicast scouting on, on
//! 224.0.0.224:7446, answering scouts, listening where a router listens by
//! default. Ledgera's compiled configuration scouts that group and
//! autoconnects to routers and peers, so a Ledgera node that can link to the
//! candidate's Zenoh links to this session. If none does within the bound,
//! "no link" in P7's arms proves nothing about configuration.
//!
//! Run only inside DT.25b's `--network none` container, never on the host
//! (multicast stays off the host's LAN; the spec's machine rule).
//!
//! - `NW20_IPLUS_OUT`: a file it writes one line to per second:
//!   `t=<ms> zid=<zid> peers=[...] routers=[...]`.
//! - `NW20_IPLUS_SECS`: how long it runs (default 60).
//!
//! No harness, as the other NW.20 programs. Without `NW20_IPLUS_OUT` it exits
//! 0 at once.

use std::io::Write;
use std::time::{Duration, Instant};

use zenoh::{Config, Wait};

fn main() {
    let Ok(out) = std::env::var("NW20_IPLUS_OUT") else {
        return;
    };
    let secs: u64 = std::env::var("NW20_IPLUS_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(60);
    let mut config = Config::default();
    if let Err(e) = config.insert_json5("mode", "\"router\"") {
        eprintln!("NW20 IPLUS ERROR mode: {e}");
        std::process::exit(2);
    }
    let session = match zenoh::open(config).wait() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("NW20 IPLUS ERROR open: {e}");
            std::process::exit(2);
        }
    };
    let zid = session.zid();
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&out)
        .unwrap_or_else(|e| {
            eprintln!("NW20 IPLUS ERROR {out}: {e}");
            std::process::exit(2)
        });
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(secs) {
        let peers: Vec<String> = session.info().peers_zid().wait().map(|z| z.to_string()).collect();
        let routers: Vec<String> =
            session.info().routers_zid().wait().map(|z| z.to_string()).collect();
        let _ = writeln!(
            file,
            "t={} zid={zid} peers={peers:?} routers={routers:?}",
            start.elapsed().as_millis()
        );
        std::thread::sleep(Duration::from_secs(1));
    }
    let _ = session.close().wait();
}
