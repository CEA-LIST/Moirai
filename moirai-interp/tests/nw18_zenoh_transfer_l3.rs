//! NW.18, P3, the Zenoh row of DT.14's transfer case (vault
//! `spec/items/NW.18.md`, section 5): DT.14's case (`nw18_scen/transfer.rs`)
//! with every node on Zenoh peer mode, its `PEERS` as DT.14 gives them, and
//! DT.14's TCP forger replaced by a raw Zenoh donor (`nw18z::RawDonor`): a
//! session listening on a loopback port the kernel chose, standing for K_bob
//! at dt-carol only (dt-carol is the one node given its port), declaring
//! K_bob's two token forms and answering each `StateRequest` for F1 with
//! DT.14's own unsigned frame (`dt14_common::unsigned_answer`). It records the
//! requests it read and the answers it put. Each node is witnessed at the port
//! it reported, under its principal.
//!
//! ```bash
//! cargo test -j 2 -p moirai-interp --features network --test nw18_zenoh_transfer_l3 -- --test-threads=1 --nocapture
//! ```
#![cfg(feature = "network")]

mod dt14_common;
mod nw16a;
mod nw16b;
mod nw18;
mod nw18z;
#[path = "nw18_scen/transfer.rs"]
mod scen;

use std::sync::Arc;
use std::sync::atomic::Ordering;

struct ZDonor(nw18z::RawDonor);

impl scen::Donor for ZDonor {
    fn port(&self) -> u16 {
        self.0.port
    }
    fn linked(&self) -> usize {
        self.0.linked()
    }
    fn target(&self, f1: &str) {
        self.0.target(f1)
    }
    fn requests(&self) -> usize {
        self.0.requests.load(Ordering::SeqCst)
    }
    fn answered(&self) -> usize {
        self.0.answered.load(Ordering::SeqCst)
    }
    fn record(&self) -> String {
        format!(
            "raw Zenoh donor as {} on {}: {} linked, {} frames read, exchanges {:?}",
            self.0.as_id,
            self.0.port,
            self.linked(),
            self.0.frames_seen.load(Ordering::SeqCst),
            self.0.exchanges()
        )
    }
}

impl Drop for ZDonor {
    fn drop(&mut self) {
        println!(
            "NW.18 ZENOH DT.14 REPORT TRANSFER raw-donor {}",
            scen::Donor::record(self)
        );
    }
}

struct Zenoh;

impl scen::Transport for Zenoh {
    fn name(&self) -> &'static str {
        "zenoh"
    }
    fn prefix(&self) -> &'static str {
        "NW.18 ZENOH DT.14"
    }
    fn node_env(&self) -> Vec<(String, String)> {
        vec![("MOIRAI_TRANSPORT".into(), "zenoh".into())]
    }
    fn donor(&self, as_id: &str) -> Box<dyn scen::Donor> {
        match nw18z::RawDonor::start(
            "default",
            as_id,
            Arc::new(|f1: &str| dt14_common::unsigned_answer(f1)),
        ) {
            Ok(d) => Box::new(ZDonor(d)),
            Err(e) => {
                nw18::instrument("NW.18 ZENOH DT.14", "raw-donor", false, &e);
                nw18::instrument_error("NW.18 ZENOH DT.14", "set-up", e)
            }
        }
    }
    fn witness(&self, p: &dt14_common::Proc) -> Result<String, String> {
        nw18z::witness_peer(p.listen, &p.id)
    }
}

#[test]
fn nw18_dt14_transfer_zenoh() {
    if let Err(e) = nw16a::guard_scouting(&[]) {
        nw18::instrument_error("NW.18 ZENOH DT.14", "set-up", e);
    }
    scen::run(&Zenoh);
}
