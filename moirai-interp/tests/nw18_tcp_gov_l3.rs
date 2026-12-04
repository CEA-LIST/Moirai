//! NW.18, P3b's TCP controls (vault `spec/items/NW.18.md`, section 5.6): the
//! governance checks of `nw18_scen/gov.rs` on TCP, the default, each the
//! control of the same check on Zenoh (`nw18_zenoh_gov_l3`). Peers are listed
//! in `PEERS`; the wire of checks 3 to 6 is DT.03's two relays.
//!
//! ```bash
//! cargo build -j 2 -p moirai-interp --features network --example model_node
//! cargo build -j 2 -p gov-mint
//! cargo test -j 2 -p moirai-interp --features network --test nw18_tcp_gov_l3 -- --test-threads=1 --nocapture
//! ```
#![cfg(feature = "network")]

mod dt14_common;
#[path = "nw18_scen/gov.rs"]
mod gov;
mod nw18;

use dt14_common::Proc;
use gov::{Row, Topo};

/// The strangers' process (DT.14's writer, or `dt-zed0`): this binary run
/// again by the scenarios, never by cargo on its own.
#[test]
#[ignore = "a stranger's process, started by the NW.18 scenarios themselves"]
fn dt14_xavier_stranger_node() {
    gov::stranger_main();
}

/// DT.171: the wired checks' fixture, minted before the wire starts.
fn mint(tag: &str) -> Result<dt14_common::Minted, String> {
    dt14_common::mint_fixture(&dt14_common::scratch(&format!("nw18-gov-mint-{tag}")))
}

struct Tcp;

impl Row for Tcp {
    fn transport(&self) -> &'static str {
        "tcp"
    }
    fn prefix(&self) -> &'static str {
        "NW.18 TCP P3B"
    }
    fn env(&self, _topo: Topo) -> Vec<(String, String)> {
        // NW.20 pin P-15 (vault spec/items/NW.20.md, section 4): each check's
        // TCP control.
        vec![("MOIRAI_TRANSPORT".into(), "tcp".into())]
    }
    fn witness(&self, _topo: Topo, _p: &Proc) -> Result<String, String> {
        Ok("tcp".into())
    }
    fn no_token(&self, _topo: Topo, _p: &Proc, _name: &str) -> Result<String, String> {
        Ok("tcp".into())
    }
}

#[test]
fn p3b_1_discovery_listed() {
    gov::discovery(&Tcp, Topo::Listed);
}

#[test]
fn p3b_1_ungoverned_control_listed() {
    gov::ungoverned_control(&Tcp, Topo::Listed);
}

#[test]
fn p3b_3_missing_cut() {
    gov::missing_cut(&Tcp, &nw18::TcpWire::start(), mint("m"));
}

#[test]
fn p3b_4_destination() {
    gov::destination(&Tcp, &nw18::TcpWire::start(), mint("n"));
}

#[test]
fn p3b_5_6_transfer_binding() {
    gov::transfer_binding(&Tcp, &nw18::TcpWire::start(), mint("b"));
}

#[test]
fn p3b_7_early_listed() {
    gov::early(&Tcp, Topo::Listed);
}
