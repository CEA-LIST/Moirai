//! NW.18, P3b on Zenoh (vault `spec/items/NW.18.md`, section 5.6): the
//! governance checks of `nw18_scen/gov.rs` with every node on Zenoh. Check 1
//! and its ungoverned control run three topologies: peers listed in `PEERS`
//! (the self-only bootstrap with peer names given), peers introduced by a
//! router (no `PEERS`) and clients of a router. Checks 3 to 6 run through the
//! frame bridge (`nw18z::Bridge`); check 7 on a listed peer and on a client.
//! Every node is witnessed under its principal: a peer at the port it
//! reported, a client by its tokens on its router.
//!
//! ```bash
//! cargo test -j 2 -p moirai-router --test nw16b_router_config_l1        # first
//! cargo build -j 2 -p moirai-interp --features network --example model_node
//! cargo build -j 2 -p moirai-router
//! cargo build -j 2 -p gov-mint
//! cargo test -j 2 -p moirai-interp --features network --test nw18_zenoh_gov_l3 -- --test-threads=1 --nocapture
//! ```
#![cfg(feature = "network")]

mod dt14_common;
#[path = "nw18_scen/gov.rs"]
mod gov;
mod nw16a;
mod nw16b;
mod nw18;
mod nw18z;

use std::time::Duration;

use dt14_common::Proc;
use gov::{Row, Topo};
use zenoh::Wait;

const P: &str = "NW.18 ZENOH P3B";
const S: &str = "default";

#[test]
#[ignore = "a stranger's process, started by the NW.18 scenarios themselves"]
fn dt14_xavier_stranger_node() {
    gov::stranger_main();
}

struct Zenoh;

impl Row for Zenoh {
    fn transport(&self) -> &'static str {
        "zenoh"
    }
    fn prefix(&self) -> &'static str {
        P
    }
    fn env(&self, topo: Topo) -> Vec<(String, String)> {
        let mut env = vec![("MOIRAI_TRANSPORT".to_owned(), "zenoh".to_owned())];
        match topo {
            Topo::Listed => {}
            Topo::RouterPeers(r) => env.push(("ZENOH_ROUTER".into(), format!("tcp/127.0.0.1:{r}"))),
            Topo::RouterClients(r) => {
                env.push(("ZENOH_ROUTER".into(), format!("tcp/127.0.0.1:{r}")));
                env.push(("ZENOH_MODE".into(), "client".into()));
                env.push(("LISTEN_PORT".into(), nw18::placeholder_port().to_string()));
            }
        }
        env
    }
    fn witness(&self, topo: Topo, p: &Proc) -> Result<String, String> {
        match topo {
            Topo::RouterClients(r) => nw18z::witness_client(S, r, &p.id, p.child.id(), p.http),
            _ => nw18z::witness_peer(p.listen, &p.id),
        }
    }
    fn no_token(&self, topo: Topo, p: &Proc, name: &str) -> Result<String, String> {
        let session = match topo {
            Topo::RouterClients(r) => nw18z::client_session(r)?,
            _ => nw16a::raw_session(&[p.listen])?,
        };
        std::thread::sleep(Duration::from_secs(1));
        let prefix = format!("moirai/{S}/node/{name}");
        let found = nw18z::tokens_under(&session, &prefix);
        let all = nw18z::tokens_under(&session, &format!("moirai/{S}/node"));
        let _ = session.close().wait();
        if found.is_empty() && !all.is_empty() {
            Ok(format!("no token under {name}; tokens seen {all:?}"))
        } else {
            Err(format!(
                "NW18 PRINCIPAL WITNESS: tokens under {name}: {found:?}; all tokens seen {all:?}"
            ))
        }
    }
}

fn guard() {
    if let Err(e) = nw16a::guard_scouting(&[]) {
        nw18::instrument_error(P, "set-up", e);
    }
}

/// A router of this test's own, on port 0.
fn router(tag: &str) -> nw16b::Router {
    let dir = dt14_common::scratch(&format!("nw18-zenoh-router-{tag}"));
    nw18z::router(&dir).unwrap_or_else(|e| {
        nw18::instrument(P, "router", false, &e);
        nw18::instrument_error(P, "set-up", e)
    })
}

/// DT.171: the wired checks' fixture, minted first, and the bridge on its
/// session (a governed node's session is its genesis's hash).
fn bridge(tag: &str) -> (nw18z::Bridge, Result<dt14_common::Minted, String>) {
    let dir = dt14_common::scratch(&format!("nw18-zenoh-bridge-{tag}"));
    let minted = dt14_common::mint_fixture(&dt14_common::scratch(&format!("nw18-gov-mint-{tag}")));
    let session = minted
        .as_ref()
        .map(|m| m.session())
        .unwrap_or_else(|_| S.into());
    let b = nw18z::Bridge::start(&dir, &session).unwrap_or_else(|e| {
        nw18::instrument(P, "bridge", false, &e);
        nw18::instrument_error(P, "set-up", e)
    });
    (b, minted)
}

#[test]
fn p3b_1_discovery_listed() {
    guard();
    gov::discovery(&Zenoh, Topo::Listed);
}

#[test]
fn p3b_1_discovery_router_peers() {
    guard();
    let r = router("d-r");
    gov::discovery(&Zenoh, Topo::RouterPeers(r.port));
}

#[test]
fn p3b_1_discovery_router_clients() {
    guard();
    let r = router("d-c");
    gov::discovery(&Zenoh, Topo::RouterClients(r.port));
}

#[test]
fn p3b_1_ungoverned_control_listed() {
    guard();
    gov::ungoverned_control(&Zenoh, Topo::Listed);
}

#[test]
fn p3b_1_ungoverned_control_router_peers() {
    guard();
    let r = router("u-r");
    gov::ungoverned_control(&Zenoh, Topo::RouterPeers(r.port));
}

#[test]
fn p3b_1_ungoverned_control_router_clients() {
    guard();
    let r = router("u-c");
    gov::ungoverned_control(&Zenoh, Topo::RouterClients(r.port));
}

#[test]
fn p3b_3_missing_cut() {
    guard();
    let (b, minted) = bridge("m");
    gov::missing_cut(&Zenoh, &b, minted);
    let u = b.unlinked();
    nw18::instrument(P, "routers-unlinked", u.is_ok(), format!("{u:?}"));
}

#[test]
fn p3b_4_destination() {
    guard();
    let (b, minted) = bridge("n");
    gov::destination(&Zenoh, &b, minted);
    let u = b.unlinked();
    nw18::instrument(P, "routers-unlinked", u.is_ok(), format!("{u:?}"));
}

#[test]
fn p3b_5_6_transfer_binding() {
    guard();
    let (b, minted) = bridge("b");
    gov::transfer_binding(&Zenoh, &b, minted);
    let u = b.unlinked();
    nw18::instrument(P, "routers-unlinked", u.is_ok(), format!("{u:?}"));
}

#[test]
fn p3b_7_early_listed() {
    guard();
    gov::early(&Zenoh, Topo::Listed);
}

#[test]
fn p3b_7_early_router_clients() {
    guard();
    let r = router("e-c");
    gov::early(&Zenoh, Topo::RouterClients(r.port));
}
