//! NW.18, P3's instrument control for the DT.16 row (vault
//! `spec/items/NW.18.md`, section 5): DT.16's capture scenario as NW.18
//! copied it (`nw18_scen/dt16.rs`), on the TCP wire, DT.16's own two relays.
//! It passes where `dt16_capture_l3` passes, which shows the copy kept every
//! check; the Zenoh row runs the same copy through the frame bridge.
//!
//! ```bash
//! cargo test -j 2 -p moirai-interp --features network --test nw18_tcp_dt16_l3 -- --test-threads=1 --nocapture
//! ```
#![cfg(feature = "network")]

mod dt14_common;
mod dt16_common;
mod nw18;
#[path = "nw18_scen/dt16.rs"]
mod scen;

#[test]
fn nw18_dt16_capture_tcp() {
    let wire = nw18::TcpWire::start();
    let mut c = nw18::Checks::new("NW.18 TCP DT.16", "CAPTURE", scen::IDS);
    // DT.171: the fixture is minted before the wire starts (`nw18_scen/dt16.rs`).
    let minted = dt14_common::mint_fixture(&dt14_common::scratch("nw18-dt16-tcp"));
    let stopped = scen::scenario(&mut c, &wire, minted).err();
    c.report("wire", nw18::Wire::report(&wire));
    c.finish(stopped);
}
