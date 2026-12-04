//! NW.18, P3, the Zenoh row of DT.16 (vault `spec/items/NW.18.md`, section
//! 5): DT.16's capture scenario (`nw18_scen/dt16.rs`, DT.16's checks) with
//! dt-alice and dt-bob as Zenoh clients of two unlinked routers, joined only
//! by the frame bridge (`nw18z::Bridge`), which holds every copy of
//! `DT16-PRED` bound for dt-bob as DT.16's relays do. Each node is witnessed
//! under its principal on its own router before anything is mirrored. The
//! bridge's own controls are `nw18_bridge_controls_l3`.
//!
//! ```bash
//! cargo test -j 2 -p moirai-interp --features network --test nw18_zenoh_dt16_l3 -- --test-threads=1 --nocapture
//! ```
#![cfg(feature = "network")]

mod dt14_common;
mod dt16_common;
mod nw16a;
mod nw16b;
mod nw18;
mod nw18z;
#[path = "nw18_scen/dt16.rs"]
mod scen;

#[test]
fn nw18_dt16_capture_zenoh() {
    const P: &str = "NW.18 ZENOH DT.16";
    if let Err(e) = nw16a::guard_scouting(&[]) {
        nw18::instrument(P, "scouting-guard", false, &e);
        nw18::instrument_error(P, "set-up", e);
    }
    let dir = dt14_common::scratch("nw18-dt16-zenoh");
    // DT.171: the fixture is minted first, and the bridge watches its session
    // (a governed node's session is its genesis's hash).
    let minted = dt14_common::mint_fixture(&dir);
    let session = minted
        .as_ref()
        .map(|m| m.session())
        .unwrap_or_else(|_| "nw18".into());
    let wire = match nw18z::Bridge::start(&dir, &session) {
        Ok(b) => b,
        Err(e) => {
            nw18::instrument(P, "bridge", false, &e);
            nw18::instrument_error(P, "set-up", e)
        }
    };
    let mut c = nw18::Checks::new(P, "CAPTURE", scen::IDS);
    let stopped = scen::scenario(&mut c, &wire, minted).err();
    c.report("wire", nw18::Wire::report(&wire));
    let unlinked = wire.unlinked();
    nw18::instrument(
        P,
        "routers-unlinked",
        unlinked.is_ok(),
        format!("{unlinked:?}"),
    );
    c.finish(stopped);
}
