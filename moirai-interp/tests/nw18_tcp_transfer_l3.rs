//! NW.18, P3's instrument control for the DT.14 transfer row (vault
//! `spec/items/NW.18.md`, section 5): DT.14's transfer case as NW.18 copied it
//! (`nw18_scen/transfer.rs`), on TCP with DT.14's own forger. It passes where
//! `dt14_governed_nodes_l3::dt14_transfer_cases` passes, which shows the copy
//! kept every check.
//!
//! ```bash
//! cargo test -j 2 -p moirai-interp --features network --test nw18_tcp_transfer_l3 -- --test-threads=1 --nocapture
//! ```
#![cfg(feature = "network")]

mod dt14_common;
mod nw18;
#[path = "nw18_scen/transfer.rs"]
mod scen;

#[test]
fn nw18_dt14_transfer_tcp() {
    scen::run(&scen::Tcp);
}
