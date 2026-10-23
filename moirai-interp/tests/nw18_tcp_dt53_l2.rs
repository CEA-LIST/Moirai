//! NW.18, P3's instrument control for the DT.53 row (vault
//! `spec/items/NW.18.md`, section 5): DT.53's nine node cases as NW.18
//! copied them (`nw18_scen/dt53.rs`), with `MOIRAI_TRANSPORT` unset. They pass
//! where `dt53_seed_l2` passes, which shows the copy kept every case.
//!
//! ```bash
//! cargo test -j 2 -p moirai-interp --features network --test nw18_tcp_dt53_l2 -- --test-threads=1 --nocapture
//! ```
#![cfg(feature = "network")]

#[path = "nw18_scen/dt53.rs"]
mod scen;

pub fn row() -> &'static dyn scen::Row {
    &scen::TcpRow
}
