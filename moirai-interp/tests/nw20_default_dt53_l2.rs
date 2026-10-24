//! NW.20, P4's DEFAULT-DT53 row (vault `spec/items/NW.20.md`, section 2,
//! P4): DT.53's nine node cases as NW.18 copied them (`nw18_scen/dt53.rs`),
//! with no transport variable at all. DT.53 clears each child's environment,
//! so every node runs on the default. The five refusal cases (three of claim
//! 1, two of claim 2, registered apart) must refuse before any Zenoh session
//! opens; the four started nodes must be witnessed on Zenoh while they run,
//! by their token at the port they reported, under `REPLICA_ID` when
//! ungoverned and under the seed's principal when governed. NW.18's Zenoh row
//! (`nw18_zenoh_dt53_l2`) is this row with `MOIRAI_TRANSPORT=zenoh` given; this
//! file differs from it in `env` (empty), the names and the prefix.
//!
//! ```bash
//! cargo test -j 2 -p moirai-interp --features network --test nw20_default_dt53_l2 -- --test-threads=1 --nocapture
//! ```
#![cfg(feature = "network")]

mod nw16a;
mod nw16b;
mod nw18;
mod nw18z;
#[path = "nw18_scen/dt53.rs"]
mod scen;

use serde_json::Value;

struct DefaultRow;

impl scen::Row for DefaultRow {
    fn name(&self) -> &'static str {
        "default"
    }
    fn prefix(&self) -> &'static str {
        "NW.20 DEFAULT DT.53"
    }
    fn env(&self) -> Vec<(String, String)> {
        Vec::new()
    }
    fn witness(&self, report: &Value) -> Result<String, String> {
        let port = report["listen_port"]
            .as_u64()
            .and_then(|p| u16::try_from(p).ok())
            .filter(|p| *p != 0)
            .ok_or_else(|| {
                format!("NW18 PEER WITNESS: the report names no listen port: {report}")
            })?;
        let id = report["replica_id"].as_str().ok_or_else(|| {
            format!("NW18 PEER WITNESS: the report names no replica_id: {report}")
        })?;
        nw16a::token_at(port, id, nw18z::WITNESS_TIMEOUT)
            .map(|key| format!("token {key} at port {port}"))
            .map_err(|why| format!("NW18 PEER WITNESS: {why}"))
    }
    fn witnessed(
        &self,
        w: &Option<Result<String, String>>,
        expected: &str,
    ) -> Result<String, String> {
        match w {
            Some(Ok(text)) if text.contains(&format!("/node/{expected} at port")) => {
                Ok(text.clone())
            }
            Some(Ok(text)) => Err(format!("NW18 PEER WITNESS: not {expected}'s token: {text}")),
            Some(Err(e)) => Err(e.clone()),
            None => Err("NW18 PEER WITNESS: no witness was taken".into()),
        }
    }
    fn refused_before_session(&self, log: &str) -> bool {
        !log.contains(scen::ZENOH_SESSION_LINE)
    }
}

pub fn row() -> &'static dyn scen::Row {
    if let Err(e) = nw16a::guard_scouting(&[]) {
        panic!("NW.20 DEFAULT DT.53 HARNESS ERROR set-up: {e}");
    }
    &DefaultRow
}
