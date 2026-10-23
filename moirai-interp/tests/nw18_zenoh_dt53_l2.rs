//! NW.18, P3, the Zenoh row of DT.53 (vault `spec/items/NW.18.md`, section
//! 5): DT.53's nine node cases (`nw18_scen/dt53.rs`) with
//! `MOIRAI_TRANSPORT=zenoh` given explicitly to every node (peer mode, no
//! peers, `LISTEN_PORT=0`). The six refusal cases (three of claim 1, two of
//! claim 2, registered apart) must refuse before any Zenoh session opens; the
//! four started nodes are witnessed while they run, by their token at the
//! port they reported, under `REPLICA_ID` when ungoverned and under the seed's
//! principal when governed.
//!
//! ```bash
//! cargo test -j 2 -p moirai-interp --features network --test nw18_zenoh_dt53_l2 -- --test-threads=1 --nocapture
//! ```
#![cfg(feature = "network")]

mod nw16a;
mod nw16b;
mod nw18;
mod nw18z;
#[path = "nw18_scen/dt53.rs"]
mod scen;

use serde_json::Value;

struct ZenohRow;

impl scen::Row for ZenohRow {
    fn name(&self) -> &'static str {
        "zenoh"
    }
    fn prefix(&self) -> &'static str {
        "NW.18 ZENOH DT.53"
    }
    fn env(&self) -> Vec<(String, String)> {
        vec![("MOIRAI_TRANSPORT".into(), "zenoh".into())]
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
        panic!("NW.18 ZENOH DT.53 HARNESS ERROR set-up: {e}");
    }
    &ZenohRow
}
