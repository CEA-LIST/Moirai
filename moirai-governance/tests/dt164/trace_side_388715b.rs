//! DT.164a4 trace shim on 388715b (spec: cea-cdrt-knowledge/spec/items/DT.164a4.md):
//! the twin of trace_side.rs, with the same names on 388715b's API. The runner
//! tests/dt164/a4/run.sh copies it over trace_side.rs in its archive of 388715b.
use moirai_protocol::{broadcast::message::EventMessage, log_id::LogId};

use crate::dt12a_common::{Node, R, Rec, Reg, wire};

/// The full StabilitySnapshot, field for field.
pub struct Stab {
    pub stable_version: Vec<(String, usize)>,
    pub stable_prefix: usize,
    pub delivered: usize,
    pub known_replicas: usize,
    pub pending: usize,
    pub held: usize,
    pub dropped_holds: u64,
    pub retained: usize,
}

pub fn stability(r: &R) -> Stab {
    let s = r.stability();
    Stab {
        stable_version: s.stable_version,
        stable_prefix: s.stable_prefix,
        delivered: s.delivered,
        known_replicas: s.known_replicas,
        pending: s.pending,
        held: s.held,
        dropped_holds: s.dropped_holds,
        retained: s.retained,
    }
}

/// A frame offered to another log of the same node: the event as it was
/// signed, in an envelope naming that log, so that it passes the foreign-log
/// check and meets the signature check (DT.18, O8).
pub fn readdress(message: &EventMessage<Reg>, to: &LogId) -> EventMessage<Reg> {
    EventMessage::new(message.event().clone(), message.resolver().clone(), to.clone())
}

/// A state transfer from donor to joiner across the wire; Err carries
/// AdoptRefused's numbers (delivered, held, refuted).
pub fn join(joiner: &mut Node, donor: &Node, label: &str) -> Result<(), (usize, usize, usize)> {
    let snapshot = wire(&donor.r(label).snapshot());
    let state = Rec::from_state(wire(&donor.r(label).log().inner));
    joiner
        .r_mut(label)
        .adopt(snapshot, state)
        .map_err(|e| (e.delivered, e.held, e.refuted))
}
