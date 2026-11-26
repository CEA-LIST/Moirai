//! DT.164a4 trace shim (spec: cea-cdrt-knowledge/spec/items/DT.164a4.md; port design
//! section 2.4 and 3.4): what dt164_trace.rs reads through a name the two APIs spell
//! differently, on this tree. Its twin trace_side_388715b.rs gives the same names on
//! 388715b, and tests/dt164/a4/run.sh puts it in this file's place there. A file of
//! its own rather than dt164/side.rs because dt12a_common already includes side.rs,
//! whose exported macro cannot be defined twice in one test crate.
use moirai_protocol::broadcast::message::EventMessage;

use crate::dt12a_common::{LogId, Node, R, Rec, Reg, Stability, wire};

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

/// A frame offered to another log of the same node. A protocol message carries
/// no log id on this tree (the envelope is moirai-network's), so the copy is
/// the frame as it was signed.
pub fn readdress(message: &EventMessage<Reg>, _to: &LogId) -> EventMessage<Reg> {
    EventMessage::new(message.event().clone(), message.resolver().clone())
}

/// A state transfer from donor to joiner across the wire; Err carries
/// AdoptRefused's numbers (delivered, held, refuted).
pub fn join(joiner: &mut Node, donor: &Node, label: &str) -> Result<(), (usize, usize, usize)> {
    let snapshot = wire(&donor.r(label).snapshot());
    let state = Rec::from_state(wire(&donor.r(label).log().inner));
    joiner
        .r_mut(label)
        .try_adopt(snapshot, state)
        .map_err(|e| (e.delivered, e.held, e.refuted))
}
