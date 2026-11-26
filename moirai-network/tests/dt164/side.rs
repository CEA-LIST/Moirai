//! DT.164a5a oracle shim (spec: cea-cdrt-knowledge/spec/items/DT.164a5a.md; port
//! design spec/items/DT.164a-port-design.md, section 2.4): the names 388715b's
//! network tests used that model-store's API spells differently.
//!
//! S1: 388715b had one `LogId`, in `moirai-protocol`. Here the governance tests'
//! harness (DT.164a3's `moirai-governance/tests/dt164/side.rs`) keeps its own text
//! id and the node takes `moirai_network::log_id::LogId`; both carry the same
//! text, so `net()` turns either into the network's.
//! S8: a protocol message carries no log id; the network envelope does.
#![allow(dead_code)]

use std::fmt::Display;

use moirai_network::message::{BatchMessage, EventMessage, SinceMessage};
use moirai_protocol::broadcast::message as protocol;

pub use moirai_network::log_id::LogId as NetLogId;

/// S1: the network log id of a log id's text.
pub trait Net {
    fn net(&self) -> NetLogId;
}

impl<T: Display + ?Sized> Net for T {
    fn net(&self) -> NetLogId {
        let text = self.to_string();
        NetLogId::parse(&text)
            .unwrap_or_else(|e| panic!("DT.164a5a SHIM: log id {text} parses: {e:?}"))
    }
}

/// S8: a protocol event message in the network envelope of `log`.
pub fn envelope<P: Clone>(message: &protocol::EventMessage<P>, log: &impl Net) -> EventMessage<P> {
    EventMessage::new(
        message.event().clone(),
        message.resolver().clone(),
        log.net(),
    )
}

/// S8: a protocol batch message in the network envelope of `log`.
pub fn batch_envelope<P: Clone>(
    message: &protocol::BatchMessage<P>,
    log: &impl Net,
) -> BatchMessage<P> {
    BatchMessage::new(
        message.batch().clone(),
        message.resolver().clone(),
        log.net(),
    )
}

/// S8: the protocol message inside a network event envelope.
pub fn opened<P: Clone>(message: &EventMessage<P>) -> protocol::EventMessage<P> {
    protocol::EventMessage::new(message.event().clone(), message.resolver().clone())
}

/// S8: the protocol message inside a network batch envelope.
pub fn opened_batch<P: Clone>(message: &BatchMessage<P>) -> protocol::BatchMessage<P> {
    protocol::BatchMessage::new(message.batch().clone(), message.resolver().clone())
}

/// S8: a protocol since message in the network envelope of `log`.
pub fn since_envelope(message: &protocol::SinceMessage, log: &impl Net) -> SinceMessage {
    SinceMessage::new(
        message.since().clone(),
        message.resolver().clone(),
        log.net(),
    )
}

/// S8: the protocol since message inside a network envelope.
pub fn opened_since(message: &SinceMessage) -> protocol::SinceMessage {
    protocol::SinceMessage::new(message.since().clone(), message.resolver().clone())
}
