//! What a node has to know to host a [`ModelLog`]: how to read one out.
//!
//! # Why the impl is here and not there
//!
//! `QueryableLog` is `moirai-network`'s trait and [`ModelLog`] is this
//! crate's type, so the orphan rule allows the impl in either crate and in no
//! third one. Writing it there would mean `moirai-network` naming a model
//! log, which is exactly what criterion I-A10 forbids; writing it here costs
//! one optional dependency and no concept at all. `moirai-network` depends on
//! `moirai-crdt` and `moirai-protocol`, never on this crate, so the edge
//! added here closes no cycle.
//!
//! Behind the `network` feature, off by default: every other test in this
//! crate runs a log in process and has no use for a socket.
//!
//! # What `GET /api/state` answers with
//!
//! The canonical form of `02 Validation Plan` §2, which is what
//! [`crate::eval`] builds — the same document the in-process tests and the
//! equivalence oracle compare, so a scenario driving three replicas over HTTP
//! and a scenario driving two twins in memory are reading the same thing.
//! A model whose log has no table yet reads `null`.
//!
//! # And what `GET /api/model/{id}/state/identified` answers with
//!
//! The same document with every element's store identity under `__id`
//! ([`crate::eval::read_identified`]). An opt-in read beside the default one,
//! so a reader that wants a plain document, a JSON model's above all, keeps
//! getting exactly that.
//!
//! # And what a governed joiner reads from a transferred log
//!
//! [`transfer_header`], the hook `model_node` installs with
//! `enable_transfer_header` (DT.14; note 28 section 3.6 step 9): the
//! document id and rules digest the log's header names, the rules digest
//! recomputed from the descriptor the log retains, and whether the table it
//! carries is the one that descriptor builds. It reads and compares nothing
//! else; the node compares what it answers with the request and the donor's
//! statement.

use moirai_network::query::QueryableLog;
use moirai_network::state_transfer::{TransferHeader, key_bytes_of};
use moirai_protocol::broadcast::tcsb::Tcsb;
use moirai_protocol::data_type::query::Read;
use moirai_protocol::replica::{IsReplica, Replica};
use moirai_semantics::{from_descriptor, metamodel_digest};
use serde_json::Value;

use crate::eval::read_identified;
use crate::log::ModelLog;
use crate::op::ModelOp;

impl QueryableLog for ModelLog {
    fn query_state_json(replica: &Replica<Self, Tcsb<ModelOp>>) -> Value {
        replica.query(&Read::new())
    }

    /// The same document with every element's store identity in it, which is
    /// what `GET /api/model/{id}/state/identified` answers: see
    /// [`crate::eval::read_identified`]. Once the model is cut (SI.12), the
    /// document the migrating replica served when it cut.
    fn query_identified_state_json(replica: &Replica<Self, Tcsb<ModelOp>>) -> Value {
        let log = replica.state();
        if let Some(frozen) = log.frozen_identified() {
            return frozen.clone();
        }
        match log.semantics() {
            Some(sem) => read_identified(sem, log.root()),
            None => Value::Null,
        }
    }
}

/// What a transferred [`ModelLog`] says it is, read by the node's own rules.
///
/// - `document_id` and `header_rules_digest`: the header's model id and
///   rules digest (`ModelHeader::metamodel_id`), as `Install` wrote them;
///   none for a log no `Install` opened, and no digest for a header whose
///   digest is not 64 lowercase hexadecimal characters.
/// - `retained_rules_digest`: [`metamodel_digest`] of the descriptor the log
///   retains, recomputed here, never read from the header.
/// - `table_matches`: whether the table the log carries is the one
///   [`from_descriptor`] builds from that descriptor; false when either is
///   missing or the descriptor does not parse.
pub fn transfer_header(log: &ModelLog) -> TransferHeader {
    let header = log.header();
    let retained = log
        .descriptor()
        .and_then(|text| serde_json::from_str::<Value>(text).ok());
    let table_matches = match (&retained, log.semantics()) {
        (Some(descriptor), Some(carried)) => {
            from_descriptor(descriptor).is_ok_and(|built| built == **carried)
        }
        _ => false,
    };
    TransferHeader {
        document_id: header.map(|h| h.model_id.clone()),
        header_rules_digest: header.and_then(|h| key_bytes_of(&h.metamodel_id)),
        retained_rules_digest: retained
            .as_ref()
            .and_then(|descriptor| key_bytes_of(&metamodel_digest(descriptor))),
        table_matches,
    }
}
