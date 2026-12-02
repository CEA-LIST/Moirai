//! What a node has to know to host a [`ModelLog`]: how to read one out.
//!
//! # Why the impl is here and not there
//!
//! `QueryableLog` is `moirai-state-json`'s trait and [`ModelLog`] is this
//! crate's type, so the orphan rule allows the impl in either crate and in no
//! third one. Writing it there would mean `moirai-state-json` naming a model
//! log, which is exactly what criterion I-A10 forbids; writing it here costs
//! one optional dependency and no concept at all. `moirai-state-json` depends
//! on `moirai-protocol` and `serde_json`, never on this crate, so the edge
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

use moirai_protocol::broadcast::tcsb::Tcsb;
use moirai_protocol::data_type::query::Read;
use moirai_protocol::replica::{IsReplica, Replica};
use moirai_state_json::QueryableLog;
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
