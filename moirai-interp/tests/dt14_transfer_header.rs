//! DT.14 oracle, the JSON CRDT's own transfer header hook (vault
//! `spec/items/DT.14.md`; note 28 revision 3 section 3.6 step 9, DT.20's
//! `TransferHeader`). L1, in process: no node, no socket.
//!
//! The registered interface: `moirai_interp::network::transfer_header`, a
//! `fn(&ModelLog) -> moirai_network::state_transfer::TransferHeader`, the hook
//! `model_node` installs with `enable_transfer_header`. Handed a log, it
//! answers what that log says it is (the header's document id and rules
//! digest), the rules digest recomputed from the descriptor the log retains,
//! and whether the table the log carries is the one that descriptor builds.
//!
//! The ground truth is the JSON CRDT's rules descriptor and the digest rule
//! (`moirai_semantics::metamodel_digest`): a log opened by `Install` under the
//! JSON rules, read back, and the same log with its retained descriptor or its
//! table swapped for another descriptor's, through the serialized form a state
//! transfer carries (`TransferableLog`, serde).
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-interp --features network \
//!     --test dt14_transfer_header -- --nocapture
//! ```
#![cfg(feature = "network")]

mod dt14_common;

use dt14_common::{Checks, Json};
use moirai_interp::testing::{BT_DESCRIPTOR, JSON_DESCRIPTOR};
use moirai_interp::{ModelLog, ModelOp};
use moirai_protocol::broadcast::tcsb::Tcsb;
use moirai_protocol::log_id::LogId;
use moirai_protocol::replica::{IsReplica, Replica};
use moirai_semantics::metamodel_digest;
use serde_json::Value;

type Rep = Replica<ModelLog, Tcsb<ModelOp>>;

const F1: &str = "d14f1d14f1d14f1d14f1d14f1d14f1d1_json";

fn digest_of(text: &str) -> String {
    metamodel_digest(&serde_json::from_str::<Value>(text).expect("a fixture is JSON"))
}

fn bytes(hex: &str) -> Option<[u8; 32]> {
    if hex.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, chunk) in hex.as_bytes().chunks(2).enumerate() {
        out[i] = u8::from_str_radix(std::str::from_utf8(chunk).ok()?, 16).ok()?;
    }
    Some(out)
}

/// A log opened by `Install` under `descriptor`, with one write in it.
fn opened(descriptor: &str, with_write: bool) -> Rep {
    let mut replica: Rep =
        Replica::bootstrap_with_log_id("a".to_string(), &["a"], LogId::parse(F1).expect("an id"));
    replica
        .send(ModelOp::Install {
            model_id: F1.to_string(),
            metamodel_id: digest_of(descriptor),
            descriptor: descriptor.to_string(),
        })
        .unwrap_or_else(|why| panic!("DT.14 HARNESS ERROR install: {why:?}"));
    if with_write {
        replica
            .send(Json::new().put("A0", 'a'))
            .unwrap_or_else(|why| panic!("DT.14 HARNESS ERROR write: {why:?}"));
    }
    replica
}

/// The log as a transfer carries it, read back after `edit`.
fn carried(log: &ModelLog, edit: impl FnOnce(&mut serde_json::Map<String, Value>)) -> ModelLog {
    let mut value = serde_json::to_value(log).expect("a log serializes");
    let fields = value
        .as_object_mut()
        .unwrap_or_else(|| panic!("DT.14 HARNESS ERROR carried: a log serializes as an object"));
    edit(fields);
    serde_json::from_value(value)
        .unwrap_or_else(|e| panic!("DT.14 HARNESS ERROR carried: the edited log reads back: {e}"))
}

#[test]
fn dt14_json_transfer_header() {
    let mut c = Checks::new("HOOK", &["HK-1", "HK-2", "HK-3", "HK-4"]);
    let hook = moirai_interp::network::transfer_header;
    let json = bytes(&digest_of(JSON_DESCRIPTOR));
    let bt = bytes(&digest_of(BT_DESCRIPTOR));

    // HK-1: an honest log, as a donor exports it and a joiner reads it back.
    let a = opened(JSON_DESCRIPTOR, true);
    let honest = carried(a.state(), |_| {});
    let h = hook(&honest);
    c.check(
        "HK-1",
        h.document_id.as_deref() == Some(F1)
            && h.header_rules_digest == json
            && h.retained_rules_digest == json
            && h.table_matches,
        format!(
            "document {:?}; header digest {}; retained digest {}; table matches {}",
            h.document_id,
            h.header_rules_digest == json,
            h.retained_rules_digest == json,
            h.table_matches
        ),
    );

    // HK-2: the retained descriptor swapped for another; the header unchanged.
    let fields = serde_json::to_value(a.state()).expect("a log serializes");
    if !fields["descriptor"].is_string() || fields["sem"].is_null() {
        panic!(
            "DT.14 HARNESS ERROR the serialized log has no `descriptor` string or `sem` table: {}",
            fields
                .as_object()
                .map(|o| o.keys().cloned().collect::<Vec<_>>().join(","))
                .unwrap_or_default()
        );
    }
    let swapped = carried(a.state(), |f| {
        f.insert(
            "descriptor".into(),
            Value::String(BT_DESCRIPTOR.to_string()),
        );
    });
    let h = hook(&swapped);
    c.check(
        "HK-2",
        h.document_id.as_deref() == Some(F1)
            && h.header_rules_digest == json
            && h.retained_rules_digest == bt,
        format!(
            "header digest is JSON's {}; retained digest is the swapped descriptor's {}",
            h.header_rules_digest == json,
            h.retained_rules_digest == bt
        ),
    );

    // HK-3: the table swapped for another descriptor's; the descriptor kept.
    let other = opened(BT_DESCRIPTOR, false);
    let other_table = serde_json::to_value(other.state()).expect("a log serializes")["sem"].clone();
    let retabled = carried(a.state(), |f| {
        f.insert("sem".into(), other_table);
    });
    let h = hook(&retabled);
    c.check(
        "HK-3",
        h.header_rules_digest == json && h.retained_rules_digest == json && !h.table_matches,
        format!(
            "digests JSON's {} {}; table matches {}",
            h.header_rules_digest == json,
            h.retained_rules_digest == json,
            h.table_matches
        ),
    );

    // HK-4: a log nobody opened names no document and no rules.
    let unopened: Rep =
        Replica::bootstrap_with_log_id("b".to_string(), &["b"], LogId::parse(F1).expect("an id"));
    let h = hook(unopened.state());
    c.check(
        "HK-4",
        h.document_id.is_none() && h.header_rules_digest.is_none(),
        format!(
            "document {:?}; header digest {:?}",
            h.document_id, h.header_rules_digest
        ),
    );
    c.finish(None);
}
