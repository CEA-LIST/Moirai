//! NW.31p oracle, the parts its three files share (vault
//! spec/items/NW.31p.md): json.ecore's table, its operations, the members and
//! the log ids.
#![allow(dead_code)]

use moirai_interp::testing::{JSON_DESCRIPTOR, class_slot, feature_slot, install};
use moirai_interp::{InstanceOp, LeafOp, ModelOp, Scalar};
use moirai_semantics::{MetamodelSemantics, from_descriptor};
use serde_json::Value;

pub const MODEL: &str = "nw31p-model";
pub const MEMBERS: [&str; 3] = ["ann", "bob", "cy"];
pub const LOG: &str = "c0de0c0de0c0de0c0de0c0de0c0de0c0";
pub const OTHER: &str = "0dd50dd50dd50dd50dd50dd50dd50dd5";

/// The `Install` that opens the model on json.ecore.
pub fn open_op() -> ModelOp {
    install(
        MODEL,
        &serde_json::from_str(JSON_DESCRIPTOR).expect("the fixture is JSON"),
    )
}

/// `{key: "<ch>"}` on the root object, as nw03_joiner_writes_l3.rs writes it.
pub fn put(key: &str, ch: char) -> ModelOp {
    let sem = from_descriptor(&serde_json::from_str(JSON_DESCRIPTOR).expect("the fixture is JSON"))
        .expect("the fixture is a descriptor this crate reads");
    let is = |sem: &MetamodelSemantics, class: &str, inner| {
        InstanceOp::variant(class_slot(sem, class), inner)
    };
    let at = |sem: &MetamodelSemantics, class: &str, feature: &str, inner| {
        InstanceOp::field(feature_slot(sem, class_slot(sem, class), feature), inner)
    };
    let string = is(
        &sem,
        "String",
        at(
            &sem,
            "String",
            "value",
            InstanceOp::Leaf(LeafOp::InsertChar { pos: 0, ch }),
        ),
    );
    is(
        &sem,
        "Object",
        at(
            &sem,
            "Object",
            "entry",
            InstanceOp::entry(Scalar::text(key), string),
        ),
    )
    .into_model_op()
}

/// An operation as the port takes it.
pub fn json(op: &ModelOp) -> Value {
    serde_json::to_value(op).expect("an operation serializes")
}
