//! NW.34: prints {"digest": <json.ecore's metamodel digest>, "ops": {"<key>":
//! <ModelOp JSON>, ...}}, a one-character put under each
//! key given, on the root object of json.ecore, built as
//! moirai-interp/tests/nw04_joiner_with_history_l3.rs builds it (Json::put).
//! tests/nw34/gate.sh builds it as an example of moirai-interp in a git
//! archive of model-store 112289a.

use moirai_interp::InstanceOp;
use moirai_interp::leaf::{LeafOp, Scalar};
use moirai_interp::testing::{JSON_DESCRIPTOR, class_slot, feature_slot};
use moirai_semantics::{from_descriptor, metamodel_digest};
use serde_json::{Map, Value};

fn main() {
    let descriptor: Value = serde_json::from_str(JSON_DESCRIPTOR).expect("the fixture is JSON");
    let sem = from_descriptor(&descriptor).expect("a descriptor moirai-semantics reads");
    let is = |class: &str, inner: InstanceOp| InstanceOp::variant(class_slot(&sem, class), inner);
    let at = |class: &str, feature: &str, inner: InstanceOp| {
        InstanceOp::field(feature_slot(&sem, class_slot(&sem, class), feature), inner)
    };
    let mut out = Map::new();
    for key in std::env::args().skip(1) {
        let leaf = InstanceOp::Leaf(LeafOp::InsertChar { pos: 0, ch: 'x' });
        let string = is("String", at("String", "value", leaf));
        let op = is(
            "Object",
            at(
                "Object",
                "entry",
                InstanceOp::entry(Scalar::text(&key), string),
            ),
        )
        .into_model_op();
        out.insert(
            key,
            serde_json::to_value(&op).expect("a ModelOp serializes"),
        );
    }
    let digest = metamodel_digest(&descriptor);
    println!(
        "{}",
        serde_json::json!({ "digest": digest, "ops": Value::Object(out) })
    );
}
