//! EC.11 oracle, part A: `moirai_interp::validate::violations`, a read over a
//! model's merged state that lists violations and never repairs. The spec is
//! `cea-cdrt-knowledge/spec/items/EC.11.md` (section "The report" fixes the
//! form); the shared part is `ec11/mod.rs`.
//!
//! The report is a JSON array, each entry an object:
//!
//! - bounds: `{"rule": "lowerBound" | "upperBound", "object", "class",
//!   "feature", "bound", "count"}`, where `count` is how many values the
//!   identified read serves for the feature (an absent key 0, an array its
//!   length, anything else 1);
//! - `{"rule": "iD", "object", "class", "feature", "value", "objects"}`, one per
//!   object whose iD value another object of the model also holds, `objects`
//!   every holder, sorted;
//! - `{"rule": "eKeys", "object", "class", "feature", "keys", "value",
//!   "objects"}`, one per containing object, feature and key tuple held by two
//!   or more of the feature's elements, `objects` those elements, sorted;
//!
//! ordered by object, then feature, then rule, then the entry's serialized
//! bytes. Identities are the `__id` strings of the identified read.
//!
//! - A1: a model with no violations reports `[]`.
//! - A2: note 44's W12 claim, two replicas each adding a third value to a 0..2
//!   feature, report the same single upper-bound violation.
//! - A3: an unset required single containment, and a 1..* collection emptied
//!   by two concurrent removals, are lower-bound violations.
//! - A4: concurrent creations that duplicate an iD value and an eKeys tuple are
//!   reported identically by both replicas, in the spec's order.
//! - A5: calling the validator, after every operation and at every checkpoint,
//!   changes no stored byte, no event and no read.
//!
//! ```bash
//! CARGO_TARGET_DIR=/volatile/home/vp242103/.cache/cea-crdt-scratch/EC.11/target \
//!   flock /volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock nice -n 10 \
//!   cargo test -j 2 --offline -p moirai-interp --test ec11_validator -- --test-threads=1
//! ```

mod ec11;

use ec11::{Rep, SCENARIOS, Snapshot, Watch, identified, scenario};
use moirai_interp::ModelLog;
use moirai_interp::validate::violations;
use serde_json::{Value, json};

fn report(rep: &Rep) -> Value {
    violations(rep.state())
}

fn text(value: &Value) -> String {
    serde_json::to_string(value).expect("JSON serializes")
}

/// Both replicas' reports and identified reads at every checkpoint.
#[derive(Default)]
struct Reports(Vec<(String, [Value; 2], [Value; 2])>);

impl Watch for Reports {
    fn checkpoint(&mut self, label: &str, a: &Rep, b: &Rep) {
        self.0.push((
            label.to_string(),
            [report(a), report(b)],
            [identified(a), identified(b)],
        ));
    }
}

impl Reports {
    fn played(name: &str) -> Self {
        let mut reports = Reports::default();
        scenario(name, &mut reports);
        reports
    }

    fn at(&self, label: &str) -> &(String, [Value; 2], [Value; 2]) {
        self.0
            .iter()
            .find(|seen| seen.0 == label)
            .unwrap_or_else(|| panic!("no checkpoint {label}"))
    }

    /// Both replicas report exactly `expected`, byte for byte.
    fn both(&self, label: &str, expected: &Value, claim: &str) {
        let want = text(expected);
        for (seat, got) in ["a", "b"].iter().zip(&self.at(label).1) {
            assert_eq!(
                text(got),
                want,
                "EC.11 {claim}: replica {seat} at {label} reports {got}; the spec's report is {want}"
            );
        }
    }
}

/// The identity an element of the identified read carries.
fn id(element: &Value) -> String {
    element["__id"]
        .as_str()
        .unwrap_or_else(|| panic!("no __id on {element}"))
        .to_string()
}

/// The identities of the elements of `feature` whose `key` reads `value`, sorted.
fn holders(doc: &Value, feature: &str, key: &str, value: &str) -> Vec<String> {
    let mut ids: Vec<String> = doc[feature]
        .as_array()
        .unwrap_or_else(|| panic!("no {feature} array in {doc}"))
        .iter()
        .filter(|element| element[key] == value)
        .map(id)
        .collect();
    ids.sort();
    ids
}

fn bound(rule: &str, object: &str, feature: &str, bound: u64, count: u64) -> Value {
    json!({"rule": rule, "object": object, "class": "Board", "feature": feature,
           "bound": bound, "count": count})
}

/// The spec's order: object, then feature, then rule, then the entry's bytes.
fn listed(mut entries: Vec<Value>) -> Value {
    entries.sort_by_key(|entry| {
        let field = |key: &str| entry[key].as_str().unwrap_or_default().to_string();
        (
            field("object"),
            field("feature"),
            field("rule"),
            text(entry),
        )
    });
    Value::Array(entries)
}

#[test]
fn ec11_a1_a_model_with_no_violations_reports_none() {
    assert_eq!(
        text(&violations(&ModelLog::default())),
        "[]",
        "EC.11 A1: a log with no table reports"
    );
    for name in SCENARIOS {
        Reports::played(name).both("opened", &json!([]), "A1, a model whose root is unwritten");
    }
    for name in ["w12", "round"] {
        Reports::played(name).both(
            "base",
            &json!([]),
            "A1, the base: a title, two of two tags, two lanes, an owner, two distinct codes",
        );
    }
}

#[test]
fn ec11_a2_two_replicas_each_add_a_third_value_to_a_0_2_feature_and_report_one_violation() {
    let reports = Reports::played("w12");
    let board = id(&reports.at("base").2[0]);
    reports.both(
        "apart",
        &listed(vec![bound("upperBound", &board, "tags", 2, 3)]),
        "A2, each replica before delivery",
    );
    reports.both(
        "merged",
        &listed(vec![bound("upperBound", &board, "tags", 2, 4)]),
        "A2, after both deliveries",
    );
}

#[test]
fn ec11_a3_an_unset_required_containment_and_an_emptied_required_collection_are_lower_bound() {
    let reports = Reports::played("emptied");
    let board = id(&reports.at("base").2[0]);
    let owner = listed(vec![bound("lowerBound", &board, "owner", 1, 0)]);
    reports.both("base", &owner, "A3, no owner");
    reports.both("apart", &owner, "A3, one lane left on each replica");
    reports.both(
        "merged",
        &listed(vec![
            bound("lowerBound", &board, "lanes", 1, 0),
            bound("lowerBound", &board, "owner", 1, 0),
        ]),
        "A3, both removals delivered",
    );
}

#[test]
fn ec11_a4_concurrent_creations_duplicate_an_id_and_an_ekeys_tuple_reported_alike() {
    let reports = Reports::played("round");
    let board = id(&reports.at("base").2[0]);
    reports.both(
        "apart",
        &listed(vec![bound("upperBound", &board, "tags", 2, 3)]),
        "A4, each replica before delivery",
    );
    let doc = &reports.at("merged").2[0];
    let wip = holders(doc, "lanes", "name", "wip");
    let z9 = holders(doc, "items", "code", "Z9");
    assert!(
        wip.len() == 2 && z9.len() == 2,
        "EC.11 A4 fixture: the merged board holds two wip lanes and two Z9 items: {doc}"
    );
    let mut expected = vec![
        bound("upperBound", &board, "tags", 2, 4),
        json!({"rule": "eKeys", "object": board, "class": "Board", "feature": "lanes",
               "keys": ["name"], "value": ["wip"], "objects": wip}),
    ];
    for item in &z9 {
        expected.push(
            json!({"rule": "iD", "object": item, "class": "Item", "feature": "code",
                             "value": "Z9", "objects": z9}),
        );
    }
    reports.both("merged", &listed(expected), "A4, both rounds delivered");
}

/// One run of a scenario: a snapshot at every checkpoint, and, when `call`,
/// the validator called twice after every operation a replica sends or
/// delivers and once on each replica just before each snapshot.
struct Arm {
    snap: Snapshot,
    call: bool,
}

impl Watch for Arm {
    fn step(&mut self, rep: &Rep) {
        if self.call {
            report(rep);
            report(rep);
        }
    }

    fn sent(&mut self, msg: &ec11::Msg) {
        self.snap.sent(msg);
    }

    fn checkpoint(&mut self, label: &str, a: &Rep, b: &Rep) {
        if self.call {
            report(a);
            report(b);
        }
        self.snap.checkpoint(label, a, b);
    }
}

#[test]
fn ec11_a5_calling_the_validator_changes_no_stored_byte_no_event_and_no_read() {
    for name in SCENARIOS {
        let run = |call: bool| {
            let mut arm = Arm {
                snap: Snapshot::default(),
                call,
            };
            scenario(name, &mut arm);
            arm.snap
        };
        let (with, without, again) = (run(true), run(false), run(false));
        assert!(
            without == again,
            "EC.11 A5 instrument: {name} played twice without the validator differs, so this \
             comparison cannot judge the validator"
        );
        for ((part, called), (_, not)) in with.parts().into_iter().zip(without.parts()) {
            let first = called
                .iter()
                .zip(not)
                .position(|(x, y)| x != y)
                .map(|at| called[at].chars().take(16).collect::<String>());
            assert!(
                called == not,
                "EC.11 A5: in {name}, calling the validator changed the {part} (first at {first:?})"
            );
        }
    }
}
