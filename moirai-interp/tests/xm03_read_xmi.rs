//! XM.03 oracle: `moirai_interp::xmi::read_xmi` against the generated path's ReadAsEcore
//! on seeded random edit sequences. Spec: `cea-cdrt-knowledge/spec/items/XM.03.md`.
//!
//! (R) For json, shapes, bt, kitchen, classdiagram and enumkey, every sequence of
//! `fixtures/xm03/seeds.txt` was played on two replicas of the generated crate
//! (Arachne f3f94bb, Moirai v0.8.2; `fixtures/xm03/regen.sh`), which wrote its trace and
//! the ReadAsEcore bytes at each read; here two `ModelLog` replicas replay the trace
//! and each read, renumbered (`xm02::renumber`), must equal its golden byte for byte.
//! (F1) Before renumbering, every read's ids are arachne_ and hex, unique, and every
//! reference names one of them. (F2) A link to an object outside the model is an
//! error naming the reference and its target. (F3) Enum-keyed uw-map entries in the
//! generated path's order: enumkey's sequences and its fixed one.
//! With `XM03_DIR` set, the same tests read a fresh run's folder instead.
//!
//! ```bash
//! CARGO_TARGET_DIR=/volatile/home/vp242103/.cache/cea-crdt-scratch/XM.03/reg/target \
//!   flock /volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock nice -n 10 \
//!   cargo test -j 2 --offline -p moirai-interp --test xm03_read_xmi
//! ```

mod xm02;
mod xm03;

use moirai_interp::InstanceOp;
use moirai_interp::leaf::LeafOp;
use moirai_interp::testing::{class_slot, feature_slot};
use moirai_interp::xmi::read_xmi;
use xm03::{Play, dir, ids, profile, read, replay, seeds};

const MODELS: [&str; 6] = ["json", "shapes", "bt", "kitchen", "classdiagram", "enumkey"];

/// The least number of seq and conc sequences per model: 40 for the fixtures, or
/// what `XM03_MIN` says for a fresh run.
fn least() -> usize {
    std::env::var("XM03_MIN")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(40)
}

/// Every sequence of one model (the fixed one apart), all reported.
fn check(model: &str, fixed: bool) {
    let profile = profile(model);
    let list: Vec<(String, String)> = seeds(model)
        .into_iter()
        .filter(|(_, mode)| (mode == "fixed") == fixed)
        .collect();
    assert!(!list.is_empty(), "XM03 {model}: no sequence to replay");
    let mut failed = Vec::new();
    let mut first = Vec::new();
    for (seed, _) in &list {
        let failures = replay(model, seed, &profile);
        if !failures.is_empty() {
            failed.push(format!("{seed} ({} reads or steps)", failures.len()));
            if first.len() < 3 {
                first.push(failures.join("\n"));
            }
        }
    }
    assert!(
        failed.is_empty(),
        "XM03 {model}: {} of {} sequences differ: {}\nthe first of them in full:\n{}",
        failed.len(),
        list.len(),
        failed.join(", "),
        first.join("\n")
    );
}

#[test]
fn xm03_json() {
    check("json", false);
}

#[test]
fn xm03_shapes() {
    check("shapes", false);
}

#[test]
fn xm03_bt() {
    check("bt", false);
}

#[test]
fn xm03_kitchen() {
    check("kitchen", false);
}

#[test]
fn xm03_classdiagram() {
    check("classdiagram", false);
}

#[test]
fn xm03_enumkey() {
    check("enumkey", false);
}

/// F3's fixed case: every Color key put in literal order on both enum-keyed maps.
#[test]
fn xm03_enum_key_order() {
    check("enumkey", true);
}

/// F2: Drawing.activeLayer linked to an identity no object of the model has.
#[test]
fn xm03_foreign_link() {
    let foreign = "xm03-object-outside-the-model";
    let mut play = Play::new("shapes");
    let title = serde_json::json!(["on", "Drawing", "title", ["set", ["chr", 0, "t"]]]);
    let op = play.op(0, &title).unwrap().into_model_op();
    play.send(0, op).unwrap();
    let drawing = class_slot(&play.sem, "Drawing");
    let link = InstanceOp::variant(
        drawing,
        InstanceOp::field(
            feature_slot(&play.sem, drawing, "activeLayer"),
            InstanceOp::Leaf(LeafOp::Link(foreign.to_string())),
        ),
    );
    play.send(0, link.into_model_op())
        .expect("the interpreter takes the link");
    play.deliver(1);
    let profile = profile("shapes");
    for seat in 0..2 {
        match read_xmi(play.state(seat), &profile) {
            Ok(xmi) => {
                let xmi: String = xmi;
                panic!(
                    "XM03 F2 replica {seat}: read_xmi wrote a document for a link to an object outside the model:\n{xmi}"
                )
            }
            Err(why) => {
                let why = format!("{why:?}");
                assert!(
                    why.contains("activeLayer") && why.contains(foreign),
                    "XM03 F2 replica {seat}: the refusal does not name the reference and its target: {why}"
                );
            }
        }
    }
}

/// The instruments: the seed list's size and mix, F1's check (every golden passes
/// it; ids without the prefix, odd or upper-case hex, a twice-used id and a dangling
/// reference fail it).
#[test]
fn xm03_instruments() {
    for model in MODELS {
        let list = seeds(model);
        let conc = list.iter().filter(|(_, m)| m == "conc").count();
        let random = list.iter().filter(|(_, m)| m != "fixed").count();
        assert!(
            random >= least() && 2 * conc >= random,
            "XM03 {model}: {random} sequences, {conc} concurrent"
        );
        for (seed, mode) in &list {
            let points: &[&str] = if mode == "fixed" {
                &["end"]
            } else {
                &["mid", "end"]
            };
            for point in points {
                for side in ["a", "b"] {
                    let golden = read(model, &format!("{seed}.{point}.{side}.xmi"));
                    ids(&golden).unwrap_or_else(|why| {
                        panic!("XM03 instrument: {model}/{seed}.{point}.{side} fails F1: {why}")
                    });
                }
            }
        }
    }
    assert!(
        seeds("enumkey").iter().any(|(_, m)| m == "fixed"),
        "XM03: enumkey's fixed sequence is listed"
    );
    let doc = |id: &str, to: &str| {
        format!("<r xmi:id=\"arachne_00\" to=\"{to}\">\n  <c xmi:id=\"{id}\"/>\n</r>\n")
    };
    assert!(ids(&doc("arachne_0a1b", "#arachne_0a1b")).is_ok());
    for (id, to) in [
        ("0a1b", "#0a1b"),
        ("id2", "#id2"),
        ("arachne_0A1B", ""),
        ("arachne_0a1", ""),
        ("arachne_00", ""),
        ("arachne_0a1b", "#arachne_ffff"),
    ] {
        assert!(ids(&doc(id, to)).is_err(), "F1 must refuse {id} {to}");
    }
    let _ = dir();
}
