//! XM.02 oracle: `moirai_interp::xmi::read_xmi`, the interpreter's XMI read,
//! against the generated path's ReadAsEcore. Spec:
//! `cea-cdrt-knowledge/spec/items/XM.02.md`.
//!
//! For each model under `fixtures/xm02/` (json.ecore, XM.01's shapes.ecore,
//! behavior_tree.ecore, kitchen_sink.ecore, class_diagram.ecore) and each of
//! its scenarios (`xm02/mod.rs`), two `ModelLog` replicas play the
//! scenario, deliver everything both ways, and each one's
//! `read_xmi(log, profile)` must equal `<model>/<scenario>.xmi` byte for
//! byte once both are renumbered (`xm02::renumber`). The goldens, the
//! descriptor and the profile are what Arachne f3f94bb's `describe` and its
//! generated crate wrote (`fixtures/xm02/regen.sh`; `SHA256SUMS` pins them).
//!
//! ```bash
//! CARGO_TARGET_DIR=/volatile/home/vp242103/.cache/cea-crdt-scratch/XM.02/reg/target \
//!   flock /volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock nice -n 10 \
//!   cargo test -j 2 --offline -p moirai-interp --test xm02_read_xmi
//! ```

mod xm02;

use moirai_interp::xmi::{XmiProfile, read_xmi};
use xm02::{MODELS, Play, fixture, renumber};

/// The profile `describe --xmi-profile` wrote, as `read_xmi` takes it.
fn profile(model: &str) -> XmiProfile {
    serde_json::from_str(&fixture(model, "xmi-profile.json")).unwrap_or_else(|why| {
        panic!("XM02 {model}: XmiProfile does not read describe's profile: {why}")
    })
}

fn check(model: &str) {
    let profile = profile(model);
    let scenarios = MODELS
        .iter()
        .find(|(name, _)| *name == model)
        .expect("a model")
        .1;
    let mut failures = Vec::new();
    for (name, scenario) in scenarios {
        let golden = renumber(&fixture(model, &format!("{name}.xmi"))).unwrap_or_else(|why| {
            panic!("XM02 instrument: the golden {model}/{name} does not renumber: {why}")
        });
        let mut play = Play::new(model);
        scenario(&mut play);
        play.sync();
        for (seat, replica) in ["a", "b"].iter().enumerate() {
            let read = match read_xmi(play.state(seat), &profile) {
                Ok(xmi) => {
                    let xmi: String = xmi;
                    renumber(&xmi)
                }
                Err(why) => Err(format!("read_xmi refused: {why:?}")),
            };
            match read {
                Ok(got) if got == golden => {}
                Ok(got) => failures.push(format!(
                    "{model}/{name} replica {replica}: read_xmi differs from the generated path\n--- golden (renumbered)\n{golden}--- read_xmi (renumbered)\n{got}"
                )),
                Err(why) => failures.push(format!("{model}/{name} replica {replica}: {why}")),
            }
        }
    }
    assert!(
        failures.is_empty(),
        "XM02 {model}: {} of {} reads differ\n{}",
        failures.len(),
        2 * scenarios.len(),
        failures.join("\n")
    );
}

#[test]
fn xm02_json() {
    check("json");
}

#[test]
fn xm02_shapes() {
    check("shapes");
}

#[test]
fn xm02_bt() {
    check("bt");
}

#[test]
fn xm02_kitchen() {
    check("kitchen");
}

#[test]
fn xm02_classdiagram() {
    check("classdiagram");
}

/// The renumbering itself: ids and the order of a reference list are erased,
/// which element a reference names is not, and every golden renumbers to a
/// fixed point.
#[test]
fn xm02_renumber_instrument() {
    let doc = |a: &str, b: &str, refs: &str| {
        format!("<r xmi:id=\"{a}\" to=\"{refs}\">\n  <c xmi:id=\"{b}\" name=\"#x\"/>\n</r>\n")
    };
    let one = renumber(&doc("p", "q", "#q #p")).unwrap();
    assert_eq!(
        one,
        "<r xmi:id=\"id1\" to=\"#id1 #id2\">\n  <c xmi:id=\"id2\" name=\"#x\"/>\n</r>\n"
    );
    assert_eq!(
        renumber(&doc("arachne_1", "arachne_2", "#arachne_1 #arachne_2")).unwrap(),
        one
    );
    assert_ne!(
        renumber(&doc("p", "q", "#q")).unwrap(),
        renumber(&doc("p", "q", "#p")).unwrap()
    );
    assert!(
        renumber(&doc("p", "p", "")).is_err(),
        "a duplicate xmi:id is an error"
    );
    for (model, scenarios) in MODELS {
        for (name, _) in scenarios.iter() {
            let once = renumber(&fixture(model, &format!("{name}.xmi"))).unwrap();
            assert_eq!(renumber(&once).unwrap(), once, "{model}/{name}");
        }
    }
}
