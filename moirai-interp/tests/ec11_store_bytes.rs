//! EC.11 oracle, part B: in EC.11's scenarios a replica stores, sends and
//! serves what it did at 356242b, before the validator existed, byte for byte;
//! and the scenarios serve the facts part A's expected reports are computed
//! from. The spec is `cea-cdrt-knowledge/spec/items/EC.11.md`; the shared part
//! is `ec11/mod.rs`.
//!
//! B1 is the "without the validator" half of the claim that the model state,
//! the log and every existing read are unchanged: what a replica stores
//! (its serialized `ModelLog`, table and descriptor included, and the state
//! snapshot a joiner by state transfer is sent), every event it sends, its default read, its identified read, its migration status and its
//! unresolved count, at every checkpoint of every scenario, digested per
//! scenario and part and pinned at 356242b (the lane's base, recorded with
//! this file and nothing else added). Green at 356242b; it stays green only
//! if the change adds nothing to what a replica stores, delivers or serves.
//!
//! ```bash
//! CARGO_TARGET_DIR=/volatile/home/vp242103/.cache/cea-crdt-scratch/EC.11/target \
//!   flock /volatile/home/vp242103/.cache/cea-crdt-scratch/cargo.lock nice -n 10 \
//!   cargo test -j 2 --offline -p moirai-interp --test ec11_store_bytes -- --test-threads=1
//! ```

mod ec11;

use ec11::{Rep, SCENARIOS, Snapshot, Watch, facts, identified, scenario};
use moirai_semantics::metamodel_digest;
use serde_json::Value;

/// `(scenario, part, digest)`, recorded at 356242b. The digest is
/// [`metamodel_digest`] (SHA-256 of compact JSON) of the part's lines joined
/// by newlines, as one JSON string: a function of their bytes and nothing else.
const PINS: &[(&str, &str, &str)] = &[
    (
        "w12",
        "state",
        "cd9ba3a4f65fbba6703bb820d777d57f3fc76478f0e002bede8724d3ad1d15f2",
    ),
    (
        "w12",
        "snapshot",
        "e2da70b026ebadda154c9c4854e8641945105f5385584282a521bf29c36c75af",
    ),
    (
        "w12",
        "read",
        "2c0ab3e982617b5549bf55c2fac0b1d37d58f0861973fea0471b84e9ce0cc336",
    ),
    (
        "w12",
        "identified",
        "a68a0bae1718a77c8aaebb37d8e3c72bc646a1ebac3afd5da3a7fc06070da262",
    ),
    (
        "w12",
        "status",
        "862e604e3d0f4018847fcac2141817743a3cfe50ad9a2cb2cd12d124f8636aa9",
    ),
    (
        "w12",
        "log",
        "0f8827b4fad4746a9ed014564d75540a6826da072b6ba7b768c2c708a289ae98",
    ),
    (
        "round",
        "state",
        "ba1ac12ff4bc1bfe9070c03fd52b9f429609418e7bdb7b4ed3876e484e451270",
    ),
    (
        "round",
        "snapshot",
        "bf22425b8540d26758c9d4d4d61744d68b355a547ed7be267cd77dfd15f735cb",
    ),
    (
        "round",
        "read",
        "993389cd6968c13663a25dc0d390d59b0afdc4272f23e17a98c943bd906939f5",
    ),
    (
        "round",
        "identified",
        "848b338bcebea9c01b6f97518f45e984df55c937cdb94363f3b164c4904e3fea",
    ),
    (
        "round",
        "status",
        "862e604e3d0f4018847fcac2141817743a3cfe50ad9a2cb2cd12d124f8636aa9",
    ),
    (
        "round",
        "log",
        "031e290eaf0fd7764ac9ef786ccd953c65ad09317f9c84632269186dd347b274",
    ),
    (
        "emptied",
        "state",
        "380daec1deaf91479e6e30982ac2ae23e1e6731e02388dafc5bf2887d175b2b2",
    ),
    (
        "emptied",
        "snapshot",
        "62b4c88a59630bfcf121a5616797a548e167e6accd44a806f474fa502dff1bbb",
    ),
    (
        "emptied",
        "read",
        "035703c5168d83ba3fae6c69d40963a540f9a31492ebbf042ea2d43cc88d8a00",
    ),
    (
        "emptied",
        "identified",
        "6d7e218d16188eb735c89663c71fbbf72d879e6e507bcddb44f0db3578a2dbaa",
    ),
    (
        "emptied",
        "status",
        "862e604e3d0f4018847fcac2141817743a3cfe50ad9a2cb2cd12d124f8636aa9",
    ),
    (
        "emptied",
        "log",
        "281fee43c56cd21323b5127043a35dff75a457dd9192c16e6b222f73375ba2a6",
    ),
];

fn digest(lines: &[String]) -> String {
    metamodel_digest(&Value::String(lines.join("\n")))
}

#[test]
fn ec11_b1_every_scenario_stores_sends_and_serves_what_it_did_at_356242b() {
    let mut differ = Vec::new();
    for name in SCENARIOS {
        let mut snap = Snapshot::default();
        scenario(name, &mut snap);
        for (part, lines) in snap.parts() {
            let got = digest(lines);
            println!("EC11-BYTES {name} {part} {got}");
            let pinned = PINS
                .iter()
                .find(|(n, p, _)| *n == name && *p == part)
                .map(|pin| pin.2);
            if pinned != Some(got.as_str()) {
                differ.push(format!("{name} {part}: {got}, pinned {pinned:?}"));
            }
        }
    }
    assert!(
        differ.is_empty(),
        "EC.11 B1: {} of {} parts differ from 356242b (what a replica stores, sends or \
         serves moved):\n  {}",
        differ.len(),
        SCENARIOS.len() * 6,
        differ.join("\n  ")
    );
}

/// Both replicas' identified reads at every checkpoint.
#[derive(Default)]
struct Docs(Vec<(String, Value, Value)>);

impl Watch for Docs {
    fn checkpoint(&mut self, label: &str, a: &Rep, b: &Rep) {
        self.0
            .push((label.to_string(), identified(a), identified(b)));
    }
}

fn sorted(mut values: Vec<String>) -> Vec<String> {
    values.sort();
    values
}

#[test]
fn ec11_b2_the_scenarios_serve_the_facts_the_expected_reports_are_computed_from() {
    // (scenario, checkpoint, replica) -> (tags, lane names, owner served, item codes), each list sorted.
    let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
    let base = (s(&["x", "y"]), s(&["done", "todo"]), true, s(&["K1", "K2"]));
    let expected = [
        ("w12", "base", 0, base.clone()),
        (
            "w12",
            "apart",
            0,
            (s(&["c", "x", "y"]), base.1.clone(), true, base.3.clone()),
        ),
        (
            "w12",
            "apart",
            1,
            (s(&["d", "x", "y"]), base.1.clone(), true, base.3.clone()),
        ),
        (
            "w12",
            "merged",
            0,
            (
                s(&["c", "d", "x", "y"]),
                base.1.clone(),
                true,
                base.3.clone(),
            ),
        ),
        ("round", "base", 0, base.clone()),
        (
            "round",
            "apart",
            0,
            (
                s(&["c", "x", "y"]),
                s(&["done", "todo", "wip"]),
                true,
                s(&["K1", "K2", "Z9"]),
            ),
        ),
        (
            "round",
            "merged",
            0,
            (
                s(&["c", "d", "x", "y"]),
                s(&["done", "todo", "wip", "wip"]),
                true,
                s(&["K1", "K2", "Z9", "Z9"]),
            ),
        ),
        (
            "emptied",
            "base",
            0,
            (base.0.clone(), base.1.clone(), false, base.3.clone()),
        ),
        (
            "emptied",
            "apart",
            0,
            (base.0.clone(), s(&["done"]), false, base.3.clone()),
        ),
        (
            "emptied",
            "apart",
            1,
            (base.0.clone(), s(&["todo"]), false, base.3.clone()),
        ),
        (
            "emptied",
            "merged",
            0,
            (base.0.clone(), s(&[]), false, base.3.clone()),
        ),
    ];
    let mut wrong = Vec::new();
    for name in SCENARIOS {
        let mut docs = Docs::default();
        scenario(name, &mut docs);
        let opened = &docs.0[0];
        if opened.1 != Value::Null || opened.2 != Value::Null {
            wrong.push(format!(
                "{name} opened: the root is served before it is written"
            ));
        }
        let merged = docs
            .0
            .iter()
            .find(|d| d.0 == "merged")
            .expect("a merged checkpoint");
        if merged.1 != merged.2 {
            wrong.push(format!(
                "{name} merged: the two replicas serve different documents"
            ));
        }
        for (_, label, seat, want) in expected.iter().filter(|e| e.0 == name) {
            let at = docs
                .0
                .iter()
                .find(|d| d.0 == *label)
                .expect("the checkpoint");
            let doc = if *seat == 0 { &at.1 } else { &at.2 };
            let (tags, lanes, owner, items) = facts(doc);
            let got = (sorted(tags), sorted(lanes), owner, sorted(items));
            if got != *want {
                wrong.push(format!(
                    "{name} {label} replica {seat}: served {got:?}, expected {want:?}"
                ));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "EC.11 B2: the scenarios do not serve the facts the expected reports are computed \
         from:\n  {}",
        wrong.join("\n  ")
    );
}
