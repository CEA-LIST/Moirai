//! NW.31v cases (vault spec/items/NW.31v.md), shared by the protocol path
//! (moirai-crdt/tests/nw31v_snapshot_refusals.rs) and the adapter path
//! (adapters/crdt/tests/nw31v_snapshot_refusals.rs). Each case alters one
//! place of a sound state transfer, its snapshot and its log both as JSON, and
//! names the word its refusal must carry.

use serde_json::{Value, json};

/// A member no part of the sound transfer lists.
pub const OUTSIDER: &str = "zz9";

pub struct Case {
    pub name: &'static str,
    /// The refusal names this, when it is set.
    pub cause: Option<&'static str>,
    pub alter: fn(&mut Value, &mut Value),
}

/// The JSON pointer of the first object holding every key, depth first.
fn first(v: &Value, keys: &[&str], at: String) -> Option<String> {
    match v {
        Value::Object(m) if keys.iter().all(|k| m.contains_key(*k)) => Some(at),
        Value::Object(m) => m.iter().find_map(|(k, c)| {
            first(
                c,
                keys,
                format!("{at}/{}", k.replace('~', "~0").replace('/', "~1")),
            )
        }),
        Value::Array(a) => a
            .iter()
            .enumerate()
            .find_map(|(i, c)| first(c, keys, format!("{at}/{i}"))),
        _ => None,
    }
}

fn find<'a>(v: &'a mut Value, keys: &[&str]) -> &'a mut Value {
    let at =
        first(v, keys, String::new()).unwrap_or_else(|| panic!("set-up: no {keys:?} in the log"));
    v.pointer_mut(&at).unwrap()
}

fn event_id(log: &mut Value) -> &mut Value {
    find(log, &["idx", "seq", "resolver"])
}

fn version(log: &mut Value) -> &mut Value {
    find(log, &["entries", "origin_idx", "resolver"])
}

fn members(v: &mut Value) -> &mut Vec<Value> {
    v["resolver"].as_array_mut().expect("set-up: a member list")
}

/// Append the outsider to a member list; returns its index there.
fn outsider(v: &mut Value) -> usize {
    members(v).push(json!(OUTSIDER));
    members(v).len() - 1
}

fn outsider_entry(v: &mut Value, seq: u64) {
    outsider(v);
    v["entries"]
        .as_array_mut()
        .expect("set-up: entries")
        .push(json!(seq));
}

fn outsider_origin(v: &mut Value) {
    let idx = outsider(v);
    v["idx"] = json!(idx);
}

fn rows(s: &mut Value) -> &mut Vec<Value> {
    s["rows"].as_array_mut().expect("set-up: rows")
}

/// Insert the outsider at the head of a member list and change nothing else,
/// so every later member moves up one place under the same entries and index.
fn outsider_inserted(v: &mut Value) {
    members(v).insert(0, json!(OUTSIDER));
}

fn outbox0(s: &mut Value) -> &mut Value {
    assert!(
        !s["outbox"].as_array().expect("set-up: outbox").is_empty(),
        "set-up: an empty outbox"
    );
    &mut s["outbox"][0]
}

pub const CASES: &[Case] = &[
    // M: a member outside the snapshot's table (its delivered version's list).
    Case {
        name: "m1_row_outsider",
        cause: Some(OUTSIDER),
        alter: |s, _| outsider_entry(&mut rows(s)[1], 1),
    },
    Case {
        name: "m2_outbox_id_outsider",
        cause: Some(OUTSIDER),
        alter: |s, _| outsider_origin(&mut outbox0(s)["id"]),
    },
    Case {
        name: "m3_outbox_version_outsider",
        cause: Some(OUTSIDER),
        alter: |s, _| outsider_entry(&mut outbox0(s)["version"], 1),
    },
    Case {
        name: "m4_stable_outsider",
        cause: Some(OUTSIDER),
        alter: |s, _| outsider_entry(&mut s["stable"], 0),
    },
    Case {
        name: "m5_log_event_id_outsider",
        cause: Some(OUTSIDER),
        alter: |_, l| outsider_origin(event_id(l)),
    },
    // P (round 2): a member outside the table in a part that the S checks
    // also read; the refusal must still name the member (spec precedence).
    Case {
        name: "p1_row_appended_outsider_origin",
        cause: Some(OUTSIDER),
        alter: |s, _| {
            let mut r = rows(s)[0].clone();
            outsider_entry(&mut r, 0);
            r["origin_idx"] = json!(members(&mut r).len() - 1);
            rows(s).push(r);
        },
    },
    Case {
        name: "p2_row_member_inserted",
        cause: Some(OUTSIDER),
        alter: |s, _| outsider_inserted(&mut rows(s)[1]),
    },
    Case {
        name: "p3_outbox_version_member_inserted",
        cause: Some(OUTSIDER),
        alter: |s, _| {
            // An event whose version origin is not first, so the shift lands
            // on a member of the table other than the id's origin.
            let e = s["outbox"]
                .as_array_mut()
                .expect("set-up: outbox")
                .iter_mut()
                .find(|e| e["version"]["origin_idx"].as_u64().is_some_and(|o| o > 0))
                .expect("set-up: no outbox event with a version origin past the first");
            outsider_inserted(&mut e["version"]);
        },
    },
    // S: rows that do not match the member count or origins; an outbox event
    // whose version origin is not its id's.
    Case {
        name: "s1_rows_short",
        cause: Some("matrix clock"),
        alter: |s, _| {
            rows(s).pop();
        },
    },
    Case {
        name: "s2_rows_long",
        cause: Some("matrix clock"),
        alter: |s, _| {
            let r = rows(s)[0].clone();
            rows(s).push(r);
        },
    },
    Case {
        name: "s3_rows_swapped",
        cause: Some("matrix clock"),
        alter: |s, _| rows(s).swap(0, 1),
    },
    Case {
        name: "s4_outbox_version_origin",
        cause: Some("outbox"),
        alter: |s, _| {
            let v = &mut outbox0(s)["version"];
            let n = members(v).len() as u64;
            let o = v["origin_idx"].as_u64().expect("set-up: origin_idx");
            v["origin_idx"] = json!((o + 1) % n);
        },
    },
    // G: an index in the log past its own member list.
    Case {
        name: "g1_log_event_id_index",
        cause: None,
        alter: |_, l| {
            let id = event_id(l);
            let n = members(id).len();
            id["idx"] = json!(n);
        },
    },
    Case {
        name: "g2_log_version_origin_index",
        cause: None,
        alter: |_, l| {
            let v = version(l);
            let n = members(v).len();
            v["origin_idx"] = json!(n);
        },
    },
    Case {
        name: "g3_log_version_entries",
        cause: None,
        alter: |_, l| {
            version(l)["entries"]
                .as_array_mut()
                .expect("set-up: entries")
                .push(json!(1))
        },
    },
];

pub fn case(name: &str) -> &'static Case {
    CASES
        .iter()
        .find(|c| c.name == name)
        .expect("a registered case")
}

/// One test per case: `$test` runs the case `$name` through `$run`.
macro_rules! nw31v_cases {
    ($run:ident: $($test:ident = $name:literal),* $(,)?) => {
        $( #[test] fn $test() { $run(cases::case($name)) } )*
    };
}
