//! DT.166a oracle: the merged `model_node` still serves Detune's multi-value strings (DT.74)
//! (vault `spec/items/DT.166a.md`, check D74).
//!
//! Oracle code, written by the validator before the merge. The descriptor is DT.74's
//! `deploy/rules/json-mv.metamodel.json` (repos/ledgera-detune 5761b0d), copied byte for byte
//! to `fixtures/dt166a/json-mv.metamodel.txt` (DT.170: not `.json`, so ECR1A's descriptor scan, which
//! lists only its own fixtures, does not take it up; the gate pins its SHA-256): the JSON CRDT with `String.value`'s leaf
//! `{"kind": "register", "tie": "mv"}`. Two ungoverned `model_node` processes on loopback
//! (DT.14's launcher), every assertion through HTTP:
//!   MV-UP        both healthy and connected;
//!   MV-SERVED    both serve the fixture as the model's descriptor, JSON-equal;
//!   MV-ADD       one write of a 2,000-character string is accepted, bob serves it whole, and
//!                bob's delivered count (his state route's ETag) grows by 1 to 5 (DT.74's bound);
//!   MV-CONFLICT  with both directions paused, alice and bob each write the same field; after
//!                resume both serve it as `{"__conflict": [<alice's>, <bob's>]}`, sorted;
//!   MV-RESOLVED  a later write by alice, after both values are delivered, reads as that one
//!                string at both.
//! Every check prints `DT.14 CHECK DT166A-MV <id> PASS|FAIL <detail>` (DT.14's `Checks`); an id a
//! failed step keeps from running fails by name.
//!
//! ```bash
//! nice -n 10 cargo build -j 2 -p moirai-interp --features network --example model_node
//! nice -n 10 cargo test -j 2 -p moirai-interp --features network \
//!     --test dt166a_mv_strings_l3 -- --test-threads=1 --nocapture
//! ```
#![cfg(feature = "network")]

mod dt14_common;

use std::{fs, path::Path, time::Duration};

use dt14_common::{
    ALICE, BOB, Checks, Http, Proc, Program, Spec, await_health, await_mesh, launch, scratch,
    wait_for,
};
use moirai_interp::leaf::{LeafOp, Scalar};
use moirai_interp::testing::{class_slot, feature_slot};
use moirai_interp::{InstanceOp, ModelOp};
use moirai_semantics::{MetamodelSemantics, from_descriptor, metamodel_digest};
use serde_json::{Value, json};

const MV_DESCRIPTOR: &str = include_str!("fixtures/dt166a/json-mv.metamodel.txt");
const IDS: &[&str] = &["MV-UP", "MV-SERVED", "MV-ADD", "MV-CONFLICT", "MV-RESOLVED"];
const KEY: &str = "dt166a-field";

fn descriptor() -> Value {
    serde_json::from_str(MV_DESCRIPTOR).expect("the fixture is JSON")
}

/// `{KEY: <value>}` on the root object, the value one `Write` of `String.value`'s register.
fn write_op(sem: &MetamodelSemantics, value: &str) -> ModelOp {
    let at = |class: &str, feature: &str, inner: InstanceOp| {
        let slot = class_slot(sem, class);
        InstanceOp::variant(
            slot,
            InstanceOp::field(feature_slot(sem, slot, feature), inner),
        )
    };
    let string = at(
        "String",
        "value",
        InstanceOp::Leaf(LeafOp::Write(Scalar::text(value))),
    );
    at(
        "Object",
        "entry",
        InstanceOp::entry(Scalar::text(KEY), string),
    )
    .into_model_op()
}

/// The delivered count in the `ETag` of `GET /api/model/{f1}/state` (DT.03's reading).
fn delivered(p: &Proc, f1: &str) -> Option<u64> {
    let response = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .ok()?
        .get(format!("{}/api/model/{f1}/state", p.base))
        .send()
        .ok()?;
    let etag = response.headers().get("ETag")?.to_str().ok()?.to_owned();
    etag.trim_matches('"').rsplit('.').next()?.parse().ok()
}

fn field(http: &Http, p: &Proc, f1: &str) -> Option<Value> {
    http.state(p, f1).and_then(|doc| doc.get(KEY).cloned())
}

/// Wait until both nodes serve `want` under KEY; the last values seen otherwise.
fn both_serve(http: &Http, nodes: [&Proc; 2], f1: &str, want: &Value) -> Result<(), String> {
    let ok = wait_for(Duration::from_secs(30), || {
        nodes
            .iter()
            .all(|p| field(http, p, f1).as_ref() == Some(want))
            .then_some(())
    });
    ok.ok_or_else(|| {
        let seen: Vec<String> = nodes
            .iter()
            .map(|p| format!("{}: {:?}", p.name, field(http, p, f1).map(short)))
            .collect();
        format!("after 30 s {}", seen.join("; "))
    })
}

fn short(v: Value) -> String {
    v.to_string().chars().take(120).collect()
}

#[test]
fn dt166a_mv_strings_on_two_nodes() {
    let mut c = Checks::new("DT166A-MV", IDS);
    let dir = scratch("dt166a-mv");
    let stopped = scenario(&mut c, &dir).err();
    c.finish(stopped);
}

fn scenario(c: &mut Checks, dir: &Path) -> Result<(), String> {
    let http = Http::new();
    let sem = from_descriptor(&descriptor()).map_err(|e| format!("the fixture: {e:?}"))?;
    let digest = metamodel_digest(&descriptor());
    let rules = dir.join("rules");
    fs::create_dir_all(&rules).map_err(|e| e.to_string())?;
    fs::write(rules.join("json-mv.json"), MV_DESCRIPTOR).map_err(|e| e.to_string())?;
    let env = || {
        vec![(
            "METAMODEL_DIR".to_owned(),
            rules.to_string_lossy().to_string(),
        )]
    };
    let specs = vec![
        Spec::new("alice", ALICE, Program::ModelNode, env()).peers(&["bob"]),
        Spec::new("bob", BOB, Program::ModelNode, env()).peers(&["alice"]),
    ];
    let procs = launch(dir, specs)?;
    let (alice, bob) = (&procs[0], &procs[1]);
    let up = await_health(&http, &[alice, bob]).and_then(|_| {
        await_mesh(
            &http,
            &[(alice, vec![BOB.into()]), (bob, vec![ALICE.into()])],
        )
    });
    if !c.check("MV-UP", up.is_ok(), format!("{up:?}")) {
        return Err("MV-UP failed".into());
    }

    let f1 = http.register(alice, None, &digest)?;
    http.register(bob, Some(&f1), &digest)?;
    let served: Vec<(String, Option<Value>)> = [alice, bob]
        .iter()
        .map(|p| {
            let got = http
                .get(&p.base, &format!("/api/model/{f1}/metamodel"))
                .ok()
                .filter(|(s, _)| *s == 200)
                .map(|(_, v)| v);
            (p.name.clone(), got)
        })
        .collect();
    let same = served
        .iter()
        .all(|(_, v)| v.as_ref() == Some(&descriptor()));
    let detail: Vec<String> = served
        .iter()
        .map(|(n, v)| {
            format!(
                "{n}: {}",
                v.as_ref()
                    .map(|v| v == &descriptor())
                    .map_or("no 200".into(), |e| format!("equal {e}"))
            )
        })
        .collect();
    if !c.check("MV-SERVED", same, detail.join("; ")) {
        return Err("MV-SERVED failed".into());
    }

    let long: String = (0..2000)
        .map(|i| char::from(b'a' + (i % 26) as u8))
        .collect();
    let before = delivered(bob, &f1);
    let wrote = http.write(alice, &f1, &write_op(&sem, &long));
    let seen = wrote
        .clone()
        .and_then(|_| both_serve(&http, [alice, bob], &f1, &json!(long)));
    let after = delivered(bob, &f1);
    let delta = before.zip(after).map(|(b, a)| a.saturating_sub(b));
    let ok = seen.is_ok() && delta.is_some_and(|d| (1..=5).contains(&d));
    if !c.check("MV-ADD", ok, format!("write {wrote:?}; served {seen:?}; bob delivered {before:?} -> {after:?}, delta {delta:?} (1 to 5)")) {
        return Err("MV-ADD failed".into());
    }

    let pause = http.pause(alice, BOB).and_then(|_| http.pause(bob, ALICE));
    let (va, vb) = ("dt166a-alpha", "dt166a-beta");
    let wa = pause
        .clone()
        .and_then(|_| http.write(alice, &f1, &write_op(&sem, va)));
    let wb = pause
        .clone()
        .and_then(|_| http.write(bob, &f1, &write_op(&sem, vb)));
    let resumed = http
        .resume(alice, BOB)
        .and_then(|_| http.resume(bob, ALICE));
    let want = json!({"__conflict": [va, vb]});
    let seen = pause
        .clone()
        .and(wa.clone())
        .and(wb.clone())
        .and(resumed.clone())
        .and_then(|_| both_serve(&http, [alice, bob], &f1, &want));
    if !c.check(
        "MV-CONFLICT",
        seen.is_ok(),
        format!("pause {pause:?}; alice {wa:?}; bob {wb:?}; resume {resumed:?}; read {seen:?}"),
    ) {
        return Err("MV-CONFLICT failed".into());
    }

    let vc = "dt166a-gamma";
    let wc = http.write(alice, &f1, &write_op(&sem, vc));
    let seen = wc
        .clone()
        .and_then(|_| both_serve(&http, [alice, bob], &f1, &json!(vc)));
    c.check(
        "MV-RESOLVED",
        seen.is_ok(),
        format!("write {wc:?}; read {seen:?}"),
    );
    Ok(())
}
