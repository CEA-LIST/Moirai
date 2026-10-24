//! DT.21 oracle, the door (L3): `POST /api/governance`, `GET
//! /api/governance/ops/{hash}` and `GET /api/governance` on governed
//! `model_node` processes on loopback, with a test peer (the observer) on the
//! replication network (vault `spec/items/DT.21.md`; note 28 sections 4.1, 4.3
//! and 4.4). Cases GS1, GS2, GS4, the refusals, the view and the registry.
//!
//! Every check runs whatever the earlier ones found, so the number of checks is
//! fixed; when no node answers `GET /api/governance` (the oracle commit) the
//! waits are cut to one try.
//!
//! ```bash
//! nice -n 10 cargo build -j 2 -p moirai-interp --features network --example model_node
//! nice -n 10 cargo build -j 2 --bin gov-mint --bin gov-submit
//! nice -n 10 cargo test -j 2 -p moirai-network --test dt21_door -- --test-threads=1 --nocapture
//! ```

mod dt21_common;

use std::{thread, time::Duration};

use dt21_common::*;
use moirai_governance::Role;
use serde_json::{json, Value};

const YOLANDA: &str = "dt21-yolanda";
const ZED: &str = "dt21-zed";

fn heads(view: &Option<Value>) -> Option<std::collections::BTreeSet<String>> {
    view.as_ref().and_then(|v| str_set(&v["heads"]))
}

/// V, GS1, GSr, GSi, GS4, GE, GB on the Detune fixture: alice and bob meshed,
/// the observer a peer of alice.
#[test]
fn dt21_door_detune_fixture() {
    let mut c = Checks::new("DOOR");
    let dir = scratch("door");
    let http = Http::new();
    let f = detune_fixture();
    let obs = Observer::start(OBSERVER);
    // NW.20 pin P-16 (vault spec/items/NW.20.md, section 4): the observer is
    // a TCP peer reading and writing newline-JSON frames.
    let tcp = |mut env: Vec<(String, String)>| {
        env.push(("MOIRAI_TRANSPORT".into(), "tcp".into()));
        env
    };
    let nodes = launch(
        &dir,
        vec![
            NodeSpec::governed("alice", ALICE, tcp(f.env(ALICE)))
                .peers(&["bob"])
                .extra(&obs.id, obs.port),
            NodeSpec::governed("bob", BOB, tcp(f.env(BOB))).peers(&["alice"]),
        ],
    );
    let (alice, bob) = (&nodes[0], &nodes[1]);
    await_health(&http, &[alice, bob]);
    await_mesh(
        &http,
        &[
            (alice, vec![bob.id.clone(), obs.id.clone()]),
            (bob, vec![alice.id.clone()]),
        ],
    );
    let up = governed_up(&http, &[alice, bob]);
    c.check("UP", up.is_ok(), format!("{up:?}"));
    let wait = if up.is_ok() {
        Duration::from_secs(10)
    } else {
        Duration::ZERO
    };
    let pause = |d: u64| {
        if up.is_ok() {
            thread::sleep(Duration::from_secs(d))
        }
    };

    // ---- V1: the view and the registry (4.1, 4.4) ----
    let va = http.view(alice);
    let vb = http.view(bob);
    let a = va.clone().unwrap_or(Value::Null);
    c.check(
        "V1-session",
        a["session"] == json!(f.session())
            && vb.as_ref().map(|v| &v["session"]) == Some(&json!(f.session())),
        format!(
            "session {} / {}",
            a["session"],
            vb.as_ref().map_or(Value::Null, |v| v["session"].clone())
        ),
    );
    c.check(
        "V1-self",
        a["self"] == json!(k(ALICE)) && vb.as_ref().map(|v| &v["self"]) == Some(&json!(k(BOB))),
        format!(
            "self {} / {}",
            a["self"],
            vb.as_ref().map_or(Value::Null, |v| v["self"].clone())
        ),
    );
    c.check(
        "V1-self-not-admin",
        a["self"] != json!(k(ADMIN))
            && vb.as_ref().is_some_and(|v| v["self"] != json!(k(ADMIN)))
            && va.is_some(),
        "no node's self is K_admin",
    );
    c.check(
        "V1-heads",
        heads(&va) == Some(set_of(&[hx(&f.head())])),
        format!("heads {}", a["heads"]),
    );
    let members_ok = a["members"].as_array().is_some_and(|m| m.len() == 4)
        && member_role(&a, ADMIN).as_deref() == Some("Admin")
        && [ALICE, BOB, CAROL]
            .iter()
            .all(|p| member_role(&a, p).as_deref() == Some("Member"))
        && a["members"]
            .as_array()
            .is_some_and(|m| m.iter().all(|e| e["credential"] == json!("Human")));
    c.check(
        "V1-members",
        members_ok,
        format!("members {}", a["members"]),
    );
    c.check(
        "V1-invited",
        a["invited"].as_array().is_some_and(|i| i.len() == 1)
            && a["invited"][0]["principal"] == json!(k(JO))
            && a["invited"][0]["role"] == json!("Member"),
        format!("invited {}", a["invited"]),
    );
    c.check(
        "V1-withdrawn-parked",
        a["withdrawn"] == json!([])
            && a["parked"]["count"] == json!(0)
            && a["parked"]["missing"] == json!([]),
        format!("withdrawn {} parked {}", a["withdrawn"], a["parked"]),
    );
    c.check(
        "V1-held-refuted",
        a["held"].is_object() && a["refuted"][LOG_ID] == json!(0),
        format!("held {} refuted {}", a["held"], a["refuted"]),
    );
    let again = http.view(alice).unwrap_or(Value::Null);
    c.check(
        "V1-read-only",
        va.is_some() && again["applied"] == a["applied"] && again["heads"] == a["heads"],
        format!("applied {} then {}", a["applied"], again["applied"]),
    );
    let genesis_effect = json!({"kind": "genesis", "session": f.session(),
        "founder": {"principal": k(ADMIN), "view": "Admin"}});
    let g = http.op(alice, &f.session());
    c.check(
        "V1-genesis-op",
        contains(
            &g,
            &json!({"receipt": "present", "authority": "root", "effect": genesis_effect}),
        ),
        format!("GET ops/genesis {g}"),
    );

    // ---- GS1: an over-authority operation that arrived over the wire first ----
    let g1 = sign(approve(JO, Role::Member), &[f.head()], BOB);
    if obs.send_governance(&g1) == 0 {
        harness_error("GS1", "alice holds no connection to the observer");
    }
    let wire = await_op(
        &http,
        alice,
        &ohx(&g1),
        &json!({"receipt": "present"}),
        wait,
    );
    c.check(
        "GS1-0-wire-stored",
        contains(
            &wire,
            &json!({"receipt": "present", "authority": "insufficient",
            "effect": principal_effect(JO, "invited")}),
        ),
        format!("GET ops/g1 after wire intake {wire}"),
    );
    let (status, r) = http.submit_one(alice, &g1);
    c.check(
        "GS1-1-already-present-insufficient",
        status == 200
            && contains(
                &r,
                &json!({"receipt": "already_present", "authority": "insufficient",
                "effect": principal_effect(JO, "invited")}),
            ),
        format!("{status} {r}"),
    );
    let kept = http.op(alice, &ohx(&g1));
    c.check(
        "GS1-2-door-never-deletes",
        contains(
            &kept,
            &json!({"receipt": "present", "authority": "insufficient"}),
        ),
        format!("GET ops/g1 after the post {kept}"),
    );
    pause(2);
    let at_bob = http.op(bob, &ohx(&g1));
    c.check(
        "GS1-3-not-rebroadcast",
        obs.governance_frames(&ohx(&g1)) == 0 && at_bob["receipt"] == json!("unknown"),
        format!(
            "observer frames {}, bob {at_bob}",
            obs.governance_frames(&ohx(&g1))
        ),
    );
    let g1_file = dir.join("g1.json");
    let chain_file = dir.join("chain.json");
    write_json(&g1_file, &json!(g1));
    write_json(&chain_file, &json!(f.all()));
    match Submit::start(
        &g1_file,
        Some(&chain_file),
        std::slice::from_ref(&alice.base),
    ) {
        Ok(mut s) => {
            let code = s.exit(Duration::from_secs(20));
            let done = s.done(&alice.base).unwrap_or(Value::Null);
            let attempts = s.attempts(&alice.base).len();
            c.check(
                "GS1-4-gov-submit-reports-failure",
                matches!(code, Some(c) if c != 0)
                    && done["outcome"] == json!("failed")
                    && attempts == 1,
                format!("exit {code:?}, done {done}, {attempts} attempts"),
            );
        }
        Err(e) => {
            c.check(
                "GS1-4-gov-submit-reports-failure",
                false,
                format!("gov-submit: {e}"),
            );
        }
    }

    // ---- GSr: an over-authority operation posted first is refused ----
    let r1 = sign(approve(JO, Role::Member), &[*g1.hash()], CAROL);
    let (status, r) = http.submit_one(alice, &r1);
    c.check(
        "GSr-1-refused-insufficient",
        status == 200
            && contains(
                &r,
                &json!({"receipt": "refused", "reason": "insufficient_authority",
                "authority": "insufficient", "effect": principal_effect(JO, "invited")}),
            ),
        format!("{status} {r}"),
    );
    let not_there = http.op(alice, &ohx(&r1));
    c.check(
        "GSr-2-not-inserted",
        not_there["receipt"] == json!("unknown"),
        format!("GET ops/r1 at alice {not_there}"),
    );
    pause(2);
    let at_bob = http.op(bob, &ohx(&r1));
    c.check(
        "GSr-3-not-broadcast",
        obs.governance_frames(&ohx(&r1)) == 0 && at_bob["receipt"] == json!("unknown"),
        format!(
            "observer frames {}, bob {at_bob}",
            obs.governance_frames(&ohx(&r1))
        ),
    );

    // ---- GSi: a Member's invitation is authorized ----
    let i1 = sign(invite(XAVIER, Role::Member), &[*g1.hash()], BOB);
    let (status, r) = http.submit_one(alice, &i1);
    c.check(
        "GSi-1-member-invite-authorized",
        status == 200
            && contains(
                &r,
                &json!({"receipt": "inserted", "authority": "authorized",
                "effect": principal_effect(XAVIER, "invited")}),
            ),
        format!("{status} {r}"),
    );
    let at_bob = await_op(&http, bob, &ohx(&i1), &json!({"receipt": "present"}), wait);
    c.check(
        "GSi-2-broadcast-reaches-bob",
        contains(
            &at_bob,
            &json!({"receipt": "present", "authority": "authorized",
            "effect": principal_effect(XAVIER, "invited")}),
        ) && obs.governance_frames(&ohx(&i1)) == 1,
        format!(
            "bob {at_bob}, observer frames {}",
            obs.governance_frames(&ohx(&i1))
        ),
    );

    // ---- GS4: the admin's approval, then again ----
    let a4 = sign(approve(JO, Role::Member), &[*i1.hash()], ADMIN);
    let (status, r) = http.submit_one(alice, &a4);
    c.check(
        "GS4-1-inserted-authorized-member",
        status == 200
            && contains(
                &r,
                &json!({"receipt": "inserted", "authority": "authorized",
                "effect": principal_effect(JO, "Member")}),
            ),
        format!("{status} {r}"),
    );
    let at_bob = await_op(&http, bob, &ohx(&a4), &json!({"receipt": "present"}), wait);
    c.check(
        "GS4-2-bob-learns-it",
        contains(
            &at_bob,
            &json!({"receipt": "present", "authority": "authorized",
            "effect": principal_effect(JO, "Member")}),
        ),
        format!("bob {at_bob}"),
    );
    pause(2);
    let once = obs.governance_frames(&ohx(&a4));
    c.check(
        "GS4-3-broadcast-once",
        once == 1,
        format!("observer frames {once}"),
    );
    let (status, r) = http.submit_one(alice, &a4);
    c.check(
        "GS4-4-already-present-authorized",
        status == 200
            && contains(
                &r,
                &json!({"receipt": "already_present", "authority": "authorized",
                "effect": principal_effect(JO, "Member")}),
            ),
        format!("{status} {r}"),
    );
    pause(3);
    let still = obs.governance_frames(&ohx(&a4));
    c.check(
        "GS4-5-no-rebroadcast",
        still == 1,
        format!("observer frames {still}"),
    );
    let a4_file = dir.join("a4.json");
    write_json(&a4_file, &json!(a4));
    match Submit::start(
        &a4_file,
        Some(&chain_file),
        &[alice.base.clone(), bob.base.clone()],
    ) {
        Ok(mut s) => {
            let code = s.exit(Duration::from_secs(20));
            let da = s.done(&alice.base).unwrap_or(Value::Null);
            let db = s.done(&bob.base).unwrap_or(Value::Null);
            c.check(
                "GS4-6-gov-submit-acknowledges",
                code == Some(0)
                    && da["outcome"] == json!("acknowledged")
                    && db["outcome"] == json!("acknowledged"),
                format!("exit {code:?}, alice {da}, bob {db}"),
            );
        }
        Err(e) => {
            c.check(
                "GS4-6-gov-submit-acknowledges",
                false,
                format!("gov-submit: {e}"),
            );
        }
    }

    // ---- GE: the genesis, and second roots ----
    let (status, r) = http.submit_one(alice, &f.genesis);
    c.check(
        "GE-1-own-genesis",
        status == 200
            && contains(
                &r,
                &json!({"receipt": "already_present", "authority": "root",
                "effect": {"kind": "genesis", "session": f.session(),
                    "founder": {"principal": k(ADMIN), "view": "Admin"}}}),
            ),
        format!("{status} {r}"),
    );
    let foreign = Fixture::new(XAVIER, "dt21-foreign").genesis;
    let (status, r) = http.submit_one(alice, &foreign);
    c.check(
        "GE-2-foreign-genesis-second-root",
        status == 200
            && contains(&r, &json!({"receipt": "refused", "reason": "second_root"}))
            && absent(&r, "effect"),
        format!("{status} {r}"),
    );
    let rootless = sign(invite(OBSERVER, Role::Member), &[], ADMIN);
    let (status, r) = http.submit_one(alice, &rootless);
    c.check(
        "GE-3-no-predecessors-second-root",
        status == 200
            && contains(&r, &json!({"receipt": "refused", "reason": "second_root"}))
            && absent(&r, "effect"),
        format!("{status} {r}"),
    );

    // ---- GB: signature and shape ----
    let genuine = sign(invite(OBSERVER, Role::Member), &[*a4.hash()], ADMIN);
    let other = sign(invite(XAVIER, Role::Observer), &[*a4.hash()], ADMIN);
    let mut tampered = json!(genuine);
    tampered["signature"] = json!(other)["signature"].clone();
    let body = json!({"ops": [tampered, {"op": "nonsense"}]});
    let (status, answer) = http
        .post_text(&alice.base, "/api/governance", &body.to_string())
        .unwrap_or((0, Value::Null));
    let r0 = answer["results"][0].clone();
    let r1 = answer["results"][1].clone();
    c.check(
        "GB-1-bad-signature",
        status == 200
            && contains(
                &r0,
                &json!({"receipt": "refused", "reason": "bad_signature"}),
            )
            && absent(&r0, "authority")
            && absent(&r0, "effect"),
        format!("{status} {r0}"),
    );
    c.check(
        "GB-2-malformed",
        status == 200
            && answer["results"].as_array().is_some_and(|r| r.len() == 2)
            && contains(&r1, &json!({"receipt": "refused", "reason": "malformed"}))
            && absent(&r1, "effect"),
        format!("{status} {r1}"),
    );
    let none = http.op(alice, &ohx(&genuine));
    c.check(
        "GB-3-tampered-not-inserted",
        none["receipt"] == json!("unknown"),
        format!("GET ops/{} {none}", ohx(&genuine)),
    );
    let s1 = http
        .post_text(&alice.base, "/api/governance", "not json")
        .map(|(s, _)| s)
        .unwrap_or(0);
    let s2 = http
        .post_text(&alice.base, "/api/governance", r#"{"ops": 5}"#)
        .map(|(s, _)| s)
        .unwrap_or(0);
    c.check(
        "GB-4-unparsed-body-400",
        s1 == 400 && s2 == 400,
        format!("{s1} {s2}"),
    );

    // ---- V2: the view after ----
    let v2 = http.view(alice).unwrap_or(Value::Null);
    let delta = v2["applied"]
        .as_i64()
        .zip(a["applied"].as_i64())
        .map(|(x, y)| x - y);
    c.check(
        "V2-applied",
        delta == Some(3),
        format!(
            "applied {} then {} (g1 by wire, i1, a4)",
            a["applied"], v2["applied"]
        ),
    );
    c.check(
        "V2-heads",
        str_set(&v2["heads"]) == Some(set_of(&[ohx(&a4)])),
        format!("heads {}", v2["heads"]),
    );
    c.check(
        "V2-roles",
        member_role(&v2, JO).as_deref() == Some("Member")
            && v2["invited"].as_array().is_some_and(|i| i.len() == 1)
            && list_has(&v2, "invited", XAVIER)
            && !list_has(&v2, "invited", JO)
            && v2["parked"]["count"] == json!(0),
        format!(
            "members {} invited {} parked {}",
            v2["members"], v2["invited"], v2["parked"]
        ),
    );
    c.finish();
}

/// GS2 (by the ask path and by posting the predecessor), the full buffer, and
/// 501 on an ungoverned node.
#[test]
fn dt21_door_parked() {
    let mut c = Checks::new("PARKED");
    let dir = scratch("parked");
    let http = Http::new();
    let f = detune_fixture();
    let x = sign(invite(XAVIER, Role::Member), &[f.head()], ADMIN);
    let nodes = launch(
        &dir,
        vec![
            NodeSpec::governed("alice", ALICE, f.env(ALICE)).peers(&["bob"]),
            NodeSpec::governed("bob", BOB, f.env_with(BOB, std::slice::from_ref(&x)))
                .peers(&["alice"]),
            NodeSpec::ungoverned("plain"),
        ],
    );
    let (alice, bob, plain) = (&nodes[0], &nodes[1], &nodes[2]);
    await_health(&http, &[alice, bob, plain]);
    await_mesh(
        &http,
        &[(alice, vec![bob.id.clone()]), (bob, vec![alice.id.clone()])],
    );
    let up = governed_up(&http, &[alice, bob]);
    c.check("UP", up.is_ok(), format!("{up:?}"));
    let wait = if up.is_ok() {
        Duration::from_secs(10)
    } else {
        Duration::ZERO
    };

    // ---- NG: no plane, 501 ----
    let s = http
        .submit(plain, &[&f.genesis])
        .map(|(s, _)| s)
        .unwrap_or(0);
    c.check("NG-1-ungoverned-501", s == 501, format!("status {s}"));

    // ---- GS2: a predecessor missing at alice, held by bob ----
    let pre = http.op(alice, &ohx(&x));
    let bob_has = http.op(bob, &ohx(&x));
    c.check(
        "GS2-0-premise",
        pre["receipt"] == json!("unknown") && bob_has["receipt"] == json!("present"),
        format!("x at alice {pre}, at bob {bob_has}"),
    );
    let p = sign(approve(JO, Role::Member), &[*x.hash()], BOB);
    let (status, r) = http.submit_one(alice, &p);
    c.check(
        "GS2-1-parked-undetermined",
        status == 200
            && contains(
                &r,
                &json!({"receipt": "parked", "missing": [ohx(&x)],
                "authority": "undetermined"}),
            )
            && absent(&r, "effect"),
        format!("{status} {r}"),
    );
    let settled = await_op(&http, alice, &ohx(&p), &json!({"receipt": "present"}), wait);
    c.check(
        "GS2-2-settled-insufficient",
        contains(
            &settled,
            &json!({"receipt": "present", "authority": "insufficient",
            "effect": principal_effect(JO, "invited")}),
        ),
        format!("GET ops/p {settled}"),
    );
    let gx = http.op(alice, &ohx(&x));
    c.check(
        "GS2-3-predecessor-fetched",
        contains(
            &gx,
            &json!({"receipt": "present", "authority": "authorized",
            "effect": principal_effect(XAVIER, "invited")}),
        ),
        format!("GET ops/x {gx}"),
    );
    let v = http.view(alice).unwrap_or(Value::Null);
    c.check(
        "GS2-4-view",
        member_role(&v, JO).is_none()
            && list_has(&v, "invited", JO)
            && v["parked"]["count"] == json!(0),
        format!(
            "members {} invited {} parked {}",
            v["members"], v["invited"], v["parked"]
        ),
    );

    // ---- GS2p: a predecessor nobody connected holds; then it is posted ----
    let y = sign(invite(YOLANDA, Role::Member), &[*p.hash()], ADMIN);
    let q = sign(approve(JO, Role::Member), &[*y.hash()], BOB);
    let (status, r) = http.submit_one(alice, &q);
    c.check(
        "GS2p-1-parked",
        status == 200
            && contains(
                &r,
                &json!({"receipt": "parked", "missing": [ohx(&y)],
                "authority": "undetermined"}),
            )
            && absent(&r, "effect"),
        format!("{status} {r}"),
    );
    if up.is_ok() {
        thread::sleep(Duration::from_secs(1));
    }
    let gq = http.op(alice, &ohx(&q));
    c.check(
        "GS2p-2-get-parked",
        contains(
            &gq,
            &json!({"receipt": "parked", "missing": [ohx(&y)], "authority": "undetermined"}),
        ),
        format!("GET ops/q {gq}"),
    );
    let v = http.view(alice).unwrap_or(Value::Null);
    c.check(
        "GS2p-3-view-parked",
        v["parked"]["count"] == json!(1)
            && str_set(&v["parked"]["missing"]) == Some(set_of(&[ohx(&y)])),
        format!("parked {}", v["parked"]),
    );
    let (status, r) = http.submit_one(alice, &y);
    c.check(
        "GS2p-4-predecessor-inserted-also-placed",
        status == 200
            && contains(
                &r,
                &json!({"receipt": "inserted", "authority": "authorized",
                "effect": principal_effect(YOLANDA, "invited")}),
            )
            && str_set(&r["also_placed"]).is_some_and(|s| s.contains(&ohx(&q))),
        format!("{status} {r}"),
    );
    let gq = http.op(alice, &ohx(&q));
    c.check(
        "GS2p-5-placed-insufficient",
        contains(
            &gq,
            &json!({"receipt": "present", "authority": "insufficient",
            "effect": principal_effect(JO, "invited")}),
        ),
        format!("GET ops/q {gq}"),
    );

    // ---- GF: the full buffer ----
    let z = sign(invite(ZED, Role::Member), &[*q.hash()], ADMIN);
    let fill: Vec<_> = (0..=4096)
        .map(|i| {
            sign(
                invite(&format!("dt21-park-{i}"), Role::Member),
                &[*z.hash()],
                ADMIN,
            )
        })
        .collect();
    let mut parked = 0usize;
    let mut statuses = std::collections::BTreeSet::new();
    for chunk in fill[..4096].chunks(32) {
        let refs: Vec<_> = chunk.iter().collect();
        match http.submit(alice, &refs) {
            Ok((status, body)) => {
                statuses.insert(status);
                parked += body["results"]
                    .as_array()
                    .map(|r| r.iter().filter(|x| x["receipt"] == json!("parked")).count())
                    .unwrap_or(0);
            }
            Err(e) => {
                statuses.insert(0);
                c.report("GF-transport", e);
            }
        }
    }
    c.check(
        "GF-1-4096-parked",
        parked == 4096 && statuses == [200].into_iter().collect(),
        format!("{parked} parked, statuses {statuses:?}"),
    );
    let last = &fill[4096];
    let (status, r) = http.submit_one(alice, last);
    c.check(
        "GF-2-buffer-full",
        status == 200
            && contains(&r, &json!({"receipt": "refused", "reason": "buffer_full"}))
            && absent(&r, "effect"),
        format!("{status} {r}"),
    );
    let gl = http.op(alice, &ohx(last));
    let v = http.view(alice).unwrap_or(Value::Null);
    c.check(
        "GF-3-not-held",
        gl["receipt"] == json!("unknown") && v["parked"]["count"] == json!(4096),
        format!("GET ops/last {gl}, parked count {}", v["parked"]["count"]),
    );
    c.finish();
}
