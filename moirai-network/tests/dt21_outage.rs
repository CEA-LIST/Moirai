//! DT.21 oracle, recovery and the causal control at process level (vault
//! `spec/items/DT.21.md`; note 28 section 4.6). The docker forms of R1 and R2
//! (dt-carol on `detune_island`, dt-relay, the governed image) are DT.15's;
//! these are their analogues on `model_node` processes, registered as R1p,
//! R2p and the matched control R2c:
//!
//! - R1p: `kill -STOP` freezes dt-carol's process as `docker pause` freezes a
//!   container's: the kernel still accepts connections and buffers a POST.
//! - R2p: dt-carol is started with no replication peer at all, so it has no
//!   replication route for the whole run; every submission attempt to it
//!   passes through `gate-fwd`, which drops rather than buffers, and the poller
//!   sends only `GET` to its own port. One permit, exactly one forwarded POST.
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-network --test dt21_outage -- --test-threads=1 --nocapture
//! ```

mod dt21_common;

use std::{
    thread,
    time::{Duration, Instant},
};

use dt21_common::*;
use moirai_governance::{Role, SignedGovOp};
use serde_json::{json, Value};

fn sleep_until(start: Instant, offset: Duration) {
    let target = start + offset;
    let now = Instant::now();
    if target > now {
        thread::sleep(target - now);
    }
}

fn files(
    dir: &std::path::Path,
    f: &Fixture,
    op: &SignedGovOp,
) -> (std::path::PathBuf, std::path::PathBuf) {
    let op_file = dir.join("op.json");
    let chain_file = dir.join("chain.json");
    write_json(&op_file, &json!(op));
    write_json(&chain_file, &json!(f.all()));
    (op_file, chain_file)
}

/// R1p: recovery with the retry tool, dt-carol frozen for 60 s.
#[test]
fn dt21_outage_r1p_recovery() {
    let mut c = Checks::new("R1P");
    let dir = scratch("r1p");
    let http = Http::new();
    let f = detune_fixture();
    let nodes = launch(
        &dir,
        vec![
            NodeSpec::governed("alice", ALICE, f.env(ALICE)).peers(&["bob", "carol", "jo"]),
            NodeSpec::governed("bob", BOB, f.env(BOB)).peers(&["alice", "carol", "jo"]),
            NodeSpec::governed("carol", CAROL, f.env(CAROL)).peers(&["alice", "bob", "jo"]),
            NodeSpec::governed("jo", JO, f.env(JO)).peers(&["alice", "bob", "carol"]),
        ],
    );
    let all: Vec<&Node> = nodes.iter().collect();
    await_health(&http, &all);
    let mesh: Vec<(&Node, Vec<String>)> = nodes
        .iter()
        .map(|n| {
            (
                n,
                nodes
                    .iter()
                    .filter(|o| o.id != n.id)
                    .map(|o| o.id.clone())
                    .collect(),
            )
        })
        .collect();
    await_mesh(&http, &mesh);
    let up = governed_up(&http, &all);
    c.check("UP", up.is_ok(), format!("{up:?}"));
    let ids = [
        "R1-1-three-acknowledge",
        "R1-2-carol-attempts-fail-while-frozen",
        "R1-3-carol-authorized-within-30s",
        "R1-4-acknowledged-after-resume",
        "R1-5-carol-lists-jo-member",
        "R1-6-gov-submit-exits-0",
    ];
    if up.is_err() {
        c.fail_all(&ids, "no node answers GET /api/governance");
        c.finish();
        return;
    }
    let (alice, bob, carol, jo) = (&nodes[0], &nodes[1], &nodes[2], &nodes[3]);
    let a = sign(approve(JO, Role::Member), &[f.head()], ADMIN);
    let (op_file, chain_file) = files(&dir, &f, &a);

    carol.signal("-STOP");
    let t_pause = now_ms();
    let targets = vec![
        alice.base.clone(),
        bob.base.clone(),
        jo.base.clone(),
        carol.base.clone(),
    ];
    let start = Instant::now();
    let mut s = match Submit::start(&op_file, Some(&chain_file), &targets) {
        Ok(s) => s,
        Err(e) => {
            carol.signal("-CONT");
            c.fail_all(&ids, &format!("gov-submit: {e}"));
            c.finish();
            return;
        }
    };
    let t_submit = s.started_ms;
    let three: Vec<Value> = targets[..3]
        .iter()
        .map(|t| {
            s.await_done(t, Duration::from_secs(15))
                .map(|d| d["outcome"].clone())
                .unwrap_or(Value::Null)
        })
        .collect();
    c.check(
        "R1-1-three-acknowledge",
        three.iter().all(|o| *o == json!("acknowledged")),
        format!("alice, bob, jo: {three:?}"),
    );
    sleep_until(start, Duration::from_secs(60));
    let frozen = s.attempts(&carol.base);
    c.check(
        "R1-2-carol-attempts-fail-while-frozen",
        frozen.len() >= 2
            && frozen
                .iter()
                .all(|a| a["result"] == json!("timeout") || a["result"] == json!("error"))
            && s.done(&carol.base).is_none(),
        format!(
            "{} attempts on carol: {:?}",
            frozen.len(),
            frozen
                .iter()
                .map(|a| a["result"].clone())
                .collect::<Vec<_>>()
        ),
    );
    carol.signal("-CONT");
    let t_resume = now_ms();
    let resumed = Instant::now();
    let receipt = await_op(
        &http,
        carol,
        &ohx(&a),
        &json!({"receipt": "present", "authority": "authorized"}),
        Duration::from_secs(30),
    );
    let within = resumed.elapsed();
    c.check(
        "R1-3-carol-authorized-within-30s",
        contains(
            &receipt,
            &json!({"receipt": "present", "authority": "authorized"}),
        ) && within <= Duration::from_secs(30),
        format!("{receipt} after {} ms", within.as_millis()),
    );
    let done = s
        .await_done(
            &carol.base,
            Duration::from_secs(30).saturating_sub(resumed.elapsed()) + Duration::from_secs(5),
        )
        .unwrap_or(Value::Null);
    c.check(
        "R1-4-acknowledged-after-resume",
        done["outcome"] == json!("acknowledged")
            && done["done_ms"].as_u64().is_some_and(|t| t >= t_resume),
        format!("done {done}; T_resume {t_resume}"),
    );
    let v = http.view(carol).unwrap_or(Value::Null);
    c.check(
        "R1-5-carol-lists-jo-member",
        member_role(&v, JO).as_deref() == Some("Member"),
        format!("members {}", v["members"]),
    );
    let code = s.exit(Duration::from_secs(10));
    c.check(
        "R1-6-gov-submit-exits-0",
        code == Some(0),
        format!("exit {code:?}"),
    );
    c.report(
        "R1-times",
        format!(
            "T_pause {t_pause} T_submit {t_submit} T_resume {t_resume}; carol attempts {:?}",
            s.attempts(&carol.base)
                .iter()
                .map(|a| (
                    a["start_ms"].clone(),
                    a["end_ms"].clone(),
                    a["result"].clone()
                ))
                .collect::<Vec<_>>()
        ),
    );
    c.finish();
}

/// R2p and R2c share their setup and differ only in the permit at T_open.
fn r2(case: &str, permit: bool) {
    let mut c = Checks::new(case);
    let dir = scratch(case);
    let http = Http::new();
    let f = detune_fixture();
    let nodes = launch(
        &dir,
        vec![
            NodeSpec::governed("alice", ALICE, f.env(ALICE)).peers(&["bob", "jo"]),
            NodeSpec::governed("bob", BOB, f.env(BOB)).peers(&["alice", "jo"]),
            NodeSpec::governed("jo", JO, f.env(JO)).peers(&["alice", "bob"]),
            // No replication peer: carol has no replication route at all.
            NodeSpec::governed("carol", CAROL, f.env(CAROL)),
        ],
    );
    let all: Vec<&Node> = nodes.iter().collect();
    await_health(&http, &all);
    await_mesh(
        &http,
        &[
            (&nodes[0], vec![nodes[1].id.clone(), nodes[2].id.clone()]),
            (&nodes[1], vec![nodes[0].id.clone(), nodes[2].id.clone()]),
            (&nodes[2], vec![nodes[0].id.clone(), nodes[1].id.clone()]),
        ],
    );
    let (alice, bob, jo, carol) = (&nodes[0], &nodes[1], &nodes[2], &nodes[3]);
    let up = governed_up(&http, &all);
    c.check("UP", up.is_ok(), format!("{up:?}"));
    let p = if permit { "R2" } else { "R2c" };
    let ids: Vec<String> = if permit {
        vec![
            "route-1",
            "pre",
            "1-three-acknowledge",
            "2-lack-shown",
            "3-not-member-before",
            "4-nothing-forwarded-before",
            "5-forwarded-exactly-one",
            "6-carol-authorized",
            "7-carol-lists-jo-member",
            "8-route-2",
            "9-run-valid",
        ]
    } else {
        vec![
            "route-1",
            "pre",
            "1-three-acknowledge",
            "2-lack-shown",
            "3-not-member-before",
            "4-nothing-forwarded-before",
            "5-nothing-forwarded",
            "6-carol-still-unknown",
            "7-carol-not-member",
            "8-route-2",
            "9-run-valid",
        ]
    }
    .into_iter()
    .map(|s| format!("{p}-{s}"))
    .collect();
    if up.is_err() {
        let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
        c.fail_all(&refs, "no node answers GET /api/governance");
        c.finish();
        return;
    }
    let route = |c: &mut Checks, id: &str| {
        let m = http.metrics(carol);
        let peers = http.connected(carol);
        c.check(
            id,
            m["peer_count"] == json!(0)
                && m["routes"].as_object().is_some_and(|r| r.is_empty())
                && peers.is_empty(),
            format!(
                "carol peer_count {} routes {} connected {peers:?}",
                m["peer_count"], m["routes"]
            ),
        );
    };
    route(&mut c, &ids[0]);
    let a = sign(approve(JO, Role::Member), &[f.head()], ADMIN);
    let pres: Vec<Value> = a
        .predecessors()
        .iter()
        .map(|h| http.op(carol, &hx(h)))
        .collect();
    c.check(
        &ids[1],
        pres.iter().all(|v| v["receipt"] == json!("present")),
        format!("carol on the approval's predecessors: {pres:?}"),
    );
    let gate = GateFwd::start(carol.http);
    let (op_file, chain_file) = files(&dir, &f, &a);
    let targets = vec![
        alice.base.clone(),
        bob.base.clone(),
        jo.base.clone(),
        gate.url(),
    ];
    let start = Instant::now();
    let mut s = match Submit::start(&op_file, Some(&chain_file), &targets) {
        Ok(s) => s,
        Err(e) => {
            let refs: Vec<&str> = ids[2..].iter().map(String::as_str).collect();
            c.fail_all(&refs, &format!("gov-submit: {e}"));
            c.finish();
            return;
        }
    };
    sleep_until(start, Duration::from_secs(30));
    let three: Vec<Value> = targets[..3]
        .iter()
        .map(|t| {
            s.done(t)
                .map(|d| d["outcome"].clone())
                .unwrap_or(Value::Null)
        })
        .collect();
    c.check(
        &ids[2],
        three.iter().all(|o| *o == json!("acknowledged")),
        format!("alice, bob, jo at T_submit + 30 s: {three:?}"),
    );
    // Lack shown: once a second from T_submit + 30 s, and once more before T_open.
    let mut polls: Vec<Value> = Vec::new();
    while start.elapsed() < Duration::from_secs(59) {
        polls.push(http.op(carol, &ohx(&a))["receipt"].clone());
        thread::sleep(Duration::from_secs(1));
    }
    sleep_until(start, Duration::from_secs(60));
    polls.push(http.op(carol, &ohx(&a))["receipt"].clone());
    c.check(
        &ids[3],
        polls.len() >= 25 && polls.iter().all(|r| *r == json!("unknown")),
        format!(
            "{} polls, answers {:?}",
            polls.len(),
            polls
                .iter()
                .map(Value::to_string)
                .collect::<std::collections::BTreeSet<_>>()
        ),
    );
    let v = http.view(carol).unwrap_or(Value::Null);
    c.check(
        &ids[4],
        v.is_object() && member_role(&v, JO).is_none(),
        format!("carol's members {}", v["members"]),
    );
    c.check(
        &ids[5],
        gate.forwarded_count() == 0 && gate.dropped.load(std::sync::atomic::Ordering::SeqCst) >= 1,
        format!(
            "forwarded {}, dropped {}",
            gate.forwarded_count(),
            gate.dropped.load(std::sync::atomic::Ordering::SeqCst)
        ),
    );
    if permit {
        gate.grant_one();
    }
    sleep_until(start, Duration::from_secs(90));
    let forwarded: Vec<_> = gate.forwarded.lock().expect("forwarded").clone();
    let receipt = http.op(carol, &ohx(&a));
    let v = http.view(carol).unwrap_or(Value::Null);
    if permit {
        let the_post = forwarded.first().is_some_and(|r| {
            r.method == "POST"
                && r.path == "/api/governance"
                && serde_json::from_str::<Value>(&r.body)
                    .ok()
                    .and_then(|b| serde_json::from_value::<SignedGovOp>(b["ops"][0].clone()).ok())
                    .is_some_and(|op| ohx(&op) == ohx(&a))
        });
        c.check(
            &ids[6],
            forwarded.len() == 1 && the_post,
            format!(
                "forwarded {}: {:?}",
                forwarded.len(),
                forwarded
                    .iter()
                    .map(|r| format!("{} {}", r.method, r.path))
                    .collect::<Vec<_>>()
            ),
        );
        c.check(
            &ids[7],
            contains(
                &receipt,
                &json!({"receipt": "present", "authority": "authorized"}),
            ),
            format!(
                "carol GET ops {receipt}; gov-submit {:?}",
                s.done(&gate.url())
            ),
        );
        c.check(
            &ids[8],
            member_role(&v, JO).as_deref() == Some("Member"),
            format!("carol's members {}", v["members"]),
        );
    } else {
        c.check(
            &ids[6],
            forwarded.is_empty(),
            format!("forwarded {}", forwarded.len()),
        );
        c.check(
            &ids[7],
            receipt["receipt"] == json!("unknown"),
            format!("carol GET ops {receipt}"),
        );
        c.check(
            &ids[8],
            v.is_object() && member_role(&v, JO).is_none(),
            format!("carol's members {}", v["members"]),
        );
    }
    route(&mut c, &ids[9]);
    let invalid = gate.invalid.lock().expect("invalid").clone();
    c.check(&ids[10], invalid.is_empty(), format!("invalid {invalid:?}"));
    c.report(
        "gov-submit",
        format!(
            "gate attempts {:?}",
            s.attempts(&gate.url())
                .iter()
                .map(|a| (a["start_ms"].clone(), a["result"].clone()))
                .collect::<Vec<_>>()
        ),
    );
    let _ = s.exit(Duration::ZERO);
    c.finish();
}

#[test]
fn dt21_outage_r2p_causal_control() {
    r2("R2P", true);
}

#[test]
fn dt21_outage_r2c_matched_control() {
    r2("R2C", false);
}
