//! DT.14 oracle: the governed `model_node` as five processes on loopback
//! (vault `spec/items/DT.14.md`; note 25 v2 row DT.14, note 28 revision 3
//! sections 3 and 4, DT.40's decision R1m-f-p).
//!
//! Three scenarios, each its own set of processes, every assertion over HTTP:
//!
//! - `dt14_governed_five_nodes` (GOV): dt-alice, dt-bob, dt-carol and dt-jo
//!   as governed `model_node` processes from `gov-mint`'s genesis and roster
//!   (K_admin in a founder seed file no node is given), and dt-xavier's
//!   writer without the readiness guard (see `dt14_common`). F1 is created at
//!   dt-alice under the JSON CRDT's rules digest and joined by the others by
//!   signed state transfer. `X-WAS-HERE` is written by xavier; `JO-EARLY` by
//!   dt-jo before its approval, reaching dt-alice only after two rounds of
//!   concurrent member writes; `Approve(jo)` is signed by `gov-mint` and
//!   submitted by `gov-submit`, to dt-carol last and while dt-carol has every
//!   peer paused; `JO-AFTER-APPROVE` is written by dt-jo once it is a Member.
//!   A poller reads the three members' documents and views through the run.
//! - `dt14_ungoverned_five_nodes` (UNGOV): the same nodes, the same document
//!   and the same writes up to `JO-EARLY`, with no governance anywhere, so
//!   that the run shows the admission check can fail.
//! - `dt14_transfer_cases` (TRANSFER): a governed joiner refuses an answer
//!   with no statement to its outstanding request as `unsolicited` and then
//!   adopts the genuine one; a governed joiner whose join names other rules
//!   refuses F1's genuine transfer as `rules_mismatch`; both counted by reason
//!   on `GET /api/model/{id}/metrics`.
//!
//! ```bash
//! nice -n 10 cargo build -j 2 -p moirai-interp --features network --example model_node
//! nice -n 10 cargo build -j 2 --bin gov-mint --bin gov-submit
//! nice -n 10 cargo test -j 2 -p moirai-interp --features network \
//!     --test dt14_governed_nodes_l3 -- --test-threads=1 --nocapture
//! ```
#![cfg(feature = "network")]

mod dt14_common;

use std::{
    path::Path,
    thread,
    time::{Duration, Instant},
};

use dt14_common::*;
use serde_json::{Value, json};

/// dt-xavier's writer: this binary run again by the oracle (never by cargo
/// on its own; without `DT14_STRANGER` it returns at once).
#[test]
#[ignore = "dt-xavier's writer process, started by the DT.14 oracle itself"]
fn dt14_xavier_stranger_node() {
    if std::env::var("DT14_STRANGER").is_err() {
        return;
    }
    run_stranger_from_env();
}

/// Fail `id` with `why` and answer the reason the rest is not reached.
fn blocked(c: &mut Checks, id: &str, why: impl std::fmt::Display) -> String {
    c.check(id, false, &why);
    format!("{id} failed ({why})")
}

/// The document every replica of GOV must serve at the end, written by hand
/// from the schedule: each key one write, `X-WAS-HERE` in none.
fn expected_gov() -> Value {
    json!({
        "A0": "a", "A1": "a", "A2": "a", "A3": "a",
        "B2": "b", "B3": "b", "C2": "c", "C3": "c",
        "JO-EARLY": "j", "JO-AFTER-APPROVE": "k",
    })
}

fn doc_holds(http: &Http, p: &Proc, f1: &str, key: &str) -> bool {
    http.state(p, f1).is_some_and(|d| holds(&d, key))
}

/// Wait until every `(proc, key)` is held, at most `limit`.
fn await_keys(
    http: &Http,
    f1: &str,
    want: &[(&Proc, &str)],
    limit: Duration,
) -> Result<(), String> {
    for (p, key) in want {
        if wait_for(limit, || doc_holds(http, p, f1, key).then_some(())).is_none() {
            return Err(format!(
                "{} does not serve {key} within {} s; it serves {}",
                p.name,
                limit.as_secs(),
                http.state(p, f1).unwrap_or(Value::Null)
            ));
        }
    }
    Ok(())
}

/// Ruling R1's density floor over one member's reads, for the window from
/// F1's creation (`created`) to FINAL (`final_at`): whether it holds, and the
/// detail (count, first and last read, longest gap, each clause's outcome).
fn density(s: &Seen, created: u64, final_at: u64) -> (bool, String) {
    let first = s.first_read();
    let last = s.last_read();
    let gap = s.max_gap();
    let first_ok = first.is_some_and(|f| f <= created + FIRST_READ_MS);
    let last_ok = last.is_some_and(|l| l >= final_at);
    let gap_ok = gap.is_some_and(|(g, _)| g <= MAX_GAP_MS);
    let count_ok = s.polls >= MIN_READS;
    let ms = |t: Option<u64>, from: u64| t.map(|t| t as i64 - from as i64);
    (
        first_ok && last_ok && gap_ok && count_ok,
        format!(
            "{} state reads ({} unreadable; at least {MIN_READS}: {count_ok}); first at {first:?}, {:?} ms after F1's creation at {created} (at most {FIRST_READ_MS}: {first_ok}); last at {last:?}, {:?} ms after FINAL at {final_at} (at least 0: {last_ok}); max gap {:?} ms, ending at {:?} (at most {MAX_GAP_MS}: {gap_ok})",
            s.polls,
            s.unreadable,
            ms(first, created),
            ms(last, final_at),
            gap.map(|(g, _)| g),
            gap.map(|(_, at)| at),
        ),
    )
}

fn held_detail(http: &Http, p: &Proc, f1: &str, principal: &str) -> (u64, u64) {
    let held_ops = http
        .metrics(p, f1)
        .and_then(|m| m["held_ops"].as_u64())
        .unwrap_or(0);
    let by_view = http
        .view(p)
        .map(|v| held_count(&v, f1, principal))
        .unwrap_or(0);
    (held_ops, by_view)
}

// =============================================================================
// GOV
// =============================================================================

const GOV: &[&str] = &[
    "G-UP",
    "G-F1-created",
    "TV-bob",
    "TV-carol",
    "TV-jo",
    "G-A1",
    "X0-written",
    "X-held-alice",
    "X-held-bob",
    "X-held-carol",
    "J0-written",
    "J-held-bob",
    "J-held-carol",
    "R-rounds",
    "J-held-alice",
    "C-paused",
    "A-acknowledged",
    "J1-written",
    "REL-alice",
    "REL-bob",
    "AFTER-alice",
    "AFTER-bob",
    "C-not-yet",
    "C-acknowledged",
    "REL-carol-own",
    "AFTER-carol",
    "NEVER-X-alice",
    "NEVER-X-bob",
    "NEVER-X-carol",
    "NEVER-J-alice",
    "NEVER-J-bob",
    "NEVER-J-carol",
    "X-held-end",
    "FINAL",
];

/// The density floor of the six NEVER checks, ruling R1 (Cam, 2026-10-13;
/// vault `spec/items/DT.14.md`), in place of "at least 50 reads of each": the
/// state reads of each member (answered 200) cover the window, the first
/// started at most `FIRST_READ_MS` after F1's creation and the last at or
/// after FINAL; no two consecutive ones start more than `MAX_GAP_MS` apart;
/// and there are at least `MIN_READS` of them.
const FIRST_READ_MS: u64 = 500;
const MAX_GAP_MS: u64 = 500;
const MIN_READS: u64 = 20;
/// The budget of the claim: from a node's applied checkpoint.
const BUDGET_MS: u64 = 30_000;

#[test]
fn dt14_governed_five_nodes() {
    let mut c = Checks::new("GOV", GOV);
    let dir = scratch("gov");
    let stopped = governed(&mut c, &dir).err();
    c.finish(stopped);
}

fn governed(c: &mut Checks, dir: &Path) -> Result<(), String> {
    let http = Http::new();
    let js = Json::new();
    let digest = json_digest();
    let rules = rules_dir(dir, false).to_string_lossy().to_string();

    // ---- G-UP: the fixture, five processes, the registry ----
    let minted = match mint_fixture(dir) {
        Ok(m) => m,
        Err(e) => return Err(blocked(c, "G-UP", format!("gov-mint: {e}"))),
    };
    let (ka, kb, kc, kj, kx) = (k(ALICE), k(BOB), k(CAROL), k(JO), k(XAVIER));
    let node_env = |phrase: &str| {
        let mut env = minted.env(phrase);
        env.push(("METAMODEL_DIR".into(), rules.clone()));
        env
    };
    let mut stranger_env = minted.env(XAVIER);
    stranger_env.retain(|(name, _)| name != "MOIRAI_GOV_SEED");
    stranger_env.push(("DT14_STRANGER_PHRASE".into(), XAVIER.into()));
    stranger_env.push((
        "DT14_F1_FILE".into(),
        dir.join("f1.id").to_string_lossy().to_string(),
    ));
    let specs = vec![
        Spec::new("alice", &ka, Program::ModelNode, node_env(ALICE))
            .peers(&["bob", "carol", "jo", "xavier"]),
        Spec::new("bob", &kb, Program::ModelNode, node_env(BOB))
            .peers(&["alice", "carol", "jo", "xavier"]),
        Spec::new("carol", &kc, Program::ModelNode, node_env(CAROL))
            .peers(&["alice", "bob", "jo", "xavier"]),
        Spec::new("jo", &kj, Program::ModelNode, node_env(JO))
            .peers(&["alice", "bob", "carol", "xavier"]),
        Spec::new("xavier", &kx, Program::Stranger, stranger_env)
            .peers(&["alice", "bob", "carol", "jo"]),
    ];
    let procs = match launch(dir, specs) {
        Ok(p) => p,
        Err(e) => return Err(blocked(c, "G-UP", e)),
    };
    let (alice, bob, carol, jo, xavier) = (&procs[0], &procs[1], &procs[2], &procs[3], &procs[4]);
    let members = [alice, bob, carol];
    let nodes = [alice, bob, carol, jo];
    if let Err(e) = await_health(&http, &[alice, bob, carol, jo, xavier]) {
        return Err(blocked(c, "G-UP", e));
    }
    let mesh: Vec<(&Proc, Vec<String>)> = nodes
        .iter()
        .map(|n| {
            (
                *n,
                nodes
                    .iter()
                    .filter(|o| o.id != n.id)
                    .map(|o| o.id.clone())
                    .collect(),
            )
        })
        .collect();
    if let Err(e) = await_mesh(&http, &mesh) {
        return Err(blocked(c, "G-UP", e));
    }
    let views: Vec<Option<Value>> = nodes
        .iter()
        .map(|n| wait_for(Duration::from_secs(15), || http.view(n)))
        .collect();
    let registry_ok = views.iter().zip(nodes.iter()).all(|(v, n)| {
        v.as_ref().is_some_and(|v| {
            v["session"] == json!(minted.session())
                && v["self"] == json!(n.id)
                && v["self"] != json!(minted.founder)
                && has_role(v, &minted.founder, "Admin")
                && [&ka, &kb, &kc].iter().all(|p| has_role(v, p, "Member"))
                && lists_invited(v, &kj)
                && !has_role(v, &kj, "Member")
                && !v.to_string().contains(&kx)
                && v["members"]
                    .as_array()
                    .is_some_and(|m| m.iter().filter(|e| e["role"] == json!("Admin")).count() == 1)
        })
    });
    if !c.check(
        "G-UP",
        registry_ok,
        format!(
            "four governed model_node processes and xavier's writer; session {}; views {:?}",
            minted.session(),
            views
                .iter()
                .map(|v| v.as_ref().map(|v| format!(
                    "self {} members {} invited {}",
                    v["self"], v["members"], v["invited"]
                )))
                .collect::<Vec<_>>()
        ),
    ) {
        return Err("G-UP failed".into());
    }

    // ---- G-F1-created: F1 at dt-alice under the JSON CRDT's rules digest ----
    let created = http.register(alice, None, &digest).and_then(|f1| {
        // F1's creation: the start of the window the NEVER checks cover (R1).
        let at = now_ms();
        http.write(alice, &f1, &js.put("A0", 'a')).map(|_| (f1, at))
    });
    let (f1, t_created) = match created {
        Ok(created) => created,
        Err(e) => return Err(blocked(c, "G-F1-created", e)),
    };
    c.check(
        "G-F1-created",
        doc_holds(&http, alice, &f1, "A0"),
        format!(
            "F1 {f1} under rules digest {digest}; alice serves {:?}",
            http.state(alice, &f1)
        ),
    );
    release_stranger(dir, &f1);
    let mut poller = Poller::start(
        members
            .iter()
            .map(|m| (m.name.clone(), m.base.clone()))
            .collect(),
        f1.clone(),
        kj.clone(),
    );

    // ---- TV: each governed joiner adopts F1 by signed transfer ----
    let mut joined = Vec::new();
    for joiner in [bob, carol, jo] {
        let at = Instant::now();
        let r = http.register(joiner, Some(&f1), &digest);
        joined.push((joiner, at, r));
    }
    let mut all_adopted = true;
    for (joiner, at, r) in &joined {
        let id = format!("TV-{}", joiner.name);
        let adopted = r.is_ok()
            && wait_for(Duration::from_secs(30).saturating_sub(at.elapsed()), || {
                doc_holds(&http, joiner, &f1, "A0").then_some(())
            })
            .is_some();
        let refusals = http
            .metrics(joiner, &f1)
            .map(|m| m["transfer_refused"].clone())
            .unwrap_or(Value::Null);
        all_adopted &= c.check(
            &id,
            adopted,
            format!(
                "join {:?}; after {} ms serves {:?}; transfer_refused {refusals}",
                r.as_ref().map(|_| "registered"),
                at.elapsed().as_millis(),
                http.state(joiner, &f1)
            ),
        );
    }
    if !all_adopted {
        return Err("a governed joiner never adopted F1 (TV)".into());
    }

    // ---- G-A1: jo's readiness marker, delivered everywhere ----
    let a1 = http.write(alice, &f1, &js.put("A1", 'a')).and_then(|_| {
        await_keys(
            &http,
            &f1,
            &[
                (bob, "A1"),
                (carol, "A1"),
                (jo, "A1"),
                (xavier, "A0"),
                (xavier, "A1"),
            ],
            Duration::from_secs(30),
        )
    });
    if let Err(e) = a1 {
        return Err(blocked(c, "G-A1", e));
    }
    c.check(
        "G-A1",
        true,
        "bob, carol, jo and xavier's writer serve A0 and A1",
    );

    // ---- X: xavier's write reaches the members and is held there ----
    let x0 = http.write(xavier, &f1, &js.put(X_MARK, 'x'));
    let x_ok = c.check(
        "X0-written",
        x0.is_ok() && doc_holds(&http, xavier, &f1, X_MARK),
        format!("xavier's writer: {x0:?}"),
    );
    for m in members {
        let id = format!("X-held-{}", m.name);
        if !x_ok {
            c.check(&id, false, "not reached: X0-written failed");
            continue;
        }
        let got = wait_for(Duration::from_secs(15), || {
            let (ops, by_view) = held_detail(&http, m, &f1, &kx);
            (ops >= 1 && by_view >= 1).then_some((ops, by_view))
        });
        let (ops, by_view) = got.unwrap_or_else(|| held_detail(&http, m, &f1, &kx));
        c.check(
            &id,
            got.is_some(),
            format!("held_ops {ops}; view held K_xavier {by_view}"),
        );
    }

    // ---- J0: JO-EARLY, with dt-alice and dt-jo cut from each other ----
    let cut = http.pause(alice, &kj).and_then(|_| http.pause(jo, &ka));
    if let Err(e) = cut {
        return Err(blocked(c, "J0-written", format!("the alice-jo cut: {e}")));
    }
    let j0 = http.write(jo, &f1, &js.put(JO_EARLY, 'j'));
    if !c.check(
        "J0-written",
        j0.is_ok() && doc_holds(&http, jo, &f1, JO_EARLY),
        format!("jo: {j0:?}"),
    ) {
        return Err("J0-written failed: dt-jo could not write JO-EARLY".into());
    }
    for m in [bob, carol] {
        let id = format!("J-held-{}", m.name);
        let got = wait_for(Duration::from_secs(15), || {
            http.view(m)
                .map(|v| held_count(&v, &f1, &kj))
                .filter(|n| *n >= 1)
        });
        c.check(
            &id,
            got.is_some() && !doc_holds(&http, m, &f1, JO_EARLY),
            format!(
                "view held K_jo {:?}; serves JO-EARLY {}",
                got,
                doc_holds(&http, m, &f1, JO_EARLY)
            ),
        );
    }

    // ---- R: two rounds of member writes, concurrent with the held JO-EARLY ----
    let rounds = (|| -> Result<(), String> {
        for (a, b, cc) in [("A2", "B2", "C2"), ("A3", "B3", "C3")] {
            http.write(alice, &f1, &js.put(a, 'a'))?;
            await_keys(&http, &f1, &[(bob, a), (carol, a)], Duration::from_secs(30))?;
            http.write(bob, &f1, &js.put(b, 'b'))?;
            http.write(carol, &f1, &js.put(cc, 'c'))?;
            await_keys(
                &http,
                &f1,
                &[(alice, b), (alice, cc), (bob, cc), (carol, b)],
                Duration::from_secs(30),
            )?;
        }
        Ok(())
    })();
    if let Err(e) = rounds {
        return Err(blocked(c, "R-rounds", e));
    }
    c.check(
        "R-rounds",
        true,
        format!(
            "A2 B2 C2 A3 B3 C3 delivered at alice, bob and carol; alice's F1 stability {}",
            http.metrics(alice, &f1)
                .map(|m| format!(
                    "stable_version {} stable_prefix {} retained {}",
                    m["stable_version"], m["stable_prefix"], m["retained_ops"]
                ))
                .unwrap_or_default()
        ),
    );

    // ---- J-held-alice: JO-EARLY reaches dt-alice after the rounds ----
    let healed = http.resume(alice, &kj).and_then(|_| http.resume(jo, &ka));
    if let Err(e) = healed {
        return Err(blocked(c, "J-held-alice", format!("healing the cut: {e}")));
    }
    let got = wait_for(Duration::from_secs(15), || {
        http.view(alice)
            .map(|v| held_count(&v, &f1, &kj))
            .filter(|n| *n >= 1)
    });
    c.check(
        "J-held-alice",
        got.is_some() && !doc_holds(&http, alice, &f1, JO_EARLY),
        format!(
            "view held K_jo {:?}; serves JO-EARLY {}",
            got,
            doc_holds(&http, alice, &f1, JO_EARLY)
        ),
    );
    let caught_up = await_keys(
        &http,
        &f1,
        &[(jo, "A3"), (jo, "B3"), (jo, "C3")],
        Duration::from_secs(30),
    );
    c.report("jo-caught-up", format!("{caught_up:?}"));
    // The hold, observed by the poller at all three members.
    thread::sleep(Duration::from_secs(3));

    // ---- C-paused: dt-carol cut from every peer ----
    let paused = http.pause_all(carol);
    let carol_peers = http.peers(carol);
    let none_connected =
        !carol_peers.is_empty() && carol_peers.iter().all(|(_, s)| s != "Connected");
    if !c.check(
        "C-paused",
        paused.is_ok() && none_connected,
        format!("{paused:?}; peers {carol_peers:?}"),
    ) {
        return Err("C-paused failed".into());
    }

    // ---- A: Approve(jo), signed by gov-mint, submitted by gov-submit ----
    let approve = http
        .view(alice)
        .ok_or_else(|| "alice answers no view".to_string())
        .and_then(|v| minted.approve_jo(&v));
    let approve_file = minted.dir.join("approve-jo.json");
    let chain = minted.chain_file();
    let first = approve.as_ref().map_err(Clone::clone).and_then(|_| {
        submit(
            &approve_file,
            &chain,
            &[alice.base.clone(), bob.base.clone(), jo.base.clone()],
            Duration::from_secs(60),
        )
    });
    let t_first_done = Instant::now();
    let acknowledged = first.as_ref().is_ok_and(|s| {
        s.code == Some(0)
            && [&alice.base, &bob.base, &jo.base]
                .iter()
                .all(|t| s.outcomes.get(*t).map(String::as_str) == Some("acknowledged"))
    });
    if !c.check(
        "A-acknowledged",
        acknowledged,
        format!(
            "approval {:?}; gov-submit to alice, bob, jo: {:?}",
            approve.as_ref().map(ohx),
            first.as_ref().map(|s| (s.code, s.outcomes.clone()))
        ),
    ) {
        return Err("A-acknowledged failed".into());
    }

    // ---- J1: JO-AFTER-APPROVE, once dt-jo is a Member ----
    let jo_member = wait_for(Duration::from_secs(15), || {
        http.view(jo).filter(|v| has_role(v, &kj, "Member"))
    });
    let j1 = match jo_member {
        Some(_) => http.write(jo, &f1, &js.put(JO_AFTER, 'k')),
        None => Err("jo's view never lists K_jo as Member".into()),
    };
    let t_after = now_ms();
    let j1_ok = c.check("J1-written", j1.is_ok(), format!("{j1:?}"));

    // ---- REL and AFTER at dt-alice and dt-bob ----
    let _ = wait_for(Duration::from_secs(40), || {
        [alice, bob]
            .iter()
            .all(|m| {
                let s = poller.snapshot(&m.name);
                s.first_early.is_some() && (!j1_ok || s.first_after.is_some())
            })
            .then_some(())
    });
    for m in [alice, bob] {
        let s = poller.snapshot(&m.name);
        let applied = s.first_jo_member;
        let rel = match (applied, s.first_early) {
            (Some(a), Some(e)) => e.saturating_sub(a) <= BUDGET_MS,
            _ => false,
        };
        c.check(
            &format!("REL-{}", m.name),
            rel,
            format!(
                "applied at {applied:?}, JO-EARLY first read at {:?} ({:?} ms)",
                s.first_early,
                applied.zip(s.first_early).map(|(a, e)| e as i64 - a as i64)
            ),
        );
        let after = j1_ok
            && match (applied, s.first_after) {
                (Some(a), Some(x)) => x.saturating_sub(a.max(t_after)) <= BUDGET_MS,
                _ => false,
            };
        c.check(
            &format!("AFTER-{}", m.name),
            after,
            format!(
                "checkpoint {:?}, JO-AFTER-APPROVE first read at {:?} ({:?} ms)",
                applied.map(|a| a.max(t_after)),
                s.first_after,
                applied
                    .zip(s.first_after)
                    .map(|(a, x)| x as i64 - a.max(t_after) as i64)
            ),
        );
    }

    // ---- C: dt-carol, still cut, has not applied and holds nothing of jo's ----
    let waited = t_first_done.elapsed();
    if waited < Duration::from_secs(5) {
        thread::sleep(Duration::from_secs(5) - waited);
    }
    let carol_view = http.view(carol);
    let carol_doc = http.state_text(carol, &f1).unwrap_or_default();
    c.check(
        "C-not-yet",
        carol_view
            .as_ref()
            .is_some_and(|v| !has_role(v, &kj, "Member"))
            && !carol_doc.contains(JO_EARLY)
            && !carol_doc.contains(JO_AFTER)
            && http.connected(carol).is_empty(),
        format!(
            "{} s after the first acknowledgements: carol lists jo Member {:?}, serves {carol_doc}",
            t_first_done.elapsed().as_secs(),
            carol_view.as_ref().map(|v| has_role(v, &kj, "Member"))
        ),
    );
    let second = submit(
        &approve_file,
        &chain,
        &[carol.base.clone()],
        Duration::from_secs(60),
    );
    let carol_ack = second.as_ref().is_ok_and(|s| {
        s.code == Some(0) && s.outcomes.get(&carol.base).map(String::as_str) == Some("acknowledged")
    });
    if !c.check(
        "C-acknowledged",
        carol_ack,
        format!(
            "gov-submit to carol: {:?}",
            second.as_ref().map(|s| (s.code, s.outcomes.clone()))
        ),
    ) {
        return Err("C-acknowledged failed".into());
    }
    let carol_applied = wait_for(Duration::from_secs(15), || {
        http.view(carol)
            .filter(|v| has_role(v, &kj, "Member"))
            .map(|_| now_ms())
    });
    let released = carol_applied.and_then(|applied| {
        wait_for(Duration::from_secs(10), || {
            let doc = http.state_text(carol, &f1)?;
            let at = now_ms();
            let peers = http.peers(carol);
            (doc.contains(JO_EARLY)).then_some((at, peers))
        })
        .map(|(at, peers)| (applied, at, peers))
    });
    c.check(
        "REL-carol-own",
        released.as_ref().is_some_and(|(a, at, peers)| {
            at.saturating_sub(*a) <= 10_000
                && !peers.is_empty()
                && peers.iter().all(|(_, s)| s != "Connected")
        }),
        format!(
            "carol applied at {carol_applied:?}; JO-EARLY read at {:?}, peers then {:?}",
            released.as_ref().map(|r| r.1),
            released.as_ref().map(|r| r.2.clone())
        ),
    );
    let resumed = http.resume_all(carol);
    let carol_after = carol_applied.and_then(|applied| {
        let checkpoint = applied.max(t_after);
        wait_for(
            Duration::from_millis((checkpoint + BUDGET_MS).saturating_sub(now_ms())),
            || doc_holds(&http, carol, &f1, JO_AFTER).then(now_ms),
        )
        .map(|at| (checkpoint, at))
    });
    c.check(
        "AFTER-carol",
        j1_ok && resumed.is_ok() && carol_after.is_some(),
        format!(
            "resume {resumed:?}; checkpoint and first read {carol_after:?}; carol serves {:?}",
            http.state(carol, &f1)
        ),
    );

    // ---- FINAL, X-held-end ----
    let want = expected_gov();
    let converged = wait_for(Duration::from_secs(30), || {
        nodes
            .iter()
            .all(|n| http.state(n, &f1).as_ref() == Some(&want))
            .then_some(())
    });
    // FINAL's instant: the end of the window the NEVER checks cover (R1).
    let t_final = now_ms();
    c.check(
        "FINAL",
        converged.is_some(),
        format!(
            "want {want}; {}",
            nodes
                .iter()
                .map(|n| format!(
                    "{} serves {}",
                    n.name,
                    http.state(n, &f1).unwrap_or(Value::Null)
                ))
                .collect::<Vec<_>>()
                .join("; ")
        ),
    );
    let held_end: Vec<(String, (u64, u64))> = members
        .iter()
        .map(|m| (m.name.clone(), held_detail(&http, m, &f1, &kx)))
        .collect();
    c.check(
        "X-held-end",
        held_end.iter().all(|(_, (ops, v))| *ops >= 1 && *v >= 1),
        format!("(held_ops, view held K_xavier): {held_end:?}"),
    );

    // ---- NEVER: the poller, over the whole run ----
    // It stops once every member has a read that started at or after FINAL.
    poller.stop_after(t_final, Duration::from_secs(5));
    for m in members {
        let s = poller.snapshot(&m.name);
        let (dense, floor) = density(&s, t_created, t_final);
        c.check(
            &format!("NEVER-X-{}", m.name),
            dense && s.x_reads == 0,
            format!(
                "{floor}; {} with X-WAS-HERE, first at {:?}",
                s.x_reads, s.first_x
            ),
        );
        c.check(
            &format!("NEVER-J-{}", m.name),
            dense && s.j_violations.is_empty(),
            format!(
                "{floor}; applied first read at {:?}; {} reads with jo's work before: {:?}",
                s.first_jo_member,
                s.j_violations.len(),
                s.j_violations.iter().take(3).collect::<Vec<_>>()
            ),
        );
    }

    // ---- Reports ----
    for n in nodes {
        c.report(
            &format!("retired-proxy-{}", n.name),
            format!(
                "{} answers 'will not serve a state transfer' (one per request for the empty default log; on a governed node each request is retired after 2 s and its 32-byte nonce kept: about {} bytes)",
                count_lines(n, "will not serve a state transfer"),
                32 * count_lines(n, "will not serve a state transfer")
            ),
        );
    }
    c.report(
        "http-trust",
        "every write of this run was an HTTP POST from the oracle, which holds no node key and sends no credential; each was issued and signed by the node it was posted to (the other members deliver only signed writes of admitted writers): any caller of a node's HTTP port writes as that node",
    );
    Ok(())
}

// =============================================================================
// UNGOV
// =============================================================================

const UNGOV: &[&str] = &[
    "U-UP",
    "U-joins",
    "U-X-alice",
    "U-X-bob",
    "U-X-carol",
    "U-J",
];

#[test]
fn dt14_ungoverned_five_nodes() {
    let mut c = Checks::new("UNGOV", UNGOV);
    let dir = scratch("ungov");
    let stopped = ungoverned(&mut c, &dir).err();
    c.finish(stopped);
}

fn ungoverned(c: &mut Checks, dir: &Path) -> Result<(), String> {
    let http = Http::new();
    let js = Json::new();
    let digest = json_digest();
    let rules = rules_dir(dir, false).to_string_lossy().to_string();
    let node_env = || vec![("METAMODEL_DIR".to_owned(), rules.clone())];
    let stranger_env = vec![(
        "DT14_F1_FILE".to_owned(),
        dir.join("f1.id").to_string_lossy().to_string(),
    )];
    let specs = vec![
        Spec::new("alice", ALICE, Program::ModelNode, node_env())
            .peers(&["bob", "carol", "jo", "xavier"]),
        Spec::new("bob", BOB, Program::ModelNode, node_env())
            .peers(&["alice", "carol", "jo", "xavier"]),
        Spec::new("carol", CAROL, Program::ModelNode, node_env())
            .peers(&["alice", "bob", "jo", "xavier"]),
        Spec::new("jo", JO, Program::ModelNode, node_env())
            .peers(&["alice", "bob", "carol", "xavier"]),
        Spec::new("xavier", XAVIER, Program::Stranger, stranger_env)
            .peers(&["alice", "bob", "carol", "jo"]),
    ];
    let procs = match launch(dir, specs) {
        Ok(p) => p,
        Err(e) => return Err(blocked(c, "U-UP", e)),
    };
    let (alice, bob, carol, jo, xavier) = (&procs[0], &procs[1], &procs[2], &procs[3], &procs[4]);
    let nodes = [alice, bob, carol, jo];
    if let Err(e) = await_health(&http, &[alice, bob, carol, jo, xavier]) {
        return Err(blocked(c, "U-UP", e));
    }
    let mesh: Vec<(&Proc, Vec<String>)> = nodes
        .iter()
        .map(|n| {
            (
                *n,
                nodes
                    .iter()
                    .filter(|o| o.id != n.id)
                    .map(|o| o.id.clone())
                    .collect(),
            )
        })
        .collect();
    if let Err(e) = await_mesh(&http, &mesh) {
        return Err(blocked(c, "U-UP", e));
    }
    let statuses: Vec<u16> = nodes.iter().map(|n| http.view_status(n)).collect();
    if !c.check(
        "U-UP",
        statuses.iter().all(|s| *s == 501),
        format!("GET /api/governance answers {statuses:?} (501: no plane)"),
    ) {
        return Err("U-UP failed".into());
    }

    let joins = (|| -> Result<String, String> {
        let f1 = http.register(alice, None, &digest)?;
        http.write(alice, &f1, &js.put("A0", 'a'))?;
        release_stranger(dir, &f1);
        for j in [bob, carol, jo] {
            http.register(j, Some(&f1), &digest)?;
        }
        await_keys(
            &http,
            &f1,
            &[(bob, "A0"), (carol, "A0"), (jo, "A0"), (xavier, "A0")],
            Duration::from_secs(30),
        )?;
        http.write(alice, &f1, &js.put("A1", 'a'))?;
        await_keys(
            &http,
            &f1,
            &[(bob, "A1"), (carol, "A1"), (jo, "A1"), (xavier, "A1")],
            Duration::from_secs(30),
        )?;
        Ok(f1)
    })();
    let f1 = match joins {
        Ok(f1) => f1,
        Err(e) => return Err(blocked(c, "U-joins", e)),
    };
    c.check(
        "U-joins",
        true,
        format!("F1 {f1}: A0 and A1 at bob, carol, jo and xavier's writer"),
    );

    let x0 = http.write(xavier, &f1, &js.put(X_MARK, 'x'));
    for m in [alice, bob, carol] {
        let seen = x0.is_ok()
            && wait_for(Duration::from_secs(15), || {
                http.state_text(m, &f1)
                    .filter(|t| t.contains(X_MARK))
                    .map(|_| ())
            })
            .is_some();
        c.check(
            &format!("U-X-{}", m.name),
            seen,
            format!(
                "xavier's write {x0:?}; {} serves {:?}",
                m.name,
                http.state(m, &f1)
            ),
        );
    }
    let j0 = http.write(jo, &f1, &js.put(JO_EARLY, 'j'));
    let seen = j0.is_ok()
        && await_keys(
            &http,
            &f1,
            &[(alice, JO_EARLY), (bob, JO_EARLY), (carol, JO_EARLY)],
            Duration::from_secs(15),
        )
        .is_ok();
    c.check("U-J", seen, format!("jo's write {j0:?}"));
    for n in nodes {
        c.report(
            &format!("retired-proxy-{}", n.name),
            format!(
                "{} answers 'will not serve a state transfer' (ungoverned: no retired nonce is kept)",
                count_lines(n, "will not serve a state transfer")
            ),
        );
    }
    Ok(())
}

// =============================================================================
// TRANSFER
// =============================================================================

const TRANSFER: &[&str] = &[
    "T-UP", "T-F1", "TI-0", "TI-1", "TI-2", "TI-3", "TI-4", "TB-1", "TB-2",
];

#[test]
fn dt14_transfer_cases() {
    let mut c = Checks::new("TRANSFER", TRANSFER);
    let dir = scratch("transfer");
    let stopped = transfer(&mut c, &dir).err();
    c.finish(stopped);
}

fn refused(metrics: &Option<Value>, reason: &str) -> u64 {
    metrics
        .as_ref()
        .and_then(|m| m["transfer_refused"][reason].as_u64())
        .unwrap_or(0)
}

fn transfer(c: &mut Checks, dir: &Path) -> Result<(), String> {
    let http = Http::new();
    let js = Json::new();
    let digest = json_digest();
    let other = bt_digest();
    let rules = rules_dir(dir, true).to_string_lossy().to_string();
    let minted = match mint_fixture(dir) {
        Ok(m) => m,
        Err(e) => return Err(blocked(c, "T-UP", format!("gov-mint: {e}"))),
    };
    let (ka, kb, kc, kj) = (k(ALICE), k(BOB), k(CAROL), k(JO));
    let node_env = |phrase: &str| {
        let mut env = minted.env(phrase);
        env.push(("METAMODEL_DIR".into(), rules.clone()));
        // NW.20 pin P-03 (vault spec/items/NW.20.md, section 4): the forger is a TCP peer answering StateRequest lines
        env.push(("MOIRAI_TRANSPORT".into(), "tcp".into()));
        env
    };
    // The forger stands, at dt-carol only, under dt-bob's id: an admitted
    // principal, so dt-carol asks it, and the asked donor when it answers.
    let forger = Forger::start();
    let specs = vec![
        Spec::new("alice", &ka, Program::ModelNode, node_env(ALICE)).peers(&["carol", "jo"]),
        Spec::new("carol", &kc, Program::ModelNode, node_env(CAROL))
            .peers(&["alice"])
            .extra(&kb, forger.port),
        Spec::new("jo", &kj, Program::ModelNode, node_env(JO)).peers(&["alice"]),
    ];
    let procs = match launch(dir, specs) {
        Ok(p) => p,
        Err(e) => return Err(blocked(c, "T-UP", e)),
    };
    let (alice, carol, jo) = (&procs[0], &procs[1], &procs[2]);
    let up = await_health(&http, &[alice, carol, jo]).and_then(|_| {
        await_mesh(
            &http,
            &[
                (alice, vec![kc.clone(), kj.clone()]),
                (carol, vec![ka.clone(), kb.clone()]),
                (jo, vec![ka.clone()]),
            ],
        )
    });
    let governed = [alice, carol, jo].iter().all(|n| {
        wait_for(Duration::from_secs(15), || http.view(n))
            .is_some_and(|v| v["session"] == json!(minted.session()))
    });
    if !c.check(
        "T-UP",
        up.is_ok() && governed && forger.connections.load(std::sync::atomic::Ordering::SeqCst) >= 1,
        format!("{up:?}; governed {governed}; carol dialled the forger as K_bob"),
    ) {
        return Err("T-UP failed".into());
    }
    let created = http
        .register(alice, None, &digest)
        .and_then(|f1| http.write(alice, &f1, &js.put("A0", 'a')).map(|_| f1));
    let f1 = match created {
        Ok(f1) => f1,
        Err(e) => return Err(blocked(c, "T-F1", e)),
    };
    c.check(
        "T-F1",
        doc_holds(&http, alice, &f1, "A0"),
        format!("F1 {f1}"),
    );
    forger.target(&f1);

    // ---- TI: an answer with no statement to the outstanding request ----
    let paused = http.pause(carol, &ka);
    let peers = http.peers(carol);
    let status = |id: &str| peers.iter().find(|(p, _)| p == id).map(|(_, s)| s.clone());
    if !c.check(
        "TI-0",
        paused.is_ok()
            && status(&ka).as_deref() == Some("Paused")
            && status(&kb).as_deref() == Some("Connected"),
        format!("{paused:?}; carol's peers {peers:?}"),
    ) {
        return Err("TI-0 failed".into());
    }
    let carol_join = http.register(carol, Some(&f1), &digest);
    let jo_join_at = Instant::now();
    let jo_join = http.register(jo, Some(&f1), &other);
    let asked = wait_for(Duration::from_secs(15), || {
        (forger.answered.load(std::sync::atomic::Ordering::SeqCst) >= 2).then_some(())
    });
    c.check(
        "TI-1",
        carol_join.is_ok() && asked.is_some(),
        format!(
            "carol's join {carol_join:?}; the forger read {} requests for F1 and answered {}",
            forger.requests.load(std::sync::atomic::Ordering::SeqCst),
            forger.answered.load(std::sync::atomic::Ordering::SeqCst)
        ),
    );
    // Let the last answer be read before the counters are.
    thread::sleep(Duration::from_millis(500));
    let m = http.metrics(carol, &f1);
    let table = m.as_ref().map(|m| m["transfer_refused"].clone());
    c.check(
        "TI-2",
        table.as_ref().is_some_and(Value::is_object)
            && refused(&m, "unsolicited") >= 1
            && refused(&m, "bad_signature") == 0,
        format!("carol's transfer_refused {table:?}"),
    );
    c.check(
        "TI-3",
        !doc_holds(&http, carol, &f1, "A0"),
        format!("carol serves {:?}", http.state(carol, &f1)),
    );
    let resumed = http.resume(carol, &ka);
    let adopted = wait_for(Duration::from_secs(30), || {
        let mine = http.state(carol, &f1)?;
        (holds(&mine, "A0") && Some(&mine) == http.state(alice, &f1).as_ref()).then_some(mine)
    });
    c.check(
        "TI-4",
        resumed.is_ok() && adopted.is_some(),
        format!(
            "resume {resumed:?}; carol serves {:?}, alice {:?}; transfer_refused {:?}",
            http.state(carol, &f1),
            http.state(alice, &f1),
            http.metrics(carol, &f1)
                .map(|m| m["transfer_refused"].clone())
        ),
    );

    // ---- TB: a join registered under other rules ----
    let mismatch = jo_join.is_ok()
        && wait_for(
            Duration::from_secs(20).saturating_sub(jo_join_at.elapsed()),
            || (refused(&http.metrics(jo, &f1), "rules_mismatch") >= 1).then_some(()),
        )
        .is_some();
    let first_read = http.state(jo, &f1);
    c.check(
        "TB-1",
        mismatch,
        format!(
            "jo's join under {other}: {jo_join:?}; transfer_refused {:?}",
            http.metrics(jo, &f1).map(|m| m["transfer_refused"].clone())
        ),
    );
    let waited = jo_join_at.elapsed();
    if waited < Duration::from_secs(12) {
        thread::sleep(Duration::from_secs(12) - waited);
    }
    let last_read = http.state(jo, &f1);
    c.check(
        "TB-2",
        jo_join.is_ok()
            && !first_read.as_ref().is_some_and(|d| holds(d, "A0"))
            && !last_read.as_ref().is_some_and(|d| holds(d, "A0")),
        format!(
            "jo serves {first_read:?} then, {} s after its join, {last_read:?}",
            jo_join_at.elapsed().as_secs()
        ),
    );
    Ok(())
}
