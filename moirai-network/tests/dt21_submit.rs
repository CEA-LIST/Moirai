//! DT.21 oracle, `gov-submit` alone (vault `spec/items/DT.21.md`; note 28
//! sections 4.5 and 4.6, U1). Each case runs the tool against a stub endpoint
//! on loopback whose behaviour is fixed per connection: dropped, held without
//! an answer, closed, or answered with a registered receipt. This is a test of
//! the tool, not a governance experiment. Delays are measured from a failed
//! attempt's completion to the next attempt's start; loopback timings are a
//! resource check.
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-network --test dt21_submit -- --test-threads=1 --nocapture
//! ```

mod dt21_common;

use std::{
    net::{Shutdown, TcpListener},
    path::PathBuf,
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

use dt21_common::*;
use moirai_governance::{Role, SignedGovOp};
use serde_json::{json, Value};

/// The operation every case submits, and a chain holding its predecessor.
fn files(name: &str) -> (PathBuf, PathBuf, SignedGovOp, SignedGovOp) {
    let dir = scratch(name);
    let f = detune_fixture();
    let x = sign(invite(XAVIER, Role::Member), &[f.head()], ADMIN);
    let op = sign(approve(JO, Role::Member), &[*x.hash()], ADMIN);
    let op_file = dir.join("op.json");
    let chain_file = dir.join("chain.json");
    write_json(&op_file, &json!(op));
    let mut chain = f.all();
    chain.push(x.clone());
    write_json(&chain_file, &json!(chain));
    (op_file, chain_file, op, x)
}

fn authorized() -> Value {
    answer("inserted", "authorized", principal_effect(JO, "Member"))
}

fn summary(attempts: &[Value]) -> String {
    attempts
        .iter()
        .map(|a| {
            format!(
                "{}[{}..{}]",
                a["result"].as_str().unwrap_or("?"),
                a["start_ms"],
                a["end_ms"]
            )
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// U1: dropped four times, then a closed port, then an endpoint that answers
/// with an authorized receipt.
#[test]
fn dt21_submit_u1_retry_schedule() {
    let mut c = Checks::new("U1");
    let (op, chain, _, _) = files("u1");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap_or_else(|e| harness_error("u1", e));
    let port = listener.local_addr().expect("bound").port();
    let url = format!("http://127.0.0.1:{port}");
    let reopened: Arc<Mutex<Option<Stub>>> = Arc::new(Mutex::new(None));
    let r = Arc::clone(&reopened);
    // Drop four connections, close the port, reopen it 10 s later answering.
    thread::spawn(move || {
        let mut dropped = 0;
        for stream in listener.incoming() {
            if let Ok(stream) = stream {
                let _ = stream.shutdown(Shutdown::Both);
                dropped += 1;
            }
            if dropped == 4 {
                break;
            }
        }
        drop(listener);
        thread::sleep(Duration::from_secs(10));
        let again = TcpListener::bind(("127.0.0.1", port))
            .unwrap_or_else(|e| harness_error("u1 reopen", e));
        *r.lock().expect("stub") = Some(Stub::on(again, |_, _| Behaviour::Answer(authorized())));
    });
    let ids = [
        "U1-1-acknowledged",
        "U1-2-seven-attempts",
        "U1-3-results",
        "U1-4-delays",
        "U1-5-start-and-completion",
        "U1-6-done-line",
    ];
    let mut s = match Submit::start(&op, Some(&chain), std::slice::from_ref(&url)) {
        Ok(s) => s,
        Err(e) => {
            c.fail_all(&ids, &format!("gov-submit: {e}"));
            c.finish();
            return;
        }
    };
    let code = s.exit(Duration::from_secs(45));
    let done = s.done(&url).unwrap_or(Value::Null);
    let attempts = s.attempts(&url);
    c.report("U1-attempts", summary(&attempts));
    c.check(
        "U1-1-acknowledged",
        code == Some(0) && done["outcome"] == json!("acknowledged"),
        format!("exit {code:?}, done {done}"),
    );
    c.check(
        "U1-2-seven-attempts",
        attempts.len() == 7,
        format!("{} attempts", attempts.len()),
    );
    c.check(
        "U1-3-results",
        attempts.len() == 7
            && attempts[..6].iter().all(|a| a["result"] == json!("error"))
            && attempts[6]["result"] == json!("answer")
            && attempts[6]["receipt"] == json!("inserted")
            && attempts[6]["authority"] == json!("authorized"),
        summary(&attempts),
    );
    let delays = retry_delays(&attempts);
    c.check(
        "U1-4-delays",
        delays.len() == 6 && delays_ok(&delays),
        format!("delays {delays:?} ms against 500 1000 2000 4000 4000 4000 (-{DELAY_EARLY_MS} +{DELAY_LATE_MS})"),
    );
    c.check(
        "U1-5-start-and-completion",
        !attempts.is_empty()
            && attempts.iter().all(|a| {
                a["start_ms"]
                    .as_u64()
                    .zip(a["end_ms"].as_u64())
                    .is_some_and(|(s, e)| s <= e)
            }),
        "every attempt line carries its start and its completion",
    );
    c.check(
        "U1-6-done-line",
        done["attempts"] == json!(attempts.len())
            && attempts
                .first()
                .is_some_and(|a| done["first_attempt_ms"] == a["start_ms"])
            && attempts.last().is_some_and(|a| {
                done["done_ms"].as_u64() >= a["end_ms"].as_u64() && done["done_ms"].is_u64()
            }),
        format!("{done}"),
    );
    drop(reopened);
    c.finish();
}

/// U1t: two attempts held without an answer, then an authorized receipt.
#[test]
fn dt21_submit_u1t_timeout() {
    let mut c = Checks::new("U1T");
    let (op, chain, _, _) = files("u1t");
    let stub = Stub::start(|n, _| {
        if n < 2 {
            Behaviour::Hold
        } else {
            Behaviour::Answer(authorized())
        }
    });
    let url = stub.url();
    let ids = ["U1t-1-acknowledged", "U1t-2-timeouts", "U1t-3-delays"];
    let mut s = match Submit::start(&op, Some(&chain), std::slice::from_ref(&url)) {
        Ok(s) => s,
        Err(e) => {
            c.fail_all(&ids, &format!("gov-submit: {e}"));
            c.finish();
            return;
        }
    };
    let code = s.exit(Duration::from_secs(30));
    let attempts = s.attempts(&url);
    c.report("U1t-attempts", summary(&attempts));
    c.check(
        "U1t-1-acknowledged",
        code == Some(0)
            && s.done(&url)
                .is_some_and(|d| d["outcome"] == json!("acknowledged"))
            && attempts.len() == 3,
        format!("exit {code:?}, {} attempts", attempts.len()),
    );
    let durations: Vec<i64> = attempts
        .iter()
        .take(2)
        .map(|a| a["end_ms"].as_i64().unwrap_or(0) - a["start_ms"].as_i64().unwrap_or(0))
        .collect();
    c.check(
        "U1t-2-timeouts",
        attempts.len() >= 2
            && attempts[..2]
                .iter()
                .all(|a| a["result"] == json!("timeout"))
            && durations.iter().all(|d| (1900..=2600).contains(d)),
        format!("durations {durations:?} ms against 2000"),
    );
    let delays = retry_delays(&attempts);
    c.check(
        "U1t-3-delays",
        delays.len() == 2 && delays_ok(&delays),
        format!("delays {delays:?} ms against 500 1000"),
    );
    c.finish();
}

/// One answer, one attempt: the outcome, the exit code, and no retry.
fn one_answer(c: &mut Checks, id: &str, answer: Value, outcome: &str, exit_zero: bool) {
    let (op, chain, _, _) = files(id);
    let reply = answer.clone();
    let stub = Stub::start(move |_, _| Behaviour::Answer(reply.clone()));
    let url = stub.url();
    match Submit::start(&op, Some(&chain), std::slice::from_ref(&url)) {
        Ok(mut s) => {
            let code = s.exit(Duration::from_secs(15));
            thread::sleep(Duration::from_secs(5));
            let done = s.done(&url).unwrap_or(Value::Null);
            let attempts = s.attempts(&url).len();
            c.check(
                id,
                code.is_some_and(|c| (c == 0) == exit_zero)
                    && done["outcome"] == json!(outcome)
                    && attempts == 1
                    && stub.count() == 1,
                format!(
                    "answer {answer}: exit {code:?}, done {done}, {attempts} attempts, {} connections",
                    stub.count()
                ),
            );
        }
        Err(e) => {
            c.check(id, false, format!("gov-submit: {e}"));
        }
    }
}

/// U1n, U1r, U1a: an already-present receipt with insufficient authority is a
/// failure, a refusal is a failure, an already-present authorized receipt is an
/// acknowledgement; none is retried.
#[test]
fn dt21_submit_answers() {
    let mut c = Checks::new("ANSWERS");
    one_answer(
        &mut c,
        "U1n-already-present-insufficient-fails",
        answer(
            "already_present",
            "insufficient",
            principal_effect(JO, "invited"),
        ),
        "failed",
        false,
    );
    one_answer(
        &mut c,
        "U1r-refused-fails",
        json!({"receipt": "refused", "reason": "insufficient_authority",
            "authority": "insufficient", "effect": principal_effect(JO, "invited")}),
        "failed",
        false,
    );
    one_answer(
        &mut c,
        "U1a-already-present-authorized-acknowledged",
        answer(
            "already_present",
            "authorized",
            principal_effect(JO, "Member"),
        ),
        "acknowledged",
        true,
    );
    c.finish();
}

/// U1p: parked with a missing parent; the tool posts the parent from the
/// chain, then the operation again.
#[test]
fn dt21_submit_u1p_parked() {
    let mut c = Checks::new("U1P");
    let (op_file, chain, op, x) = files("u1p");
    let missing = ohx(&x);
    let stub = Stub::start(move |n, _| {
        if n == 0 {
            Behaviour::Answer(json!({"receipt": "parked", "missing": [missing.clone()],
                "authority": "undetermined"}))
        } else {
            Behaviour::Answer(authorized())
        }
    });
    let url = stub.url();
    match Submit::start(&op_file, Some(&chain), std::slice::from_ref(&url)) {
        Ok(mut s) => {
            let code = s.exit(Duration::from_secs(20));
            let done = s.done(&url).unwrap_or(Value::Null);
            c.check(
                "U1p-1-acknowledged",
                code == Some(0) && done["outcome"] == json!("acknowledged"),
                format!("exit {code:?}, done {done}"),
            );
            let posted = stub.posted();
            c.check(
                "U1p-2-parent-then-again",
                posted == vec![ohx(&op), ohx(&x), ohx(&op)],
                format!("posted {posted:?}; op {}, parent {}", ohx(&op), ohx(&x)),
            );
        }
        Err(e) => {
            c.fail_all(
                &["U1p-1-acknowledged", "U1p-2-parent-then-again"],
                &format!("gov-submit: {e}"),
            );
        }
    }
    c.finish();
}

/// U1i: a target counts as acknowledged only on its own answer; no give-up.
#[test]
fn dt21_submit_u1i_each_target_its_own() {
    let mut c = Checks::new("U1I");
    let (op, chain, _, _) = files("u1i");
    let good = Stub::start(|_, _| Behaviour::Answer(authorized()));
    let silent = Stub::start(|_, _| Behaviour::Drop);
    let targets = vec![good.url(), silent.url()];
    match Submit::start(&op, Some(&chain), &targets) {
        Ok(mut s) => {
            let start = Instant::now();
            let acked = s.await_done(&good.url(), Duration::from_secs(8));
            thread::sleep(Duration::from_secs(10).saturating_sub(start.elapsed()));
            let running = s.running();
            c.check(
                "U1i-1-own-answer",
                acked.is_some_and(|d| d["outcome"] == json!("acknowledged"))
                    && s.done(&silent.url()).is_none(),
                format!(
                    "good {:?}, silent {:?}",
                    s.done(&good.url()),
                    s.done(&silent.url())
                ),
            );
            c.check(
                "U1i-2-no-give-up",
                running && silent.count() >= 4,
                format!(
                    "running after 10 s: {running}; {} attempts on the silent target",
                    silent.count()
                ),
            );
        }
        Err(e) => {
            c.fail_all(
                &["U1i-1-own-answer", "U1i-2-no-give-up"],
                &format!("gov-submit: {e}"),
            );
        }
    }
    c.finish();
}
