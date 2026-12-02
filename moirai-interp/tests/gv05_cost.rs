//! GV.05 part B (vault spec/items/GV.05.md, step S5 of plan D3; method L-E1 of
//! D2-lite-ablation-plan.md section 6): the receive cost at the adapter, MOIRAI_GOVERNANCE=lite
//! against off, through the composition model_node uses, governed(factory(), Some(genesis) or
//! None). One receive is one model op's body, as the sender's submit answered it, through the
//! receiver's apply_remote (admission plus replica.receive). Same binary, same op script; PAIRS
//! interleaved off/lite pairs (order alternating), idle and with LOAD_THREADS busy threads. The
//! registered bound (orchestrator, 2026-11-29T11:53:46+01:00): the median over pairs of
//! lite p50 / off p50 is at most 4.0, idle and under load. Writes its facts to GV05_COST_OUT.
//! Ignored: tests/gv05/gate.sh runs it, release build, quiet machine.

#[path = "../../adapters/interp/tests/nw31p/common.rs"]
mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use common::{LOG as M, json, open_op, put};
use moirai_governance::policy::{Credential, Role};
use moirai_governance::{GenesisCertificate, GovOp, Policy, Principal};
use moirai_netstack::{ReplicaFactory, ReplicaPort};
use moirai_netstack_governed::{governed, log_id};
use moirai_netstack_interp::factory;
use serde_json::{Value, json as j};

const PAIRS: usize = 9;
const OPS: usize = 2000;
const LOAD_THREADS: usize = 11;
const BOUND: f64 = 4.0;

#[derive(Clone, Copy, PartialEq, Debug)]
enum Arm {
    Off,
    Lite,
}

/// One block: a fresh sender a and receiver b; returns b's receive time per op (ns) and the
/// mean body bytes per op.
fn block(arm: Arm, ops: &[Value]) -> (Vec<u64>, f64) {
    let genesis = GenesisCertificate::create_unsigned(
        Principal::new("a").expect("a"),
        "gv05",
        Policy::default(),
    );
    let on = (arm == Arm::Lite).then(|| genesis.clone());
    let (mut fa, mut fb) = (governed(factory(), on.clone()), governed(factory(), on));
    let mut a = fa.open(M, "a", &["a".to_string()]);
    let mut b = fb.open(M, "b", &["b".to_string()]);
    // G stays open for the whole block, as model_node keeps it; b is admitted, as in the editor.
    let _g = (arm == Arm::Lite).then(|| {
        let g = log_id(&genesis.session_id());
        let (mut ga, mut gb) = (
            fa.open(g.as_str(), "a", &["a".to_string()]),
            fb.open(g.as_str(), "b", &["b".to_string()]),
        );
        let admit = GovOp::Approve {
            principal: Principal::new("b").expect("b"),
            role: Role::Admin,
            credential: Credential::Human,
        };
        let body = ga
            .submit(serde_json::to_value(admit).expect("a governance op"))
            .expect("set-up: a's G refused b's admission");
        gb.apply_remote("a", body)
            .expect("set-up: b's G refused a's admission");
        (ga, gb)
    });
    let open = a
        .submit(json(&open_op()))
        .expect("set-up: the Install is refused");
    b.apply_remote("a", open)
        .expect("set-up: b refused the Install");
    let (mut times, mut bytes) = (Vec::with_capacity(ops.len()), 0usize);
    for op in ops {
        let body = a.submit(op.clone()).expect("set-up: a refused its write");
        bytes += serde_json::to_vec(&body).expect("a body serializes").len();
        let t = Instant::now();
        b.apply_remote("a", body)
            .unwrap_or_else(|e| panic!("{arm:?}: b refused a's op: {e}"));
        times.push(t.elapsed().as_nanos() as u64);
    }
    let held = match b.read_state() {
        Value::Object(map) => map.len(),
        other => panic!("{arm:?}: b's state is not an object: {other}"),
    };
    assert_eq!(
        held,
        ops.len(),
        "{arm:?}: b delivered {held} of {} keys",
        ops.len()
    );
    (times, bytes as f64 / ops.len() as f64)
}

fn quantile(sorted: &[u64], q: f64) -> f64 {
    sorted[((sorted.len() - 1) as f64 * q).round() as usize] as f64 / 1000.0
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(f64::total_cmp);
    let n = v.len();
    if n % 2 == 1 {
        v[n / 2]
    } else {
        (v[n / 2 - 1] + v[n / 2]) / 2.0
    }
}

/// PAIRS interleaved pairs under one load; the facts of that load.
fn measure(load: &str, ops: &[Value]) -> Value {
    let stop = Arc::new(AtomicBool::new(false));
    let busy: Vec<_> = (0..if load == "load" { LOAD_THREADS } else { 0 })
        .map(|_| {
            let stop = stop.clone();
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    std::hint::spin_loop();
                }
            })
        })
        .collect();
    let (mut pairs, mut all) = (Vec::new(), [Vec::new(), Vec::new()]);
    let mut bytes = [0.0, 0.0];
    for i in 0..PAIRS {
        let order = if i % 2 == 0 {
            [Arm::Off, Arm::Lite]
        } else {
            [Arm::Lite, Arm::Off]
        };
        let mut p50 = [0.0, 0.0];
        for arm in order {
            let (mut t, b) = block(arm, ops);
            t.sort_unstable();
            let k = arm as usize;
            p50[k] = quantile(&t, 0.5);
            bytes[k] = b;
            all[k].extend(t);
        }
        let ratio = p50[1] / p50[0];
        println!(
            "GV05 COST {load} pair {i} off_p50_us {:.3} lite_p50_us {:.3} ratio {ratio:.3}",
            p50[0], p50[1]
        );
        pairs.push(j!({ "pair": i, "first": format!("{:?}", order[0]).to_lowercase(), "off_p50_us": p50[0], "lite_p50_us": p50[1], "ratio": ratio }));
    }
    stop.store(true, Ordering::Relaxed);
    busy.into_iter()
        .for_each(|t| t.join().expect("a busy thread"));
    for t in &mut all {
        t.sort_unstable();
    }
    let ratio = median(
        pairs
            .iter()
            .map(|p| p["ratio"].as_f64().expect("a ratio"))
            .collect(),
    );
    j!({
        "load": load, "busy_threads": if load == "load" { LOAD_THREADS } else { 0 },
        "pairs": pairs, "median_ratio": ratio, "bound": BOUND, "within_bound": ratio <= BOUND,
        "off": { "p50_us": quantile(&all[0], 0.5), "p99_us": quantile(&all[0], 0.99), "receives": all[0].len(), "body_bytes_per_op": bytes[0] },
        "lite": { "p50_us": quantile(&all[1], 0.5), "p99_us": quantile(&all[1], 0.99), "receives": all[1].len(), "body_bytes_per_op": bytes[1] },
        "envelope_bytes_per_op": bytes[1] - bytes[0],
    })
}

#[test]
#[ignore = "GV.05's cost run: tests/gv05/gate.sh, release build, quiet machine"]
fn gv05_lite_receive_cost_within_the_registered_bound() {
    let out = std::env::var("GV05_COST_OUT").expect("GV05_COST_OUT names the facts file");
    let ops: Vec<Value> = (0..OPS)
        .map(|i| json(&put(&format!("k{i:04}"), 'x')))
        .collect();
    let loads: Vec<Value> = ["idle", "load"].iter().map(|l| measure(l, &ops)).collect();
    let facts = j!({ "ops_per_block": OPS, "pairs": PAIRS, "bound": BOUND, "loads": loads });
    std::fs::write(&out, serde_json::to_string_pretty(&facts).expect("facts"))
        .expect("the facts file");
    for l in &loads {
        println!(
            "GV05 COST {} median_ratio {:.3} bound {BOUND}",
            l["load"], l["median_ratio"]
        );
        assert!(
            l["within_bound"] == true,
            "{}: lite/off median receive ratio {} is over {BOUND}",
            l["load"],
            l["median_ratio"]
        );
    }
}
