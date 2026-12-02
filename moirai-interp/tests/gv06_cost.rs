//! GV.06 part (g) (vault spec/items/GV.06.md, step S6 of plan D3; GV.05's method, L-E1 of
//! D2-lite-ablation-plan.md section 6): the receive cost at the adapter, MOIRAI_GOVERNANCE=signed
//! against off, on the gov-crypto build, through the compositions model_node uses,
//! signed(factory(), genesis, keypair) and governed(factory(), None). A fact, with no bound
//! (orchestrator, 2026-11-29T19:51:24+01:00). Two shapes: unbatched (one op per receive, the
//! sender's submit body) and batch 8 (eight ops per receive, one batch through the node's sync
//! path, so the receiver verifies eight signatures as one batch). Same binary, same op script, the
//! same replica ids in both arms; PAIRS interleaved off/signed pairs per shape (order
//! alternating), idle and with LOAD_THREADS busy threads. Per pair, signed p50 / off p50 of the
//! receive time per op; the fact is the median over pairs. Writes its facts to GV06_COST_OUT.
//! Ignored: tests/gv06/gate.sh runs it, release build, quiet machine.
#![cfg(feature = "gov-crypto")]

#[path = "../../adapters/interp/tests/nw31p/common.rs"]
mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use common::{LOG as M, json, open_op, put};
use moirai_governance::policy::{Credential, Role};
use moirai_governance::{GenesisCertificate, GovOp, Policy, ReplicaKeypair};
use moirai_netstack::{LogId, ReplicaFactory, ReplicaPort};
use moirai_netstack_governed::{governed, log_id, signed};
use moirai_netstack_interp::factory;
use serde_json::{Value, json as j};

const PAIRS: usize = 9;
const OPS: usize = 2000;
const SHAPES: [usize; 2] = [1, 8];
const LOAD_THREADS: usize = 11;

#[derive(Clone, Copy, PartialEq, Debug)]
enum Arm {
    Off,
    Signed,
}

/// Deterministic test seeds, never a real key.
fn key(who: &str) -> ReplicaKeypair {
    ReplicaKeypair::from_phrase(&format!("gv06-{who}"))
}

/// One block: a fresh sender a and receiver b; b's receive time per op (ns), one sample per
/// receive, and the mean body bytes per op. `batch` ops per receive.
fn block(arm: Arm, ops: &[Value], batch: usize) -> (Vec<u64>, f64) {
    let (ka, kb) = (key("a"), key("b"));
    let (ia, ib, pb) = (
        ka.public().display_id(),
        kb.public().display_id(),
        kb.public(),
    );
    let genesis = GenesisCertificate::create(&ka, "gv06", Policy::default());
    let (mut fa, mut fb) = match arm {
        Arm::Off => (governed(factory(), None), governed(factory(), None)),
        Arm::Signed => (
            signed(factory(), genesis.clone(), ka),
            signed(factory(), genesis.clone(), kb),
        ),
    };
    let mut a = fa.open(M, &ia, &[ia.clone()]);
    let mut b = fb.open(M, &ib, &[ib.clone()]);
    // G stays open for the whole block, as model_node keeps it; b is admitted, as in GV.05.
    let _g = (arm == Arm::Signed).then(|| {
        let g = log_id(&genesis.session_id());
        let (mut ga, mut gb) = (
            fa.open(g.as_str(), &ia, &[ia.clone()]),
            fb.open(g.as_str(), &ib, &[ib.clone()]),
        );
        let admit = GovOp::Approve {
            principal: pb,
            role: Role::Admin,
            credential: Credential::Human,
        };
        let body = ga
            .submit(serde_json::to_value(admit).expect("a governance op"))
            .expect("set-up: a's G refused b's admission");
        gb.apply_remote(&ia, body)
            .expect("set-up: b's G refused a's admission");
        (ga, gb)
    });
    let open = a
        .submit(json(&open_op()))
        .expect("set-up: the Install is refused");
    b.apply_remote(&ia, open)
        .expect("set-up: b refused the Install");
    let log = LogId::parse(M).expect("a log id");
    let (mut times, mut bytes) = (Vec::with_capacity(ops.len()), 0usize);
    for chunk in ops.chunks(batch) {
        let mut body = Value::Null;
        for op in chunk {
            body = a.submit(op.clone()).expect("set-up: a refused its write");
        }
        if batch > 1 {
            let since = b.sync_body(&log);
            let frontier = a.frontier_in(&since);
            let lacking = a
                .ops_since(frontier)
                .unwrap_or_else(|e| panic!("{arm:?}: a did not answer b's sync: {e}"));
            body = a.batch_body(&log, &[lacking]);
        }
        bytes += serde_json::to_vec(&body).expect("a body serializes").len();
        let t = Instant::now();
        b.apply_remote(&ia, body)
            .unwrap_or_else(|e| panic!("{arm:?}: b refused a's ops: {e}"));
        times.push(t.elapsed().as_nanos() as u64 / chunk.len() as u64);
    }
    let held = match b.read_state() {
        Value::Object(map) => map.len(),
        other => panic!("{arm:?}: b's state is not an object: {other}"),
    };
    assert_eq!(
        held,
        ops.len(),
        "{arm:?} batch {batch}: b delivered {held} of {} keys",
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

/// PAIRS interleaved pairs of one shape under the current load; that shape's facts.
fn shape(load: &str, ops: &[Value], batch: usize) -> Value {
    let (mut pairs, mut all) = (Vec::new(), [Vec::new(), Vec::new()]);
    let mut bytes = [0.0, 0.0];
    for i in 0..PAIRS {
        let order = if i % 2 == 0 {
            [Arm::Off, Arm::Signed]
        } else {
            [Arm::Signed, Arm::Off]
        };
        let mut p50 = [0.0, 0.0];
        for arm in order {
            let (mut t, b) = block(arm, ops, batch);
            t.sort_unstable();
            let k = arm as usize;
            p50[k] = quantile(&t, 0.5);
            bytes[k] = b;
            all[k].extend(t);
        }
        let ratio = p50[1] / p50[0];
        println!(
            "GV06 COST {load} batch {batch} pair {i} off_p50_us {:.3} signed_p50_us {:.3} ratio {ratio:.3}",
            p50[0], p50[1]
        );
        pairs.push(j!({ "pair": i, "first": format!("{:?}", order[0]).to_lowercase(), "off_p50_us": p50[0], "signed_p50_us": p50[1], "ratio": ratio }));
    }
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
        "batch": batch, "pairs": pairs, "median_ratio": ratio,
        "off": { "p50_us": quantile(&all[0], 0.5), "p99_us": quantile(&all[0], 0.99), "receives": all[0].len(), "body_bytes_per_op": bytes[0] },
        "signed": { "p50_us": quantile(&all[1], 0.5), "p99_us": quantile(&all[1], 0.99), "receives": all[1].len(), "body_bytes_per_op": bytes[1] },
        "envelope_bytes_per_op": bytes[1] - bytes[0],
    })
}

/// Both shapes under one load.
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
    let shapes: Vec<Value> = SHAPES.iter().map(|&b| shape(load, ops, b)).collect();
    stop.store(true, Ordering::Relaxed);
    busy.into_iter()
        .for_each(|t| t.join().expect("a busy thread"));
    j!({ "load": load, "busy_threads": if load == "load" { LOAD_THREADS } else { 0 }, "shapes": shapes })
}

#[test]
#[ignore = "GV.06's cost run: tests/gv06/gate.sh, release build, quiet machine"]
fn gv06_signed_receive_cost_is_recorded() {
    let out = std::env::var("GV06_COST_OUT").expect("GV06_COST_OUT names the facts file");
    let ops: Vec<Value> = (0..OPS)
        .map(|i| json(&put(&format!("k{i:04}"), 'x')))
        .collect();
    let loads: Vec<Value> = ["idle", "load"].iter().map(|l| measure(l, &ops)).collect();
    let facts = j!({ "ops_per_block": OPS, "pairs": PAIRS, "shapes": SHAPES, "bound": null, "loads": loads });
    std::fs::write(&out, serde_json::to_string_pretty(&facts).expect("facts"))
        .expect("the facts file");
    for l in &loads {
        for s in l["shapes"].as_array().expect("shapes") {
            let ratio = s["median_ratio"].as_f64().expect("a median ratio");
            println!(
                "GV06 COST {} batch {} median_ratio {ratio:.3}",
                l["load"], s["batch"]
            );
            assert!(
                ratio.is_finite() && ratio > 0.0,
                "{}: no ratio measured",
                l["load"]
            );
        }
    }
}
