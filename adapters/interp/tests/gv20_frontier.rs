//! GV.20 oracle, the frontier half (vault spec/items/GV.20.md): on the interpreted adapter the
//! stable frontier never moves back behind a new member that has never written, governance off,
//! lite or signed, and nothing else about it changes while governance is off.
//!
//! The first two tests are the Detune line's
//! column_wise_min_incremental_holds_behind_a_silent_new_member and
//! dt164a2_tcsb_frontier_holds_behind_a_silent_new_member (moirai-protocol/tests/
//! dt164a2_ungoverned.rs at archive/detune-integration-d300ea1), driven through the port. Expected
//! frontiers are by hand: a column is the lowest value any member's row holds, and it never
//! goes down. Row arithmetic: an event's version becomes its writer's row.

#[path = "gv20/common.rs"]
mod common;

use common::*;
use moirai_interp::ModelLog;
use moirai_netstack::{Opaque, ReplicaFactory, ReplicaPort};
use moirai_netstack_interp::{InterpReplica, Model, factory, installed};
use moirai_protocol::broadcast::internalizer::{Interner, lock_interner};
use moirai_protocol::broadcast::message::{BatchMessage, EventMessage, SinceMessage};
use moirai_protocol::broadcast::tcsb::StateSnapshot;
use moirai_protocol::replica::{IsReplica, Replica, ReplicaId};
use moirai_state_json::QueryableLog;
use serde_json::{Value, to_value};

/// A governance-off replica with the table in force and nothing delivered.
fn open(id: &str, members: &[&str]) -> InterpReplica {
    let members: Vec<String> = members.iter().map(|m| m.to_string()).collect();
    installed(open_op()).open(LOG, id, &members)
}

/// Rounds `from` to `to`: a writes, b takes it and writes, a takes that. After round n, a's and b's
/// rows on a are both {a: n, b: n}, so a's frontier is {a: n, b: n}.
fn rounds(a: &mut impl ReplicaPort, b: &mut impl ReplicaPort, from: usize, to: usize) {
    let (ida, idb) = (a.replica_id().to_string(), b.replica_id().to_string());
    for n in from..=to {
        let op = submit(a, &format!("a{n}"));
        take(b, &ida, &op);
        let op = submit(b, &format!("b{n}"));
        take(a, &idb, &op);
    }
}

/// a learns of c, which has never written, from b's frame.
#[test]
fn gv20_frontier_holds_behind_a_silent_member_named_by_a_frame() {
    let mut a = open("a", &["a", "b"]);
    let mut b = open("b", &["b", "a"]);
    let c = open("c", &["c", "b"]);
    rounds(&mut a, &mut b, 1, 1);
    assert_eq!(frontier_of(&a), at(&[("a", 1), ("b", 1)]), "set-up");
    answer(&mut b, &c);
    let b2 = submit(&mut b, "b2");
    take(&mut a, "b", &b2);
    assert_eq!(
        frontier_of(&a),
        at(&[("a", 1), ("b", 1), ("c", 0)]),
        "a, after b's frame named c"
    );
}

/// a and b agree on four ops each, c asks a and stays silent while both write on: the frontier
/// stays at four on both, exactly. Then c adopts and writes, and the frontier moves on.
#[test]
fn gv20_frontier_holds_at_the_old_minimum_and_moves_on_once_the_member_writes() {
    let mut a = open("a", &["a", "b"]);
    let mut b = open("b", &["a", "b"]);
    rounds(&mut a, &mut b, 1, 4);
    assert_eq!(frontier_of(&a), at(&[("a", 4), ("b", 4)]), "set-up");
    assert_eq!(frontier_of(&b), at(&[("a", 4), ("b", 3)]), "set-up");
    let mut c = open("c", &["c"]);
    answer(&mut a, &c);
    let a5 = submit(&mut a, "a5");
    assert_eq!(
        frontier_of(&a),
        at(&[("a", 4), ("b", 4), ("c", 0)]),
        "a, after its own write"
    );
    take(&mut b, "a", &a5);
    assert_eq!(
        frontier_of(&b),
        at(&[("a", 4), ("b", 3), ("c", 0)]),
        "b, after a's write"
    );
    let b5 = submit(&mut b, "b5");
    take(&mut a, "b", &b5);
    assert_eq!(
        frontier_of(&a),
        at(&[("a", 4), ("b", 4), ("c", 0)]),
        "a, after b's write"
    );
    transfer(&mut c, &mut a);
    let c1 = submit(&mut c, "c1");
    take(&mut a, "c", &c1);
    assert_eq!(
        frontier_of(&a),
        at(&[("a", 5), ("b", 5), ("c", 0)]),
        "a, after c's first write"
    );
}

/// Two logs of one node share a member table: c asks on one log, and the other log's frontier,
/// whose frames never name c, holds too.
#[test]
fn gv20_frontier_holds_when_a_sibling_log_brought_the_member_in() {
    let members = ["a".to_string(), "b".to_string()];
    let (mut fa, mut fb) = (factory(), factory());
    let mut sibling = fa.open(OTHER, "a", &members);
    let mut a = fa.open(LOG, "a", &members);
    let mut b = fb.open(LOG, "b", &members);
    let op = install(&mut a);
    take(&mut b, "a", &op);
    let op = submit(&mut b, "b1");
    take(&mut a, "b", &op);
    assert_eq!(frontier_of(&a), at(&[("a", 1), ("b", 1)]), "set-up");
    let c = factory().open(OTHER, "c", &["c".to_string()]);
    answer(&mut sibling, &c);
    rounds(&mut a, &mut b, 2, 2);
    assert_eq!(frontier_of(&a), at(&[("a", 1), ("b", 1), ("c", 0)]));
}

/// j adopts a state whose frontier is {d: 4, e: 4} and knows x, which the donor has never heard of.
#[test]
fn gv20_frontier_holds_after_an_adopted_transfer() {
    let mut d = open("d", &["d", "e"]);
    let mut e = open("e", &["d", "e"]);
    rounds(&mut d, &mut e, 1, 4);
    let mut j = open("j", &["j", "x"]);
    transfer(&mut j, &mut d);
    let held = at(&[("d", 4), ("e", 4), ("j", 0), ("x", 0)]);
    assert_eq!(frontier_of(&j), held, "j, right after it adopted");
    let d5 = submit(&mut d, "d5");
    take(&mut e, "d", &d5);
    let e5 = submit(&mut e, "e5");
    take(&mut j, "d", &d5);
    assert_eq!(frontier_of(&j), held, "j, after d's write");
    take(&mut j, "e", &e5);
    assert_eq!(frontier_of(&j), held, "j, after e's write");
}

/// A writer alone keeps its ops: nothing is stable until a delivery says so, as before the fix, so
/// a newcomer is served all of them.
#[test]
fn gv20_a_lone_writer_still_serves_every_op_to_a_newcomer() {
    let mut a = factory().open(LOG, "a", &["a".to_string()]);
    install(&mut a);
    for k in ["a1", "a2", "a3"] {
        submit(&mut a, k);
    }
    assert_eq!(frontier_of(&a), at(&[("a", 0)]), "a, alone");
    assert_eq!(a.progress().retained, 4, "a's ops kept for replay");
    let mut c = factory().open(LOG, "c", &["c".to_string()]);
    let body = answer(&mut a, &c);
    assert_eq!(len(&body), 4, "a's answer to c");
    take(&mut c, "a", &body);
    assert_eq!(keys(&c), ["a1", "a2", "a3"]);
}

/// Governed logs with no member masked yet: a and b agree on four ops each, then c is admitted.
fn governed_pair(mode: Mode) -> (Peer, Peer, Vec<Opaque>) {
    let (mut a, mut b) = (peer(mode, "a"), peer(mode, "b"));
    let mut history = vec![admit(&mut a, "b")];
    g_take(&mut b, &history[0]);
    let open = install(&mut a.model);
    take(&mut b.model, &a.id, &open);
    let b1 = submit(&mut b.model, "b1");
    take(&mut a.model, &b.id, &b1);
    rounds(&mut a.model, &mut b.model, 2, 4);
    assert_eq!(
        a.frontier(),
        at(&[(&a.id, 4), (&b.id, 4)]),
        "set-up, {mode:?}"
    );
    for who in ["c", "j"] {
        let op = admit(&mut a, who);
        g_take(&mut b, &op);
        history.push(op);
    }
    (a, b, history)
}

#[test]
fn gv20_governed_frontier_holds_behind_an_admitted_silent_member() {
    for mode in MODES {
        let (mut a, mut b, _) = governed_pair(mode);
        let (was_a, was_b) = (a.frontier(), b.frontier());
        rounds(&mut a.model, &mut b.model, 5, 6);
        assert_eq!(a.frontier(), was_a, "a, {mode:?}");
        assert_eq!(b.frontier(), was_b, "b, {mode:?}");
        assert_eq!(a.frontier()[&a.id], 4, "a's own column, {mode:?}");
    }
}

#[test]
fn gv20_governed_frontier_holds_after_an_adopted_transfer() {
    for mode in MODES {
        let (mut a, mut b, history) = governed_pair(mode);
        let mut j = peer(mode, "j");
        for op in &history {
            g_take(&mut j, op);
        }
        transfer(&mut j.model, &mut a.model);
        let held = j.frontier();
        assert_eq!((held[&a.id], held[&b.id]), (4, 4), "set-up, {mode:?}");
        let a5 = submit(&mut a.model, "a5");
        take(&mut b.model, &a.id, &a5);
        let b5 = submit(&mut b.model, "b5");
        take(&mut j.model, &a.id, &a5);
        take(&mut j.model, &b.id, &b5);
        assert_eq!(j.frontier(), held, "j, {mode:?}");
    }
}

// The differential: 60 seeded schedules of sends, deliveries (some twice), pulls and adoptions on
// governance-off ports, beside the same schedule on plain moirai-protocol replicas, whose frontier
// has no floor. Every port frontier only moves forward, and up to the step where a plain replica's
// moves back, every read and every body equals the plain replica's.

const SCHEDULES: u64 = 60;
const STEPS: usize = 60;
/// Counted on the plain replicas alone when the schedules were written: schedules in which a
/// frontier moves back, adoptions compared, and replicas that ended compared with a stable op.
const COUNTED: (usize, usize, usize) = (13, 16, 110);

/// splitmix64: the schedules are a function of the seed alone.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        ((z ^ (z >> 31)) % n as u64) as usize
    }
}

fn plain(id: &str, members: &[String]) -> Model {
    let members: Vec<&str> = members.iter().map(String::as_str).collect();
    Replica::bootstrap_with_interner(ReplicaId::from(id), &members, Interner::new().into_shared())
}

/// The donor's state as JSON, adopted, as state_transfer and adopt_transfer do it.
fn plain_transfer(joiner: &mut Model, donor: &mut Model) {
    let log = to_value(donor.log()).expect("a log serializes");
    lock_interner(donor.tcsb().shared_interner()).intern(joiner.id());
    let snapshot = to_value(donor.snapshot()).expect("a snapshot serializes");
    let snapshot: StateSnapshot<_> = serde_json::from_value(snapshot).expect("a snapshot");
    let log: ModelLog = snapshot
        .resolver()
        .with_members(|| serde_json::from_value(log))
        .expect("a log");
    joiner.adopt(snapshot, log);
}

/// Everything a replica shows: members, frontier, counters, rows, what it would replay, its state.
fn shown(r: &Model) -> Value {
    let since = r.since();
    let mut snapshot = to_value(r.snapshot()).expect("a snapshot serializes");
    snapshot["outbox"]
        .as_array_mut()
        .expect("an outbox")
        .sort_by_key(Value::to_string);
    serde_json::json!({
        "since": to_value(since.since()).expect("a since serializes"),
        "members": to_value(since.resolver()).expect("a resolver serializes"),
        "stability": format!("{:?}", r.tcsb().stability()),
        "snapshot": snapshot,
        "state": ModelLog::query_state_json(r),
    })
}

fn stable(r: &Model) -> Frontier {
    r.tcsb().stability().stable_version.into_iter().collect()
}

/// A port body, decoded for a plain replica as the port decodes it.
fn decoded<T: serde::de::DeserializeOwned>(value: &Value) -> T {
    serde_json::from_value(value.clone()).expect("a body part decodes")
}

struct Outcome {
    retreated: bool,
    adopted: usize,
    stable: usize,
    failures: Vec<String>,
}

fn schedule(seed: u64) -> Outcome {
    let mut rng = Rng(seed);
    let n = 2 + rng.below(3);
    let names: Vec<String> = (0..n).map(|i| format!("r{i}")).collect();
    // Even seeds: every replica knows every member from the start. Odd seeds: each knows itself
    // and r0, and learns the rest from frames.
    let members = |i: usize| match seed % 2 {
        0 => names.clone(),
        _ if i == 0 => vec![names[0].clone()],
        _ => vec![names[i].clone(), names[0].clone()],
    };
    let mut ports: Vec<InterpReplica> = (0..n)
        .map(|i| factory().open(LOG, &names[i], &members(i)))
        .collect();
    let mut plains: Option<Vec<Model>> =
        Some((0..n).map(|i| plain(&names[i], &members(i))).collect());
    let mut fresh = vec![true; n];
    let mut in_flight: Vec<(usize, usize, Opaque)> = Vec::new();
    let mut out = Outcome {
        retreated: false,
        adopted: 0,
        stable: 0,
        failures: Vec::new(),
    };
    for step in 0..STEPS {
        let roll = rng.below(20);
        let mut adopted = false;
        let mut differs = Vec::new();
        let (i, what);
        let before: Vec<Frontier> = ports.iter().map(frontier_of).collect();
        let plain_before: Option<Vec<Frontier>> =
            plains.as_ref().map(|p| p.iter().map(stable).collect());
        if step == 0 || roll < 8 || (in_flight.is_empty() && roll < 15) {
            i = if step == 0 { 0 } else { rng.below(n) };
            what = format!("send {}", names[i]);
            let op = if step == 0 {
                open_op()
            } else {
                put(&format!("k{}", step % 7), 'x')
            };
            let body = ports[i].submit(json(&op));
            let message = plains.as_mut().map(|p| p[i].send(op));
            if let Some(message) = &message
                && message.is_ok() != body.is_ok()
            {
                differs.push("the write's answer".to_string());
            }
            if let Ok(body) = body {
                fresh[i] = false;
                let message = message.and_then(Result::ok);
                if let Some(message) = &message
                    && body["payload"]["Event"] != to_value(message.event()).expect("an event")
                {
                    differs.push("the event's bytes".to_string());
                }
                for j in (0..n).filter(|j| *j != i) {
                    in_flight.push((j, i, body.clone()));
                }
            }
        } else if roll < 15 {
            let k = rng.below(in_flight.len());
            let (to, from, body) = if rng.below(4) == 0 {
                in_flight[k].clone()
            } else {
                in_flight.swap_remove(k)
            };
            i = to;
            what = format!("deliver {} <- {}", names[i], names[from]);
            fresh[i] = false;
            take(&mut ports[i], &names[from], &body);
            if let Some(p) = &mut plains {
                p[i].receive(EventMessage::new(
                    decoded(&body["payload"]["Event"]),
                    decoded(&body["resolver"]),
                ));
            }
        } else {
            i = rng.below(n);
            let j = (i + 1 + rng.below(n - 1)) % n;
            if roll >= 17 && fresh[i] && !fresh[j] {
                what = format!("adopt {} <- {}", names[i], names[j]);
                adopted = true;
                fresh[i] = false;
                let [joiner, donor] = ports.get_disjoint_mut([i, j]).expect("two replicas");
                transfer(joiner, donor);
                if let Some(p) = &mut plains {
                    let [joiner, donor] = p.get_disjoint_mut([i, j]).expect("two replicas");
                    plain_transfer(joiner, donor);
                }
            } else {
                what = format!("pull {} <- {}", names[i], names[j]);
                let since = ports[i].frontier();
                let body = ports[j].ops_since(since.clone()).expect("an answer");
                fresh[i] &= len(&body) == 0;
                if let Some(p) = &mut plains {
                    let batch = p[j].pull(SinceMessage::new(
                        decoded(&since["payload"]["Since"]),
                        decoded(&since["resolver"]),
                    ));
                    if body["payload"]["Batch"] != to_value(batch.batch()).expect("a batch") {
                        differs.push("the answer's bytes".to_string());
                    }
                    p[i].receive_batch(BatchMessage::new(
                        decoded(&body["payload"]["Batch"]),
                        decoded(&body["resolver"]),
                    ));
                }
                take(&mut ports[i], &names[j], &body);
            }
        }
        let mut fail = |text: String| {
            out.failures
                .push(format!("schedule {seed} step {step} ({what}): {text}"));
        };
        for (k, was) in before.iter().enumerate() {
            if let Some(text) = moved_back(was, &frontier_of(&ports[k])) {
                fail(format!("on {}, {text}", names[k]));
            }
        }
        let Some(p) = &plains else { continue };
        let retreat = plain_before.is_some_and(|was| {
            was.iter()
                .zip(p)
                .any(|(was, now)| moved_back(was, &stable(now)).is_some())
        });
        if retreat {
            out.retreated = true;
            plains = None;
            continue;
        }
        out.adopted += usize::from(adopted);
        for k in 0..n {
            if shown(ports[k].model()) != shown(&p[k]) {
                differs.push(format!("what {} shows", names[k]));
            }
        }
        if !differs.is_empty() {
            fail(format!(
                "differs from the plain replicas: {}",
                differs.join(", ")
            ));
            plains = None;
        }
    }
    if let Some(p) = &plains {
        out.stable = p
            .iter()
            .filter(|r| r.tcsb().stability().stable_prefix > 0)
            .count();
    }
    out
}

#[test]
fn gv20_off_schedules_never_move_back_and_otherwise_equal_the_plain_replica() {
    let mut counted = (0, 0, 0);
    let mut failures = Vec::new();
    for seed in 0..SCHEDULES {
        let out = schedule(seed);
        counted.0 += usize::from(out.retreated);
        counted.1 += out.adopted;
        counted.2 += out.stable;
        failures.extend(out.failures);
    }
    assert!(
        failures.is_empty(),
        "{} failures, counted {counted:?}; the first: {:#?}",
        failures.len(),
        &failures[..failures.len().min(5)]
    );
    assert_eq!(counted, COUNTED, "what the schedules exercise");
}
