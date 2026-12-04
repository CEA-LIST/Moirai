//! ST.25 oracle (vault spec/items/ST.25.md): a replica of the interpreted adapter that drops a remote
//! operation counts the loss per author and cause, logs the first one, and shows the counts.
//! InterpReplica::lost_ops answers {"total", "authors": {<id>: {"stale", "seq_taken"}}, "others"}:
//! total is every loss since start, others the losses of authors past the MAX_AUTHORS named ones.
//! Expected counts are by hand, but in the schedules, where the Tcsb itself says what it took.

#[path = "gv20/common.rs"]
mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::process::Command;

use common::*;
use moirai_interp::ModelOp;
use moirai_netstack::{LogId, Opaque, ReplicaFactory, ReplicaPort};
use moirai_netstack_interp::{InterpReplica, installed};
use moirai_protocol::broadcast::internalizer::Resolver;
use moirai_protocol::event::Event;
use serde_json::Value;

const MAX_AUTHORS: usize = 256;

/// Stands in while InterpReplica has no lost_ops of its own, which a call prefers: the tests then
/// run and fail on what it answers.
#[allow(dead_code)]
trait NoCounts {
    fn lost_ops(&self) -> Value {
        Value::Null
    }
}
impl NoCounts for InterpReplica {}

/// A governance-off replica with the table in force and nothing delivered.
fn open(id: &str, members: &[&str]) -> InterpReplica {
    let members: Vec<String> = members.iter().map(|m| m.to_string()).collect();
    installed(open_op()).open(LOG, id, &members)
}

/// What "lost" must answer when these are all the losses: (author, stale, seq_taken).
fn counts(rows: &[(&str, u64, u64)]) -> Value {
    let mut authors = serde_json::Map::new();
    for (id, stale, taken) in rows {
        authors.insert(
            id.to_string(),
            serde_json::json!({ "stale": stale, "seq_taken": taken }),
        );
    }
    let total: u64 = rows.iter().map(|(_, s, t)| s + t).sum();
    serde_json::json!({ "total": total, "authors": authors, "others": 0 })
}

/// The stderr lines of test "name" run alone in a child process as "scenario".
fn logged(name: &str, scenario: fn()) -> Vec<String> {
    if std::env::var("ST25_CHILD").is_ok_and(|child| child == name) {
        scenario();
        std::process::exit(0);
    }
    let out = Command::new(std::env::current_exe().expect("this test binary"))
        .args([name, "--exact", "--nocapture", "--test-threads=1"])
        .env("ST25_CHILD", name)
        .output()
        .expect("the child runs");
    let text = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(out.status.success(), "set-up: the child failed: {text}");
    text.lines().map(str::to_string).collect()
}

fn with<'a>(lines: &'a [String], words: &[&str]) -> Vec<&'a String> {
    let has = |line: &&String| words.iter().all(|word| line.contains(word));
    lines.iter().filter(has).collect()
}

// ------------------------------------------------------------------ governance off

/// Schedule S1 of the NW.43 review: a and b fold a1 and b1; c, which has heard nobody, wrote first.
/// b2 is b's next write, which a has not taken.
struct S1 {
    a: InterpReplica,
    b: InterpReplica,
    c: InterpReplica,
    c1: Opaque,
    b2: Opaque,
}

fn s1() -> S1 {
    let (mut a, mut b) = (open("a", &["a", "b"]), open("b", &["a", "b"]));
    let mut c = open("c", &["a", "b", "c"]);
    let c1 = submit(&mut c, "c1");
    let a1 = submit(&mut a, "a1");
    take(&mut b, "a", &a1);
    let b1 = submit(&mut b, "b1");
    take(&mut a, "b", &b1);
    let b2 = submit(&mut b, "b2");
    assert_eq!(frontier_of(&a), at(&[("a", 1), ("b", 1)]), "set-up");
    S1 { a, b, c, c1, b2 }
}

#[test]
fn st25_off_s1_the_first_write_of_a_newcomer_is_counted() {
    let S1 {
        mut a, mut b, c1, ..
    } = s1();
    assert_eq!(a.lost_ops(), counts(&[]), "nothing lost yet");
    take(&mut a, "c", &c1);
    assert_eq!(keys(&a), ["a1", "b1"], "set-up: a dropped it");
    assert_eq!(a.lost_ops(), counts(&[("c", 1, 0)]));
    take(&mut b, "c", &c1);
    assert_eq!(b.lost_ops(), counts(&[("c", 1, 0)]), "the same at b");
}

#[test]
fn st25_off_a_resent_copy_counts_once() {
    let S1 {
        mut a, mut c, c1, ..
    } = s1();
    let body = answer(&mut c, &a);
    assert_eq!(len(&body), 1, "set-up: c's answer carries c1");
    for _ in 0..3 {
        take(&mut a, "c", &c1);
        take(&mut a, "b", &c1);
        take(&mut a, "c", &body);
    }
    assert_eq!(a.lost_ops(), counts(&[("c", 1, 0)]));
    let c2 = submit(&mut c, "c2");
    take(&mut a, "c", &c2);
    assert_eq!(a.lost_ops(), counts(&[("c", 2, 0)]), "c2 is another loss");
}

/// b2 and b3 wait at c, which has not heard what they follow, so c's answer carries them beside c1.
#[test]
fn st25_off_a_stale_op_in_a_batch_is_counted_beside_good_ones() {
    for by in 0..3 {
        let S1 {
            mut a,
            mut b,
            mut c,
            b2,
            ..
        } = s1();
        let b3 = submit(&mut b, "b3");
        take(&mut c, "b", &b2);
        take(&mut c, "b", &b3);
        let body = answer(&mut c, &a);
        assert_eq!(len(&body), 3, "set-up");
        take(&mut a, "c", &rotated(&body, by));
        assert_eq!(keys(&a), ["a1", "b1", "b2", "b3"], "rotated by {by}");
        assert_eq!(a.lost_ops(), counts(&[("c", 1, 0)]), "rotated by {by}");
    }
}

/// Two losses of c, one of d and no more: one line each for c and d, with the log, the author, the
/// cause and the number; a resent copy logs nothing.
#[test]
fn st25_off_the_first_loss_per_author_is_logged() {
    let lines = logged("st25_off_the_first_loss_per_author_is_logged", || {
        let S1 {
            mut a, mut c, c1, ..
        } = s1();
        let c2 = submit(&mut c, "c2");
        let mut d = open("dora", &["dora"]);
        let d1 = submit(&mut d, "d1");
        for body in [&c1, &c1, &c2, &d1, &d1] {
            take(&mut a, "c", body);
        }
        // Another c under number 1, dropped for the same cause.
        let mut other = open("c", &["c"]);
        take(&mut a, "c", &submit(&mut other, "c1x"));
    });
    let stale = with(&lines, &[LOG, "stale"]);
    assert_eq!(stale.len(), 2, "{lines:?}");
    assert!(stale[0].contains("c's op 1"), "{stale:?}");
    assert!(stale[1].contains("dora's op 1"), "{stale:?}");
}

/// c's first write, taken by a and not folded, and the writes another c makes under its number.
fn taken() -> (InterpReplica, Opaque, Vec<Opaque>) {
    let mut a = open("a", &["a", "b", "c"]);
    let c1 = submit(&mut open("c", &["a", "b", "c"]), "c1");
    take(&mut a, "c", &c1);
    let others = ["c1x", "c1y"].map(|key| submit(&mut open("c", &["a", "b", "c"]), key));
    (a, c1, others.to_vec())
}

#[test]
fn st25_off_another_op_under_a_held_number_is_counted_and_a_repeat_is_not() {
    let (mut a, c1, others) = taken();
    take(&mut a, "c", &c1);
    take(&mut a, "b", &c1);
    assert_eq!(a.lost_ops(), counts(&[]), "repeats of the held one");
    for _ in 0..2 {
        take(&mut a, "c", &others[0]);
    }
    assert_eq!(a.lost_ops(), counts(&[("c", 0, 1)]));
    take(&mut a, "c", &others[1]);
    take(&mut a, "c", &c1);
    assert_eq!(
        a.lost_ops(),
        counts(&[("c", 0, 2)]),
        "a third op, and a repeat"
    );
    assert_eq!(keys(&a), ["c1"], "what is held stays");
}

#[test]
fn st25_off_the_first_op_under_a_held_number_is_logged() {
    let lines = logged(
        "st25_off_the_first_op_under_a_held_number_is_logged",
        || {
            let (mut a, c1, others) = taken();
            for body in [&c1, &others[0], &others[0], &others[1]] {
                take(&mut a, "c", body);
            }
        },
    );
    let found = with(&lines, &[LOG, "seq_taken", "c's op 1"]);
    assert_eq!(found.len(), 1, "{lines:?}");
}

/// Two ops under one number in one batch, and two that both wait for the op before them: the later
/// one takes the place of the earlier, as before, and one loss is counted.
#[test]
fn st25_off_two_ops_under_one_number_not_delivered_yet_count_one_loss() {
    let (mut c, mut other) = (open("c", &["a", "c"]), open("c", &["a", "c"]));
    let (c1, c1x) = (submit(&mut c, "c1"), submit(&mut other, "c1x"));
    let log = LogId::parse(LOG).expect("a log id");

    let mut a = open("a", &["a", "c"]);
    let both = a.batch_body(&log, &[c1.clone(), c1x]);
    take(&mut a, "c", &both);
    assert_eq!(keys(&a).len(), 1, "one op under number 1");
    assert_eq!(a.lost_ops(), counts(&[("c", 0, 1)]), "in one batch");

    let mut a = open("a", &["a", "c"]);
    let twice = a.batch_body(&log, &[c1.clone(), c1.clone()]);
    take(&mut a, "c", &twice);
    assert_eq!(a.lost_ops(), counts(&[]), "the same op twice in one batch");

    let mut a = open("a", &["a", "c"]);
    let c2 = submit(&mut c, "c2");
    take(&mut other, "a", &submit(&mut open("a", &["a", "c"]), "a1"));
    let c2x = submit(&mut other, "c2x");
    take(&mut a, "c", &c2);
    take(&mut a, "c", &c2);
    assert_eq!(a.lost_ops(), counts(&[]), "a repeat of a waiting op");
    take(&mut a, "c", &c2x);
    assert_eq!(a.lost_ops(), counts(&[("c", 0, 1)]), "while one waits");
}

/// a, b and c all know of c1 and a folded it: a holds no copy to compare with, and the same op again
/// is no loss. Nor is it one at a joiner that took it with a state transfer.
#[test]
fn st25_off_a_repeat_of_a_folded_op_is_no_loss() {
    let names = ["a", "b", "c"];
    let mut peers: Vec<InterpReplica> = names.iter().map(|n| open(n, &names)).collect();
    let mut bodies = Vec::new();
    for round in 0..2 {
        for i in [2, 0, 1] {
            let body = submit(&mut peers[i], &format!("{}{round}", names[i]));
            for j in (0..3).filter(|j| *j != i) {
                take(&mut peers[j], names[i], &body);
            }
            bodies.push((names[i], body));
        }
    }
    let a = &mut peers[0];
    assert!(frontier_of(a)["c"] >= 1, "set-up: a folded c's first write");
    let mut joiner = open("e", &["e", "a"]);
    transfer(&mut joiner, a);
    for (from, body) in &bodies {
        for r in [&mut *a, &mut joiner] {
            take(r, from, body);
            assert_eq!(r.lost_ops(), counts(&[]), "{} after {from}", r.replica_id());
        }
    }
}

/// GV.20: a replica that receives an op of its own drops it, also one it does not hold, or one whose
/// number it used again after a restart. None is a loss.
#[test]
fn st25_off_an_own_op_is_no_loss() {
    let mut old = open("a", &["a", "b"]);
    let a1 = submit(&mut old, "a1");
    take(&mut old, "b", &a1);
    assert_eq!(old.lost_ops(), counts(&[]), "its own op");
    let mut restarted = open("a", &["a", "b"]);
    take(&mut restarted, "b", &a1);
    assert_eq!(restarted.lost_ops(), counts(&[]), "restarted empty");
    submit(&mut restarted, "a1x");
    take(&mut restarted, "b", &a1);
    assert_eq!(restarted.lost_ops(), counts(&[]), "its number used again");
}

/// More authors than the bound: the first MAX_AUTHORS are named, the others only summed, and only
/// named ones are logged.
#[test]
fn st25_off_the_authors_are_bounded() {
    const AUTHORS: usize = MAX_AUTHORS + 24;
    fn run() -> InterpReplica {
        let mut a = s1().a;
        for n in 0..AUTHORS {
            let id = format!("n{n:03}");
            let body = submit(&mut open(&id, &[&id]), "x");
            take(&mut a, &id, &body);
            take(&mut a, &id, &body);
        }
        a
    }
    let lines = logged("st25_off_the_authors_are_bounded", || {
        run();
    });
    let logged = with(&lines, &[LOG, "stale"]).len();
    assert_eq!(logged, MAX_AUTHORS, "lines");
    let lost = run().lost_ops();
    assert_eq!(lost["total"], AUTHORS, "{lost}");
    assert_eq!(lost["others"], AUTHORS - MAX_AUTHORS, "{lost}");
    let authors = lost["authors"].as_object().expect("authors");
    assert_eq!(authors.len(), MAX_AUTHORS, "{lost}");
    assert!(
        authors.contains_key("n000") && !authors.contains_key("n279"),
        "{lost}"
    );
}

/// What is remembered to count a copy once is bounded: the latest losses are remembered, and a copy
/// of one lost before 4096 others counts again. The ops are c1 with another key each.
#[test]
fn st25_off_the_remembered_losses_are_bounded() {
    const LOST: usize = 4200;
    let S1 { mut a, mut c, .. } = s1();
    let body = answer(&mut c, &a);
    let one = body["payload"]["Batch"]["events"][0].to_string();
    assert!(one.contains("\"c1\""), "set-up: {one}");
    let batch = |keys: std::ops::Range<usize>| {
        let mut body = body.clone();
        let events =
            keys.map(|n| serde_json::from_str(&one.replace("\"c1\"", &format!("\"k{n}\""))));
        let events: Result<Vec<Value>, _> = events.collect();
        body["payload"]["Batch"]["events"] = events.expect("an event").into();
        body
    };
    take(&mut a, "c", &batch(0..LOST));
    let lost = LOST as u64;
    assert_eq!(a.lost_ops(), counts(&[("c", lost, 0)]));
    take(&mut a, "c", &batch(LOST - 100..LOST));
    assert_eq!(
        a.lost_ops(),
        counts(&[("c", lost, 0)]),
        "the last ones again"
    );
    take(&mut a, "c", &batch(0..1));
    assert_eq!(
        a.lost_ops(),
        counts(&[("c", lost + 1, 0)]),
        "the first again"
    );
}

// ------------------------------------------------------------------ schedules, off

fn decoded<T: serde::de::DeserializeOwned>(v: &Value) -> T {
    serde_json::from_value(v.clone()).expect("a part of a body")
}

/// The origin and number of every event of a governance-off body.
fn ops(body: &Opaque) -> Vec<(String, usize)> {
    let payload = &body["payload"];
    let events: Vec<Event<ModelOp>> = match payload.get("Event") {
        Some(event) => vec![decoded(event)],
        None => decoded(&payload["Batch"]["events"]),
    };
    let key = |e: &Event<ModelOp>| (e.id().origin_id().0.clone(), e.id().seq());
    events.iter().map(key).collect()
}

/// Whether r's Tcsb has taken each op: delivered it or holds it in its inbox.
fn held(r: &InterpReplica, ops: &[(String, usize)]) -> Vec<bool> {
    let since: Value = r.frontier()["payload"]["Since"].clone();
    let resolver: Resolver = decoded(&r.frontier()["resolver"]);
    let since: moirai_protocol::broadcast::since::Since = decoded(&since);
    let inbox: BTreeSet<(String, usize)> = r
        .model()
        .tcsb()
        .inbox()
        .map(|e| (e.id().origin_id().0.clone(), e.id().seq()))
        .collect();
    let delivered = |id: &str| {
        let idx = resolver.get(&moirai_protocol::replica::ReplicaId::from(id));
        idx.map_or(0, |idx| since.version().seq_by_idx(idx))
    };
    let has =
        |(id, seq): &(String, usize)| *seq <= delivered(id) || inbox.contains(&(id.clone(), *seq));
    ops.iter().map(has).collect()
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        ((self.0 >> 33) as usize) % n
    }
}

/// Writes, deliveries (one in four delivered again later), pulls and state transfers among up to
/// five replicas, of which some know only themselves and write before they hear anyone. An op is
/// lost at a replica when the Tcsb did not have it before a frame and has not taken it after. Every
/// other op received is a repeat or was taken. The counts must be exactly the lost ones.
#[test]
fn st25_off_schedules_count_what_the_tcsb_drops_and_nothing_else() {
    let (mut lost_in_all, mut repeats, mut folded_repeats, mut adopted) = (0, 0, 0, 0);
    let mut failures = Vec::new();
    for seed in 0..60u64 {
        let mut rng = Rng(seed);
        let n = 3 + rng.below(3);
        let names: Vec<String> = (0..n).map(|i| format!("r{i}")).collect();
        let mut ports: Vec<InterpReplica> = (0..n)
            .map(|i| match i {
                0 | 1 => open(&names[i], &["r0", "r1"]),
                _ => open(&names[i], &[&names[i]]),
            })
            .collect();
        let mut lost: Vec<BTreeSet<(String, usize)>> = vec![BTreeSet::new(); n];
        let mut in_flight: Vec<(usize, usize, Opaque)> = Vec::new();
        let mut fresh = vec![true; n];
        for step in 0..80 {
            let roll = rng.below(20);
            let (i, from, body);
            if roll < 8 || (in_flight.is_empty() && roll < 15) {
                let i = rng.below(n);
                fresh[i] = false;
                let body = submit(&mut ports[i], &format!("k{}", step % 7));
                for j in (0..n).filter(|j| *j != i) {
                    in_flight.push((j, i, body.clone()));
                }
                continue;
            } else if roll < 15 {
                let k = rng.below(in_flight.len());
                (i, from, body) = match rng.below(4) {
                    0 => in_flight[k].clone(),
                    _ => in_flight.swap_remove(k),
                };
            } else {
                i = rng.below(n);
                from = (i + 1 + rng.below(n - 1)) % n;
                if roll >= 17 && fresh[i] && !fresh[from] {
                    let [joiner, donor] = ports.get_disjoint_mut([i, from]).expect("two replicas");
                    transfer(joiner, donor);
                    fresh[i] = false;
                    adopted += 1;
                    continue;
                }
                let since = ports[i].frontier();
                body = ports[from].ops_since(since).expect("an answer");
            }
            let ops: Vec<(String, usize)> = ops(&body)
                .into_iter()
                .filter(|(id, _)| *id != names[i])
                .collect();
            fresh[i] &= ops.is_empty();
            let stable = frontier_of(&ports[i]);
            let before = held(&ports[i], &ops);
            take(&mut ports[i], &names[from], &body);
            let after = held(&ports[i], &ops);
            for (k, op) in ops.into_iter().enumerate() {
                if before[k] {
                    repeats += 1;
                    folded_repeats += usize::from(stable.get(&op.0).is_some_and(|s| op.1 <= *s));
                } else if !after[k] {
                    lost[i].insert(op);
                }
            }
            let mut rows: BTreeMap<&str, u64> = BTreeMap::new();
            for (id, _) in &lost[i] {
                *rows.entry(id).or_default() += 1;
            }
            let rows: Vec<(&str, u64, u64)> = rows.into_iter().map(|(id, k)| (id, k, 0)).collect();
            let (got, want) = (ports[i].lost_ops(), counts(&rows));
            if got != want {
                failures.push(format!(
                    "seed {seed} step {step} at r{i}: {got}, not {want}"
                ));
            }
        }
        lost_in_all += lost.iter().map(BTreeSet::len).sum::<usize>();
    }
    let counted = (lost_in_all, repeats, folded_repeats, adopted);
    assert_eq!(
        counted, COUNTED,
        "lost, repeats, repeats of folded ops, transfers"
    );
    assert!(
        failures.is_empty(),
        "{} failures, the first: {:#?}",
        failures.len(),
        &failures[..failures.len().min(3)]
    );
}

const COUNTED: (usize, usize, usize, usize) = (180, 546, 54, 19);

// ------------------------------------------------------------------ lite and signed

impl Peer {
    fn lost(&self) -> Value {
        self.model.model().expect("a model log").lost_ops()
    }

    /// The whole read-out of this log's gate.
    fn entry(&self) -> Value {
        self.gov.read_state()["admission"][LOG].clone()
    }
}

/// S1 under governance: a and b fold, then c is admitted, knows that and not the model, and opens
/// the model on its own: c1.
struct G1 {
    a: Peer,
    b: Peer,
    c: Peer,
    c1: Opaque,
    b2: Opaque,
}

/// A member's name whose id sorts after a's and b's, so that all three member tables agree.
fn newcomer(mode: Mode) -> &'static str {
    ["c", "d", "e", "f", "g", "h"]
        .into_iter()
        .find(|n| id(mode, n) > id(mode, "a") && id(mode, n) > id(mode, "b"))
        .expect("a name")
}

fn g1(mode: Mode) -> G1 {
    let (mut a, mut b, mut c) = (peer(mode, "a"), peer(mode, "b"), peer(mode, newcomer(mode)));
    let first = admit(&mut a, "b");
    g_take(&mut b, &first);
    g_take(&mut c, &first);
    let opened = install(&mut a.model);
    take(&mut b.model, &a.id, &opened);
    let b1 = submit(&mut b.model, "b1");
    take(&mut a.model, &b.id, &b1);
    let second = admit(&mut a, newcomer(mode));
    g_take(&mut b, &second);
    g_take(&mut c, &second);
    let b2 = submit(&mut b.model, "b2");
    let c1 = install(&mut c.model);
    assert_eq!(a.frontier()[&a.id], 1, "set-up: a folded its first op");
    G1 { a, b, c, c1, b2 }
}

fn s1_governed(mode: Mode) {
    let G1 {
        mut a,
        b,
        c,
        c1,
        b2,
    } = g1(mode);
    assert_eq!(a.lost(), counts(&[]), "nothing lost yet");
    let quiet = a.entry();
    assert!(
        quiet.get("lost_ops").is_none(),
        "no key while nothing is lost: {quiet}"
    );
    for _ in 0..2 {
        take(&mut a.model, &c.id, &c1);
    }
    let want = counts(&[(&c.id, 1, 0)]);
    assert_eq!(a.lost(), want);
    let mut entry = a.entry();
    assert_eq!(entry["lost_ops"], want, "the read-out: {entry}");
    // GV.19's refusal is there once, and nothing else on the read-out moved.
    let (admission, decisions) = a.admission();
    assert_eq!(admission, [0, 0, 1], "held, fenced, refused");
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    assert!(decisions[0].1.contains("stale"), "{decisions:?}");
    entry.as_object_mut().expect("an entry").remove("lost_ops");
    entry["refused"] = quiet["refused"].clone();
    assert_eq!(entry, quiet, "the rest of the entry");
    take(&mut a.model, &b.id, &b2);
    assert_eq!(keys(&a.model), ["b1", "b2"], "a goes on");
}

#[test]
fn st25_lite_s1_is_counted_once_beside_gv19s_refusal() {
    s1_governed(Mode::Lite);
}

#[test]
fn st25_signed_s1_is_counted_once_beside_gv19s_refusal() {
    s1_governed(Mode::Signed);
}

#[test]
fn st25_governed_a_stale_op_in_a_batch_is_counted_beside_a_good_one() {
    for mode in MODES {
        for by in 0..2 {
            let G1 {
                mut a,
                b,
                c,
                c1,
                b2,
            } = g1(mode);
            assert_eq!(b2["resolver"], c1["resolver"], "set-up: one member order");
            let log = LogId::parse(LOG).expect("a log id");
            let body = a.model.batch_body(&log, &[b2, c1]);
            assert_eq!(len(&body), 2, "set-up");
            take(&mut a.model, &b.id, &rotated(&body, by));
            assert_eq!(keys(&a.model), ["b1", "b2"], "{mode:?}, rotated by {by}");
            assert_eq!(
                a.lost(),
                counts(&[(&c.id, 1, 0)]),
                "{mode:?}, rotated by {by}"
            );
        }
    }
}

#[test]
fn st25_governed_a_stale_op_is_logged_once() {
    let lines = logged("st25_governed_a_stale_op_is_logged_once", || {
        for mode in MODES {
            let G1 { mut a, c, c1, .. } = g1(mode);
            take(&mut a.model, &c.id, &c1);
            take(&mut a.model, &c.id, &c1);
        }
    });
    for mode in MODES {
        let author = format!("{}'s op 1", id(mode, newcomer(mode)));
        let found = with(&lines, &[LOG, "stale", &author]);
        assert_eq!(found.len(), 1, "{mode:?}: {lines:?}");
    }
}

/// a, b and c in one session; a holds c's two ops when "both", else only the second, which waits.
/// b never writes, so a folds nothing and keeps its copies of c's ops. Another c, with the same key,
/// writes other ops under the same numbers.
struct Twice {
    a: Peer,
    c: String,
    c1: Opaque,
    c2: Opaque,
    c1x: Opaque,
    c2x: Opaque,
}

fn twice(mode: Mode, both: bool) -> Twice {
    let mut a = peer(mode, "a");
    let admitted = [admit(&mut a, "b"), admit(&mut a, "c")];
    let opened = install(&mut a.model);
    let c_writes = |k: [&str; 2]| {
        let mut c = peer(mode, "c");
        for op in &admitted {
            g_take(&mut c, op);
        }
        take(&mut c.model, &id(mode, "a"), &opened);
        k.map(|key| submit(&mut c.model, key))
    };
    let [c1, c2] = c_writes(["c1", "c2"]);
    let [c1x, c2x] = c_writes(["c1x", "c2x"]);
    let c = id(mode, "c");
    if both {
        take(&mut a.model, &c, &c1);
    }
    take(&mut a.model, &c, &c2);
    let folded = a.frontier();
    assert!(
        folded.values().all(|n| *n == 0),
        "set-up: nothing folded, {folded:?}"
    );
    Twice {
        a,
        c,
        c1,
        c2,
        c1x,
        c2x,
    }
}

#[test]
fn st25_governed_the_first_op_under_a_held_number_is_logged() {
    let lines = logged(
        "st25_governed_the_first_op_under_a_held_number_is_logged",
        || {
            for mode in MODES {
                let Twice {
                    mut a,
                    c,
                    c1,
                    c1x,
                    c2x,
                    ..
                } = twice(mode, true);
                for body in [&c1, &c1x, &c1x, &c2x] {
                    take(&mut a.model, &c, body);
                }
            }
        },
    );
    for mode in MODES {
        let author = format!("{}'s op 1", id(mode, "c"));
        let found = with(&lines, &[LOG, "seq_taken", &author]);
        assert_eq!(found.len(), 1, "{mode:?}: {lines:?}");
        let author = format!("{}'s op", id(mode, "c"));
        let found = with(&lines, &[LOG, "seq_taken", &author]);
        assert_eq!(found.len(), 1, "{mode:?}, the first only: {lines:?}");
    }
}

#[test]
fn st25_governed_another_op_under_a_held_number_is_counted_and_a_repeat_is_not() {
    for mode in MODES {
        let Twice {
            mut a,
            c,
            c1,
            c2,
            c1x,
            c2x,
        } = twice(mode, true);
        for body in [&c1, &c2] {
            take(&mut a.model, &c, body);
        }
        assert_eq!(a.lost(), counts(&[]), "{mode:?}: repeats");
        for body in [&c1x, &c1x, &c2x, &c1] {
            take(&mut a.model, &c, body);
        }
        let want = counts(&[(&c, 0, 2)]);
        assert_eq!(a.lost(), want, "{mode:?}");
        assert_eq!(a.entry()["lost_ops"], want, "{mode:?}: the read-out");
        assert_eq!(
            a.admission(),
            ([0, 0, 0], vec![]),
            "{mode:?}: GV.19's counts"
        );
        assert_eq!(keys(&a.model), ["c1", "c2"], "{mode:?}: what is held stays");
    }
}

#[test]
fn st25_governed_another_op_under_a_waiting_or_held_number_is_counted() {
    for mode in MODES {
        let Twice {
            mut a,
            c,
            c1,
            c2,
            c2x,
            ..
        } = twice(mode, false);
        take(&mut a.model, &c, &c2);
        assert_eq!(a.lost(), counts(&[]), "{mode:?}: a repeat of a waiting op");
        take(&mut a.model, &c, &c2x);
        assert_eq!(a.lost(), counts(&[(&c, 0, 1)]), "{mode:?}: waiting");
        take(&mut a.model, &c, &c1);
        assert_eq!(
            keys(&a.model),
            ["c1", "c2"],
            "{mode:?}: the first one is kept"
        );
        assert_eq!(a.lost(), counts(&[(&c, 0, 1)]), "{mode:?}: after delivery");

        // Held: c writes under a governance op the receiver has not heard.
        let mut a = peer(mode, "a");
        let (b_in, c_in) = (admit(&mut a, "b"), admit(&mut a, "c"));
        let opened = install(&mut a.model);
        let later = admit(&mut a, "e");
        let mut b = peer(mode, "b");
        let mut writes = ["c1", "c1x"].map(|key| {
            let mut c = peer(mode, "c");
            for op in [&b_in, &c_in, &later] {
                g_take(&mut c, op);
            }
            take(&mut c.model, &a.id, &opened);
            submit(&mut c.model, key)
        });
        for op in [&b_in, &c_in] {
            g_take(&mut b, op);
        }
        take(&mut b.model, &a.id, &opened);
        let [c1, c1x] = &mut writes;
        for body in [&*c1, &*c1] {
            take(&mut b.model, &c, body);
        }
        assert_eq!(b.admission().0, [1, 0, 0], "{mode:?}, set-up: held");
        assert_eq!(b.lost(), counts(&[]), "{mode:?}: a repeat of a held op");
        take(&mut b.model, &c, c1x);
        assert_eq!(b.lost(), counts(&[(&c, 0, 1)]), "{mode:?}: held");
        assert_eq!(b.admission().0, [1, 0, 0], "{mode:?}: still one held");
    }
}

/// Signed: an op under a held number that its author did not sign says nothing about that author.
#[test]
fn st25_signed_an_unproven_op_under_a_held_number_is_not_counted_against_its_author() {
    let Twice {
        mut a, c, c1x, c2x, ..
    } = twice(Mode::Signed, true);
    let mut unsigned = c1x.clone();
    let cut = &mut unsigned["payload"]["Governed"][1];
    cut.as_object_mut()
        .expect("a cut")
        .remove("signature")
        .expect("set-up: signed");
    let mut forged = c1x.clone();
    forged["payload"]["Governed"][1]["signature"] =
        c2x["payload"]["Governed"][1]["signature"].clone();
    for body in [&unsigned, &forged] {
        take(&mut a.model, &c, body);
        assert_eq!(a.lost(), counts(&[]));
    }
    take(&mut a.model, &c, &c1x);
    assert_eq!(a.lost(), counts(&[(&c, 0, 1)]), "the signed one");
}

/// What the gate refuses or keeps for later, and a replica's own op, are not losses of this kind.
#[test]
fn st25_governed_own_ops_and_gate_refusals_are_not_counted() {
    for mode in MODES {
        let Twice { mut a, c, .. } = twice(mode, true);
        let a2 = submit(&mut a.model, "a2");
        take(&mut a.model, &c, &a2);
        let body = answer(&mut a.model, &peer(mode, "c").model);
        take(&mut a.model, &c, &body);
        assert_eq!(a.lost(), counts(&[]), "{mode:?}: own ops and repeats");

        let mut stranger = peer(mode, "x");
        let mut fold = peer(mode, "a");
        g_take(&mut stranger, &admit(&mut fold, "x"));
        let x1 = install(&mut stranger.model);
        take(&mut a.model, &stranger.id, &x1);
        let (admission, decisions) = a.admission();
        assert!(
            admission != [0, 0, 0] && decisions.len() == 1,
            "set-up: {decisions:?}"
        );
        assert_eq!(a.lost(), counts(&[]), "{mode:?}: a stranger's op");
    }
}
