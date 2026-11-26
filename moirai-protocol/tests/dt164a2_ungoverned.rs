//! DT.164a2 oracle (spec: cea-cdrt-knowledge/spec/items/DT.164a2.md): on a log
//! with no governance plane, `Tcsb` computes what 356242b computes, except the
//! one case Cam ruled (2026-11-24, port design section 6): the stable frontier
//! holds behind a silent new member, where 356242b's rule moves it back.
//!
//! `dt164a2_record_356242b` ran at 356242b and wrote `dt164a2/trace_356242b.txt`
//! (the command is in the spec): seeded schedules on two to four replicas,
//! with sends, deliveries in any order with duplicates, and pulls, traced after
//! every step. A schedule in which 356242b's frontier moved back is kept only up
//! to that step. The two pins at the end are the ruled case, by hand.

#![cfg(feature = "serde")]

use std::collections::BTreeMap;

use moirai_protocol::{
    broadcast::{
        internalizer::Interner,
        message::EventMessage,
        tcsb::{IsTcsb, Tcsb},
    },
    clock::{
        causal_frontier::CausalFrontier,
        matrix_clock::MatrixClock,
        version_vector::{Seq, Version},
    },
    event::Event,
    replica::{ReplicaId, ReplicaIdx},
};

const TRACE_356242B: &str = include_str!("dt164a2/trace_356242b.txt");
const SCHEDULES: u64 = 40;
const STEPS: u32 = 50;
/// Schedules of the fixture compared whole (the others stop where 356242b's
/// frontier moved back); counted when the fixture was written.
const COMPARED: usize = 38;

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

fn tcsb(id: &str, members: &[&str]) -> Tcsb<u32> {
    let mut interner = Interner::new();
    let (idx, _) = interner.intern(&ReplicaId::from(id));
    for member in members {
        interner.intern(&ReplicaId::from(*member));
    }
    Tcsb::new(idx, interner)
}

fn id_of(event: &Event<u32>) -> String {
    format!("{}:{}", event.id().origin_id(), event.id().seq())
}

/// Deliver what is ready, asking for stability after each delivery, as
/// `Replica::deliver` does.
fn drain(t: &mut Tcsb<u32>) -> String {
    let mut delivered = Vec::new();
    while let Some(event) = t.next_causally_ready() {
        delivered.push(id_of(&event));
        t.is_stable();
    }
    delivered.join(",")
}

fn frontier(t: &Tcsb<u32>) -> String {
    let stable: Vec<String> = t
        .stability()
        .stable_version
        .iter()
        .map(|(id, seq)| format!("{id}:{seq}"))
        .collect();
    stable.join(",")
}

fn state(name: &str, t: &Tcsb<u32>) -> String {
    let s = t.stability();
    format!(
        "  {name} stable [{}] prefix {} delivered {} known {} pending {} retained {} members {}",
        frontier(t),
        s.stable_prefix,
        s.delivered,
        s.known_replicas,
        s.pending,
        s.retained,
        t.members_len()
    )
}

/// One schedule's trace, and, when 356242b's rule moved a frontier back, the
/// step and the number of trace lines written before it.
fn schedule(seed: u64) -> (Vec<String>, Option<(u32, usize)>) {
    let mut rng = Rng(seed);
    let n = 2 + rng.below(3);
    // Even seeds: every replica knows every member from the start. Odd seeds:
    // each knows itself and r0, and learns the rest from frames.
    let fixed = seed % 2 == 0;
    let names: Vec<String> = (0..n).map(|i| format!("r{i}")).collect();
    let mut replicas: Vec<Tcsb<u32>> = names
        .iter()
        .map(|me| {
            let members: Vec<&str> = if fixed {
                names.iter().map(String::as_str).collect()
            } else {
                vec!["r0"]
            };
            tcsb(me, &members)
        })
        .collect();
    let mut in_flight: Vec<(usize, EventMessage<u32>)> = Vec::new();
    let mut lines = vec![format!(
        "schedule {seed} n={n} {}",
        if fixed { "fixed" } else { "dynamic" }
    )];
    let mut last: Vec<BTreeMap<String, Seq>> = vec![BTreeMap::new(); n];
    let mut retreat = None;
    for step in 0..STEPS {
        let before = lines.len();
        let roll = rng.below(10);
        let touched = if roll < 4 || (in_flight.is_empty() && roll < 8) {
            let i = rng.below(n);
            let message = replicas[i].send(step);
            // `Replica::send` delivers locally, then asks for stability.
            replicas[i].is_stable();
            lines.push(format!(
                "{step} send {} {}",
                names[i],
                id_of(message.event())
            ));
            for j in (0..n).filter(|j| *j != i) {
                in_flight.push((j, message.clone()));
            }
            i
        } else if roll < 8 {
            let k = rng.below(in_flight.len());
            let duplicate = rng.below(4) == 0;
            let (j, message) = if duplicate {
                in_flight[k].clone()
            } else {
                in_flight.swap_remove(k)
            };
            let id = id_of(message.event());
            replicas[j].receive(message);
            let delivered = drain(&mut replicas[j]);
            lines.push(format!(
                "{step} deliver {} <- {id}{} delivered [{delivered}]",
                names[j],
                if duplicate { " again" } else { "" }
            ));
            j
        } else {
            let i = rng.below(n);
            let j = (i + 1 + rng.below(n - 1)) % n;
            let since = replicas[j].since();
            let batch = replicas[i].pull(since);
            let events: Vec<String> = batch.batch().events().iter().map(id_of).collect();
            replicas[j].receive_batch(batch);
            // `Replica::receive_batch` delivers only after a non-empty batch.
            let delivered = if events.is_empty() {
                String::new()
            } else {
                drain(&mut replicas[j])
            };
            lines.push(format!(
                "{step} pull {} <- {} batch [{}] delivered [{delivered}]",
                names[j],
                names[i],
                events.join(",")
            ));
            j
        };
        lines.push(state(&names[touched], &replicas[touched]));
        let now: BTreeMap<String, Seq> = replicas[touched]
            .stability()
            .stable_version
            .into_iter()
            .collect();
        let moved_back = now
            .iter()
            .any(|(id, seq)| last[touched].get(id).is_some_and(|was| seq < was));
        if moved_back && retreat.is_none() {
            retreat = Some((step, before));
        }
        last[touched] = now;
    }
    for (name, t) in names.iter().zip(&replicas) {
        let snapshot = serde_json::to_string(&t.snapshot()).expect("a snapshot encodes");
        lines.push(format!("  {name} snapshot {snapshot}"));
    }
    (lines, retreat)
}

/// The fixture's text: every schedule whole, or up to the step where 356242b
/// moved a frontier back.
fn render() -> String {
    let mut out = String::from(
        "# DT.164a2: ungoverned Tcsb schedules as 356242b computes them (dt164a2_record_356242b)\n",
    );
    for seed in 0..SCHEDULES {
        let (lines, retreat) = schedule(seed);
        let (header, kept) = match retreat {
            None => (format!("{} compared", lines[0]), &lines[1..]),
            Some((step, cut)) => (
                format!(
                    "{} excluded: the frontier moved back at step {step}",
                    lines[0]
                ),
                &lines[1..cut],
            ),
        };
        out.push_str(&header);
        out.push('\n');
        for line in kept {
            out.push_str(line);
            out.push('\n');
        }
    }
    out
}

#[test]
#[ignore = "run once at 356242b to write the fixture (spec section 2)"]
fn dt164a2_record_356242b() {
    let path = std::env::var("DT164A2_RECORD").expect("DT164A2_RECORD names the file to write");
    std::fs::write(path, render()).expect("the fixture is written");
}

/// Every compared schedule's trace equals 356242b's line for line; every
/// excluded one equals it up to the step where 356242b moved a frontier back.
#[test]
fn dt164a2_ungoverned_schedules_compute_as_at_356242b() {
    let mut blocks: Vec<(&str, Vec<&str>)> = Vec::new();
    for line in TRACE_356242B.lines().skip(1) {
        if line.starts_with("schedule ") {
            blocks.push((line, Vec::new()));
        } else {
            blocks
                .last_mut()
                .expect("a schedule header first")
                .1
                .push(line);
        }
    }
    assert_eq!(blocks.len() as u64, SCHEDULES);
    let (mut compared, mut excluded) = (0, 0);
    for (seed, (header, recorded)) in blocks.iter().enumerate() {
        let (lines, _) = schedule(seed as u64);
        assert!(
            header.starts_with(&lines[0]),
            "schedule {seed}: {header} is not {}",
            lines[0]
        );
        if header.ends_with(" compared") {
            compared += 1;
            assert_eq!(
                lines.len() - 1,
                recorded.len(),
                "schedule {seed}: trace length"
            );
        } else {
            excluded += 1;
        }
        for (k, (now, then)) in lines[1..].iter().zip(recorded).enumerate() {
            assert_eq!(
                now,
                then,
                "schedule {seed}, line {}: this tree, then 356242b",
                k + 1
            );
        }
    }
    assert_eq!(
        (compared, excluded),
        (COMPARED, SCHEDULES as usize - COMPARED)
    );
}

/// 388715b's `clock::matrix_clock::tests::column_wise_min_incremental_holds_behind_a_silent_new_member`,
/// carried as Cam ruled (2026-11-24): its rows, its new member and its assertion.
/// `MatrixClock::build` is test-only in the crate, so rows are set one by one.
#[test]
fn column_wise_min_incremental_holds_behind_a_silent_new_member() {
    fn row(
        resolver: &moirai_protocol::broadcast::internalizer::Resolver,
        idx: usize,
        seqs: &[Seq],
    ) -> Version {
        let mut version = Version::new(ReplicaIdx(idx), resolver.clone());
        for (col, seq) in seqs.iter().enumerate() {
            version.set_by_idx(ReplicaIdx(col), *seq);
        }
        version
    }
    let mut interner = Interner::new();
    interner.intern(&ReplicaId::from("A"));
    interner.intern(&ReplicaId::from("B"));
    let resolver = interner.resolver();
    let mut mc = MatrixClock::new(ReplicaIdx(0), resolver.clone());
    mc.set_by_idx(ReplicaIdx(0), row(&resolver, 0, &[4, 4]));
    mc.set_by_idx(ReplicaIdx(1), row(&resolver, 1, &[4, 4]));

    // C joins and never originates an operation, so `add_replica` leaves it
    // on a row of zeros indefinitely.
    let (c, _) = interner.intern(&ReplicaId::from("C"));
    mc.add_replica(c);
    let resolver = interner.resolver();

    // A and B keep writing, which is what puts their columns up for rescan.
    mc.set_by_idx(ReplicaIdx(0), row(&resolver, 0, &[5, 5]));
    mc.set_by_idx(ReplicaIdx(1), row(&resolver, 1, &[5, 5]));

    let baseline = CausalFrontier::from(row(&resolver, 0, &[4, 4]));
    let svv = mc.column_wise_min_incremental(&baseline, &[ReplicaIdx(0), ReplicaIdx(1)]);

    // Held where it was. The unconstrained minimum here is C's row of zeros.
    assert_eq!(svv, baseline);
}

/// The ruled case through `Tcsb`: a learns of c, which has never written, from
/// b's frame; c's counted row of zeros sits below a's frontier on column b.
/// 356242b answers a:1,b:0,c:0 at the last step (column b's minimum is c's 0
/// and no row equals the previous 1); the port holds a:1,b:1,c:0.
#[test]
fn dt164a2_tcsb_frontier_holds_behind_a_silent_new_member() {
    let mut a = tcsb("a", &["a", "b"]);
    let mut b = tcsb("b", &["b", "a"]);
    let c = tcsb("c", &["c", "b"]);
    let a1 = a.send(1);
    a.is_stable();
    b.receive(a1);
    assert_eq!(drain(&mut b), "a:1");
    let b1 = b.send(2);
    b.is_stable();
    a.receive(b1);
    assert_eq!(drain(&mut a), "b:1");
    assert_eq!(frontier(&a), "a:1,b:1");

    // c asks b for what it misses; b learns c, and its next frame names c at 0.
    b.pull(c.since());
    let b2 = b.send(3);
    b.is_stable();
    a.receive(b2);
    assert_eq!(drain(&mut a), "b:2");
    assert_eq!(a.members_len(), 3);
    assert_eq!(frontier(&a), "a:1,b:1,c:0");
}
