//! DT.164a4 oracle (spec: cea-cdrt-knowledge/spec/items/DT.164a4.md; port design
//! spec/items/DT.164a-port-design.md section 3.4, layer L2): governed replicas on this
//! tree produce 388715b's per-step, per-replica traces on every registered schedule.
//!
//! Two ignored tests, run by tests/dt164/a4/run.sh:
//! - dt164_record writes the seeded schedules (a pure function of the seed) to
//!   $DT164_SCHEDULES, one JSON step per line, run on 388715b;
//! - dt164_replay reads them back, drives the replicas and writes the trace to
//!   $DT164_OUT, run on 388715b and on this tree; the two traces must be equal.
//!
//! The same source runs on both sides. What differs between the two APIs is in
//! dt164/trace_side.rs (this tree) and its twin dt164/trace_side_388715b.rs, which
//! the runner puts in its place on 388715b; dt12a_common is each side's own (its
//! port on this tree, 388715b's file there), with the same names.
#![allow(dead_code)]

mod dt12a_common;
#[path = "dt164/trace_side.rs"]
mod side;

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
    fs,
    path::PathBuf,
};

use dt12a_common::*;
use moirai_governance::{
    GovOp, SignedGovOp,
    policy::{Credential, Role},
};
use moirai_protocol::{
    broadcast::{message::EventMessage, tcsb::IssueWitness},
    governance::hash::Hash,
};
use serde_json::{Value, json};

const SCHEDULES: u64 = 24;
const RANDOM_STEPS: u64 = 36;
const F1: &str = "f1";
const F2: &str = "f2";
/// A principal no replica plays: Invite(zed) changes the plane and nobody's row.
const ZED: &str = "dt-zed";
/// Governance operations a random step may apply, in an order that respects
/// their parents; invite_zed is kept for the quiet block and the tail.
const GOV: [&str; 4] = ["invite_jo", "revoke_x", "approve_jo", "revoke_jo_by_bob"];

// ---------------------------------------------------------------------------
// Schedules
// ---------------------------------------------------------------------------

struct Rng(u64);

impl Rng {
    /// splitmix64: the same numbers on every platform and toolchain.
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn pick<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.below(items.len() as u64) as usize]
    }
}

fn needs(op: &str) -> Option<&'static str> {
    matches!(op, "approve_jo" | "revoke_jo_by_bob").then_some("invite_jo")
}

/// The generator's view of a schedule while it is written: no replica runs here.
struct Gen {
    seed: u64,
    rng: Rng,
    nodes: Vec<&'static str>,
    steps: Vec<Value>,
    /// Per F1 write: its writer; F2 writes are not delivered except readdressed.
    writes: Vec<(usize, &'static str)>,
    applied: Vec<BTreeSet<&'static str>>,
    joined: Vec<bool>,
}

impl Gen {
    fn at(&self, phrase: &str) -> Option<usize> {
        self.nodes.iter().position(|p| *p == phrase)
    }

    fn live(&self) -> Vec<usize> {
        (0..self.nodes.len()).filter(|i| self.joined[*i]).collect()
    }

    fn write(&mut self, node: usize, log: &'static str) -> usize {
        let k = self.writes.len();
        self.writes.push((node, log));
        let value = self.seed as i64 * 1000 + k as i64 + 1;
        self.steps.push(json!({"s": "write", "n": node, "l": log, "v": value}));
        k
    }

    fn deliver(&mut self, frame: usize, to: usize) {
        self.steps.push(json!({"s": "deliver", "f": frame, "n": to}));
    }

    fn sync(&mut self, from: usize, to: usize) {
        self.steps.push(json!({"s": "sync", "from": from, "n": to}));
    }

    fn gov(&mut self, node: usize, op: &'static str, quiet: bool) {
        self.applied[node].insert(op);
        let kind = if quiet { "govquiet" } else { "gov" };
        self.steps.push(json!({"s": kind, "n": node, "g": op}));
    }

    fn applicable(&self, node: usize) -> Vec<&'static str> {
        GOV.iter()
            .copied()
            .filter(|op| !self.applied[node].contains(op))
            .filter(|op| needs(op).is_none_or(|p| self.applied[node].contains(p)))
            .collect()
    }

    /// Every live member except those named, each to each.
    fn mesh(&mut self, except: &[usize]) {
        let live: Vec<usize> = self.live().into_iter().filter(|i| !except.contains(i)).collect();
        for &a in &live {
            for &b in &live {
                if a != b {
                    self.sync(a, b);
                }
            }
        }
    }

    fn random_step(&mut self) {
        let live = self.live();
        let roll = self.rng.below(100);
        let f1: Vec<usize> = (0..self.writes.len()).filter(|k| self.writes[*k].1 == F1).collect();
        if roll < 30 || (roll < 70 && f1.is_empty()) {
            let n = self.rng.pick(&live);
            self.write(n, F1);
        } else if roll < 70 {
            // Any earlier frame: a late one is stale, a repeated one a duplicate.
            let k = self.rng.pick(&f1);
            let targets: Vec<usize> = live.iter().copied().filter(|i| *i != self.writes[k].0).collect();
            let to = self.rng.pick(&targets);
            self.deliver(k, to);
        } else if roll < 80 {
            let from = self.rng.pick(&live);
            let targets: Vec<usize> = live.iter().copied().filter(|i| *i != from).collect();
            let to = self.rng.pick(&targets);
            self.sync(from, to);
        } else {
            let candidates: Vec<usize> = (0..self.nodes.len()).filter(|n| !self.applicable(*n).is_empty()).collect();
            if candidates.is_empty() {
                return;
            }
            let n = self.rng.pick(&candidates);
            let options = self.applicable(n);
            let op = self.rng.pick(&options);
            self.gov(n, op, false);
        }
    }

    /// A fresh joiner by state transfer from dt-alice.
    fn join_block(&mut self, carol: usize) {
        let alice = self.at(ALICE).unwrap();
        self.steps.push(json!({"s": "join", "n": carol, "donor": alice}));
        self.joined[carol] = true;
    }

    /// One copy of a dt-alice F2 operation, signed for F2, offered to dt-bob's
    /// F1; then dt-bob, now holding refuted work, asks for a state transfer.
    fn refuted_block(&mut self) {
        let (alice, bob) = (self.at(ALICE).unwrap(), self.at(BOB).unwrap());
        let k = self.write(alice, F2);
        self.steps.push(json!({"s": "readdress", "f": k, "n": bob}));
        self.steps.push(json!({"s": "join", "n": bob, "donor": alice}));
    }

    /// A hold that only a later model frame lifts: dt-bob holds a dt-alice
    /// write whose governance cut names Invite(zed), learns it through the plane
    /// alone (another host on the same plane: no drain), then receives a frame.
    fn quiet_block(&mut self) {
        let (alice, bob) = (self.at(ALICE).unwrap(), self.at(BOB).unwrap());
        let behind: Vec<&'static str> = GOV
            .iter()
            .copied()
            .filter(|op| self.applied[alice].contains(op) && !self.applied[bob].contains(op))
            .collect();
        for op in behind {
            self.gov(bob, op, false);
        }
        self.sync(alice, bob);
        self.gov(alice, "invite_zed", false);
        let k = self.write(alice, F1);
        self.deliver(k, bob);
        self.gov(bob, "invite_zed", true);
        self.deliver(k, bob);
    }

    /// A mask promotion: dt-jo invited everywhere, the members' stable frontier
    /// advanced past dt-jo's empty row, then Approve(jo) at dt-bob.
    fn promote_block(&mut self, jo: usize) {
        for n in 0..self.nodes.len() {
            if !self.applied[n].contains("invite_jo") {
                self.gov(n, "invite_jo", false);
            }
        }
        self.mesh(&[jo]);
        for n in self.live() {
            if n != jo {
                self.write(n, F1);
            }
        }
        self.mesh(&[jo]);
        self.mesh(&[jo]);
        let bob = self.at(BOB).unwrap();
        if !self.applied[bob].contains("approve_jo") {
            self.gov(bob, "approve_jo", false);
        }
    }

    /// A revoked writer's concurrent operations, reaching a member whose stable
    /// frontier advanced past them while dt-xavier's row was masked there.
    fn revoke_block(&mut self, x: usize) {
        let a = self.write(x, F1);
        let b = self.write(x, F1);
        let to = [ALICE, BOB]
            .iter()
            .map(|p| self.at(p).unwrap())
            .find(|n| !self.applied[*n].contains("revoke_x"));
        let Some(to) = to else { return };
        self.gov(to, "revoke_x", false);
        self.mesh(&[x]);
        for n in self.live() {
            if n != x {
                self.write(n, F1);
            }
        }
        self.mesh(&[x]);
        self.deliver(a, to);
        self.deliver(b, to);
    }

    fn tail(&mut self) {
        for n in 0..self.nodes.len() {
            while let Some(op) = self.applicable(n).first().copied() {
                self.gov(n, op, false);
            }
            if !self.applied[n].contains("invite_zed") {
                self.gov(n, "invite_zed", false);
            }
        }
        for _ in 0..3 {
            self.mesh(&[]);
        }
    }
}

/// Schedule seed: 3 to 5 replicas, a genesis founder (dt-admin, who minted the
/// genesis certificate), dt-alice and dt-bob always, and two, one or none of
/// a writer revoked mid-run (dt-xavier), a pending invitee (dt-jo), a fresh
/// joiner by state transfer (dt-carol).
fn schedule(seed: u64) -> Vec<Value> {
    const EXTRAS: [&[&str]; 7] = [
        &[XAVIER, JO],
        &[XAVIER, CAROL],
        &[JO, CAROL],
        &[XAVIER],
        &[JO],
        &[CAROL],
        &[],
    ];
    let mut nodes = vec![ADMIN, ALICE, BOB];
    nodes.extend_from_slice(EXTRAS[(seed % 7) as usize]);
    let mut g = Gen {
        seed,
        rng: Rng(seed.wrapping_mul(0x2545_F491_4F6C_DD1D) ^ 0xD7164A4),
        joined: nodes.iter().map(|p| *p != CAROL).collect(),
        applied: vec![BTreeSet::new(); nodes.len()],
        nodes,
        steps: Vec::new(),
        writes: Vec::new(),
    };
    let carol = g.at(CAROL);
    let jo = g.at(JO);
    let x = g.at(XAVIER);
    let mut blocks: Vec<(u64, u8)> = vec![(2 + g.rng.below(8), 1), (6 + g.rng.below(10), 2), (8 + g.rng.below(20), 3)];
    if jo.is_some() {
        blocks.push((18 + g.rng.below(12), 4));
    }
    if x.is_some() {
        blocks.push((12 + g.rng.below(16), 5));
    }
    for t in 0..RANDOM_STEPS {
        for (at, block) in blocks.clone() {
            if at != t {
                continue;
            }
            match block {
                1 => {
                    if let Some(c) = carol {
                        g.join_block(c)
                    }
                }
                2 => g.refuted_block(),
                3 => g.quiet_block(),
                4 => g.promote_block(jo.unwrap()),
                _ => g.revoke_block(x.unwrap()),
            }
        }
        g.random_step();
    }
    g.tail();
    let mut lines = vec![json!({"schedule": format!("s{seed:02}"), "seed": seed, "nodes": g.nodes})];
    lines.extend(g.steps);
    lines
}

// ---------------------------------------------------------------------------
// Replay
// ---------------------------------------------------------------------------

fn ops(gov: &Gov) -> BTreeMap<&'static str, SignedGovOp> {
    let admin = key(ADMIN);
    let revoke_x = SignedGovOp::sign(
        GovOp::Revoke {
            principal: principal(XAVIER),
        },
        gov.roster_heads.clone(),
        &admin,
    );
    let invite_zed = SignedGovOp::sign(
        GovOp::Invite {
            invitee: principal(ZED),
            role: Role::Member,
            credential: Credential::Human,
        },
        gov.roster_heads.clone(),
        &admin,
    );
    BTreeMap::from([
        ("invite_jo", gov.invite_jo.clone()),
        ("approve_jo", gov.approve_jo.clone()),
        ("revoke_jo_by_bob", gov.revoke_jo_by_bob.clone()),
        ("revoke_x", revoke_x),
        ("invite_zed", invite_zed),
    ])
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

fn hashes(list: &[Hash]) -> String {
    list.iter().map(ToString::to_string).collect::<Vec<_>>().join(",")
}

fn ids(list: &[(String, usize)]) -> String {
    let mut list: Vec<(String, usize)> = list.to_vec();
    list.sort();
    list.iter().map(|(id, n)| format!("{}:{n}", short(id))).collect::<Vec<_>>().join(",")
}

fn witness(w: Option<&IssueWitness>) -> String {
    match w {
        None => "none".into(),
        Some(IssueWitness::Marker { origin, seq, digest }) => format!(
            "marker {}:{seq} {}",
            short(origin),
            digest.map_or("-".into(), |d| d.to_string())
        ),
        Some(IssueWitness::Transfer { donor, heads }) => {
            format!("transfer {} [{}]", short(donor), hashes(heads.heads()))
        }
    }
}

fn issued(message: &EventMessage<Reg>) -> String {
    let event = message.event();
    let signature = event
        .signature()
        .map_or("-".into(), |s| format!("{}:{}", hex(s.author()), hex(s.bytes())));
    let digest = event.digest().map_or("-".into(), |d| d.to_string());
    format!("sig={signature} digest={digest}")
}

fn held(node: &Node) -> usize {
    side::stability(node.r(F1)).held
}

fn state_lines(name: &str, step: usize, nodes: &[Node], out: &mut Vec<String>) {
    for node in nodes {
        for label in node.logs.keys() {
            let r = node.r(label);
            let head = format!("{name} {step} {} {label}", short(&node.id));
            let delivered: Vec<String> = deliveries(node, label)
                .iter()
                .map(|d| format!("{}:{}:{}", short(&d.origin), d.seq, d.digest.map_or("-".into(), |h| h.short())))
                .collect();
            let s = side::stability(r);
            out.push(format!("{head} delivered [{}]", delivered.join(",")));
            out.push(format!("{head} held_by_origin [{}]", ids(&r.tcsb().held_by_origin())));
            out.push(format!(
                "{head} stability stable_version=[{}] stable_prefix={} delivered={} known_replicas={} pending={} held={} dropped_holds={} retained={}",
                ids(&s.stable_version), s.stable_prefix, s.delivered, s.known_replicas, s.pending, s.held, s.dropped_holds, s.retained
            ));
            out.push(format!("{head} refuted_refusals {}", r.refuted_refusals()));
            out.push(format!("{head} issue_refusal {:?}", r.issue_refusal()));
            out.push(format!("{head} issue_witness {}", witness(r.issue_witness())));
            out.push(format!("{head} causal_frontier [{}]", hashes(&r.causal_frontier())));
            out.push(format!("{head} read {:?}", value(node, label)));
        }
    }
}

fn two(nodes: &mut [Node], a: usize, b: usize) -> (&mut Node, &mut Node) {
    assert_ne!(a, b);
    if a < b {
        let (lo, hi) = nodes.split_at_mut(b);
        (&mut lo[a], &mut hi[0])
    } else {
        let (lo, hi) = nodes.split_at_mut(a);
        (&mut hi[0], &mut lo[b])
    }
}

fn phrase(text: &str) -> &'static str {
    CAST.iter().copied().find(|p| *p == text).expect("a cast phrase")
}

fn replay_one(lines: &[Value], out: &mut Vec<String>) {
    let name = lines[0]["schedule"].as_str().expect("a name").to_owned();
    let phrases: Vec<&'static str> = lines[0]["nodes"]
        .as_array()
        .expect("nodes")
        .iter()
        .map(|p| phrase(p.as_str().expect("a phrase")))
        .collect();
    let members: Vec<&str> = phrases.iter().copied().filter(|p| [ALICE, BOB, CAROL, XAVIER].contains(p)).collect();
    let gov = gov(&members);
    let ops = ops(&gov);
    let mut nodes: Vec<Node> = phrases
        .iter()
        .map(|p| {
            let mut node = Node::member(p, &gov);
            node.host_log(F1, &f1(), true);
            if *p == ALICE {
                node.host_log(F2, &f2(), true);
            }
            node
        })
        .collect();
    let mut frames: Vec<Option<(String, EventMessage<Reg>)>> = Vec::new();
    out.push(format!("{name} 0 setup nodes={}", phrases.iter().map(|p| short(&pid(p))).collect::<Vec<_>>().join(",")));
    state_lines(&name, 0, &nodes, out);
    for (i, step) in lines[1..].iter().enumerate() {
        let at = i + 1;
        let n = step["n"].as_u64().expect("n") as usize;
        let who = short(&nodes[n].id);
        let mut line = format!("{name} {at} {who} {}", step["s"].as_str().unwrap());
        match step["s"].as_str().unwrap() {
            "write" => {
                let log = step["l"].as_str().unwrap();
                match nodes[n].write(log, step["v"].as_i64().unwrap()) {
                    Ok(message) => {
                        let _ = write!(line, " {log} #{} {}", frames.len(), issued(&message));
                        frames.push(Some((log.to_owned(), message)));
                    }
                    Err(e) => {
                        let _ = write!(line, " {log} #{} refused {e}", frames.len());
                        frames.push(None);
                    }
                }
            }
            "deliver" | "readdress" => {
                let k = step["f"].as_u64().unwrap() as usize;
                let _ = write!(line, " #{k}");
                match &frames[k] {
                    None => line.push_str(" absent"),
                    Some((_, message)) => {
                        let readdressed;
                        let message = if step["s"] == "readdress" {
                            readdressed = side::readdress(message, &f1());
                            &readdressed
                        } else {
                            message
                        };
                        let origin = message.event().id().origin_id().to_string();
                        let own = nodes[n].id.clone();
                        let stable = side::stability(nodes[n].r(F1));
                        let stable_own = stable.stable_version.iter().find(|(id, _)| *id == own).map_or(0, |e| e.1);
                        let seen_own = by_ids(message.event().version()).get(&own).copied().unwrap_or(0);
                        let origin_phrase = CAST.iter().copied().find(|p| pid(p) == origin).unwrap_or(ZED);
                        if row(&nodes[n], F1, origin_phrase) == Row::Masked && stable_own > seen_own {
                            let _ = write!(line, " note h16 {}:{} below {}", short(&origin), seen_own, stable_own);
                        }
                        let before = held(&nodes[n]);
                        deliver(&mut nodes[n], F1, message);
                        if held(&nodes[n]) < before {
                            line.push_str(" note release");
                        }
                    }
                }
            }
            "sync" => {
                let from = step["from"].as_u64().unwrap() as usize;
                let _ = write!(line, " from {}", short(&nodes[from].id));
                let (src, dst) = two(&mut nodes, from, n);
                sync(src, F1, dst, F1);
            }
            "gov" | "govquiet" => {
                let op = ops[step["g"].as_str().unwrap()].clone();
                let before = side::stability(nodes[n].r(F1));
                let result = if step["s"] == "gov" { nodes[n].host.apply(op) } else { nodes[n].host.plane().apply(op) };
                let _ = write!(line, " {} {}", step["g"].as_str().unwrap(), result.map_or_else(|e| format!("err {e:?}"), |_| "ok".into()));
                let after = side::stability(nodes[n].r(F1));
                if after.known_replicas > before.known_replicas && before.stable_prefix > 0 {
                    let _ = write!(line, " note promote prefix {} -> {}", before.stable_prefix, after.stable_prefix);
                }
            }
            "join" => {
                let donor = step["donor"].as_u64().unwrap() as usize;
                let _ = write!(line, " from {}", short(&nodes[donor].id));
                let (dst, src) = two(&mut nodes, n, donor);
                match side::join(dst, src, F1) {
                    Ok(()) => line.push_str(" adopt ok"),
                    Err((d, h, r)) => {
                        let _ = write!(line, " adopt refused delivered={d} held={h} refuted={r}");
                    }
                }
            }
            other => panic!("unknown step {other}"),
        }
        out.push(line);
        state_lines(&name, at, &nodes, out);
    }
}

fn env_path(var: &str) -> PathBuf {
    PathBuf::from(std::env::var(var).unwrap_or_else(|_| panic!("{var} must name the output")))
}

#[test]
#[ignore = "DT.164a4: run through tests/dt164/a4/run.sh"]
fn dt164_record() {
    let dir = env_path("DT164_SCHEDULES");
    fs::create_dir_all(&dir).unwrap();
    for seed in 1..=SCHEDULES {
        let text: String = schedule(seed).iter().map(|v| format!("{v}\n")).collect();
        fs::write(dir.join(format!("s{seed:02}.jsonl")), text).unwrap();
    }
}

#[test]
#[ignore = "DT.164a4: run through tests/dt164/a4/run.sh"]
fn dt164_replay() {
    let dir = env_path("DT164_SCHEDULES");
    let mut files: Vec<PathBuf> = fs::read_dir(&dir).unwrap().map(|e| e.unwrap().path()).collect();
    files.sort();
    assert!(!files.is_empty(), "no schedule in {}", dir.display());
    let mut out = Vec::new();
    for file in files {
        let lines: Vec<Value> = fs::read_to_string(&file)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        replay_one(&lines, &mut out);
    }
    fs::write(env_path("DT164_OUT"), out.join("\n") + "\n").unwrap();
}
