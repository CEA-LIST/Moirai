//! ST.26 oracle (vault spec/items/ST.26.md): a replica of the interpreted adapter that lost its data
//! but kept its name notices, per log, that others hold ops under its name that it does not.
//! InterpReplica::data_lost answers null until then, and after it {"peer", "shown", "own"}: who showed
//! it, how many ops under this replica's name, and how many this replica had made when it was shown.
//! Expected values are by hand. Each test runs its whole story first and compares at the end, so
//! that every set-up check runs in the red proof too.

#[path = "gv20/common.rs"]
mod common;

use std::process::Command;

use common::*;
use moirai_interp::ModelOp;
use moirai_netstack::{LogPayload, Opaque, ReplicaFactory, ReplicaPort};
use moirai_netstack_interp::{InterpReplica, factory, installed};
use moirai_protocol::clock::version_vector::Version;
use moirai_protocol::event::Event;
use moirai_protocol::replica::ReplicaId;
use serde_json::{Value, json as j};

/// Stands in while InterpReplica has no data_lost of its own, which a call prefers: the tests then
/// run and fail on what it answers.
#[allow(dead_code)]
trait NotBuilt {
    fn data_lost(&self) -> Value {
        j!("not built")
    }
}
impl NotBuilt for InterpReplica {}

fn lost(peer: &str, shown: usize, own: usize) -> Value {
    j!({ "peer": peer, "shown": shown, "own": own })
}

/// A governance-off replica with the table in force and nothing delivered.
fn open(id: &str, members: &[&str]) -> InterpReplica {
    let members: Vec<String> = members.iter().map(|m| m.to_string()).collect();
    installed(open_op()).open(LOG, id, &members)
}

/// Each replica lists itself first, so that the same index means another member in every table.
fn anna() -> InterpReplica {
    open("anna", &["anna", "bert", "carl"])
}
fn bert() -> InterpReplica {
    open("bert", &["bert", "carl", "anna"])
}
fn carl() -> InterpReplica {
    open("carl", &["carl", "anna", "bert"])
}

/// carl's writes, of which each of "peers" takes the first so many.
fn writes(n: usize, peers: &mut [(&mut InterpReplica, usize)]) -> Vec<Opaque> {
    let mut c = carl();
    let ops: Vec<Opaque> = (1..=n).map(|k| submit(&mut c, &format!("c{k}"))).collect();
    for (peer, has) in peers {
        for op in &ops[..*has] {
            take(*peer, "carl", op);
        }
    }
    ops
}

/// Schedule S2 of the NW.43 review: anna holds carl's three ops, and carl starts again empty.
fn s2() -> (InterpReplica, InterpReplica, Vec<Opaque>) {
    let mut a = anna();
    let old = writes(3, &mut [(&mut a, 3)]);
    assert!(
        a.has_history_from("carl"),
        "set-up: anna gives carl no state"
    );
    (a, carl(), old)
}

fn decoded<T: serde::de::DeserializeOwned>(v: &Value) -> T {
    serde_json::from_value(v.clone()).expect("a part of a body")
}

/// The most ops of "id" that a version anywhere in the body shows.
fn shown(body: &Value, id: &str) -> usize {
    match body {
        Value::Object(map) if map.contains_key("entries") && map.contains_key("origin_idx") => {
            let version: Version = decoded(body);
            let idx = version.resolver().get(&ReplicaId::from(id));
            idx.map_or(0, |idx| version.seq_by_idx(idx))
        }
        Value::Object(map) => map.values().map(|v| shown(v, id)).max().unwrap_or(0),
        Value::Array(list) => list.iter().map(|v| shown(v, id)).max().unwrap_or(0),
        _ => 0,
    }
}

/// The number of a submitted op, governance off or on.
fn number(body: &Opaque) -> usize {
    let payload = &body["payload"];
    let event = payload.get("Event").unwrap_or(&payload["Governed"][0]);
    decoded::<Event<ModelOp>>(event).id().seq()
}

/// The stderr lines of test "name" run alone in a child process as "scenario".
fn logged(name: &str, scenario: fn()) -> Vec<String> {
    if std::env::var("ST26_CHILD").is_ok_and(|child| child == name) {
        scenario();
        std::process::exit(0);
    }
    let out = Command::new(std::env::current_exe().expect("this test binary"))
        .args([name, "--exact", "--nocapture", "--test-threads=1"])
        .env("ST26_CHILD", name)
        .output()
        .expect("the child runs");
    let text = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(out.status.success(), "set-up: the child failed: {text}");
    let line = |line: &&str| line.contains("data_lost");
    text.lines().filter(line).map(str::to_string).collect()
}

/// One line, with each of the words.
fn one_line(lines: &[String], words: &[&str]) {
    assert_eq!(lines.len(), 1, "{lines:?}");
    for word in words {
        assert!(lines[0].contains(word), "{word:?} is not in {lines:?}");
    }
}

// ------------------------------------------------------------------ off: noticed

/// The answer to carl's delta request carries no op, only anna's version. With nothing written
/// since the restart, and after one write. A write is taken after the warning as before it.
#[test]
fn st26_off_a_delta_answer_is_noticed() {
    let mut seen = Vec::new();
    for own in 0..2 {
        let (mut a, mut c, _) = s2();
        for _ in 0..own {
            submit(&mut c, "mine");
        }
        seen.push(c.data_lost());
        let body = answer(&mut a, &c);
        assert_eq!((len(&body), shown(&body, "carl")), (0, 3), "set-up");
        take(&mut c, "anna", &body);
        seen.push(c.data_lost());
        let next = submit(&mut c, "later");
        assert_eq!(number(&next), own + 1, "its numbering goes on");
        assert!(keys(&c).contains(&"later".to_string()), "the write is here");
        assert_eq!(c.replica_id(), "carl", "the name is kept");
    }
    let none = Value::Null;
    assert_eq!(
        seen,
        [none.clone(), lost("anna", 3, 0), none, lost("anna", 3, 1)]
    );
}

/// anna's next write was made after carl's three. From anna, or brought by bert: it is anna's version.
#[test]
fn st26_off_an_event_is_noticed() {
    let mut seen = Vec::new();
    for from in ["anna", "bert"] {
        let (mut a, mut c, _) = s2();
        submit(&mut c, "mine");
        let a1 = submit(&mut a, "a1");
        assert_eq!(shown(&a1, "carl"), 3, "set-up");
        take(&mut c, from, &a1);
        assert_eq!(c.progress().pending, 1, "it waits, as before");
        seen.push(c.data_lost());
    }
    assert_eq!(seen, [lost("anna", 3, 1), lost("anna", 3, 1)]);
}

#[test]
fn st26_off_a_delta_request_is_noticed() {
    let (a, mut c, _) = s2();
    submit(&mut c, "mine");
    let before = c.data_lost();
    let asked = a.frontier();
    assert_eq!(shown(&asked, "carl"), 3, "set-up");
    c.ops_since(asked).expect("a delta request is answered");
    assert_eq!([before, c.data_lost()], [Value::Null, lost("anna", 3, 1)]);
}

/// One of carl's old ops comes back alone, or all three in an answer bert made for another.
#[test]
fn st26_off_an_own_op_not_held_is_noticed() {
    let (mut a, mut c, old) = s2();
    take(&mut c, "bert", &old[1]);
    let alone = c.data_lost();
    let (_, mut c, _) = s2();
    let body = answer(&mut a, &open("dora", &["dora"]));
    assert_eq!(len(&body), 3, "set-up");
    take(&mut c, "anna", &body);
    assert_eq!(keys(&c), [""; 0], "an own op is dropped, as before");
    assert_eq!(
        [alone, c.data_lost()],
        [lost("bert", 2, 0), lost("anna", 3, 0)]
    );
}

/// carl used the old numbers again, so the counts agree, and only the old ops themselves tell.
#[test]
fn st26_off_an_own_op_under_a_number_used_again_is_noticed() {
    let mut seen = Vec::new();
    let again = || {
        let (a, mut c, old) = s2();
        let mine = ["x1", "x2", "x3"].map(|key| submit(&mut c, key));
        (a, c, old, mine)
    };
    let (_, mut c, old, mine) = again();
    for body in &mine {
        take(&mut c, "bert", body);
    }
    seen.push(c.data_lost());
    take(&mut c, "bert", &old[1]);
    seen.push(c.data_lost());
    let (mut a, mut c, ..) = again();
    let body = answer(&mut a, &open("dora", &["dora"]));
    assert_eq!((len(&body), shown(&body, "carl")), (3, 3), "set-up");
    take(&mut c, "anna", &body);
    seen.push(c.data_lost());
    assert_eq!(keys(&c), ["x1", "x2", "x3"], "what is here stays");
    assert_eq!(seen, [Value::Null, lost("bert", 2, 3), lost("anna", 3, 3)]);
}

/// A state carl saved after its second op is put back, and anna holds the third one too.
#[test]
fn st26_off_a_saved_state_that_is_too_old_is_noticed() {
    let (mut a, _, _) = s2();
    let mut before = carl();
    for key in ["c1", "c2"] {
        submit(&mut before, key);
    }
    let mut c = carl();
    put_back(&mut c, &mut before);
    let quiet = c.data_lost();
    let body = answer(&mut a, &c);
    take(&mut c, "anna", &body);
    assert_eq!([quiet, c.data_lost()], [Value::Null, lost("anna", 3, 2)]);
}

/// Two logs on one member table: carl wrote in one of them only.
#[test]
fn st26_off_only_the_log_concerned_warns() {
    fn run() -> [Value; 2] {
        let members = ["anna", "carl"].map(String::from);
        let both = |id: &str| {
            let mut f = factory();
            [LOG, OTHER].map(|log| f.open(log, id, &members))
        };
        let (mut a, mut old) = (both("anna"), both("carl"));
        for i in 0..2 {
            let opened = install(&mut a[i]);
            take(&mut old[i], "anna", &opened);
        }
        for key in ["c1", "c2", "c3"] {
            let body = submit(&mut old[0], key);
            take(&mut a[0], "carl", &body);
        }
        let mut c = both("carl");
        for i in [1, 0, 1] {
            let body = answer(&mut a[i], &c[i]);
            take(&mut c[i], "anna", &body);
        }
        c.map(|r| r.data_lost())
    }
    let lines = logged("st26_off_only_the_log_concerned_warns", || {
        run();
    });
    assert_eq!(run(), [lost("anna", 3, 0), Value::Null]);
    one_line(&lines, &[LOG, "peer anna", "shown 3", "own 0"]);
}

/// Every kind of frame, twice: one line.
#[test]
fn st26_off_resent_frames_warn_once() {
    fn run() -> Vec<Value> {
        let (mut a, mut c, old) = s2();
        submit(&mut c, "mine");
        let mut seen = Vec::new();
        for _ in 0..2 {
            let body = answer(&mut a, &c);
            take(&mut c, "anna", &body);
            seen.push(c.data_lost());
        }
        let a1 = submit(&mut a, "a1");
        for _ in 0..2 {
            take(&mut c, "anna", &a1);
            take(&mut c, "bert", &old[0]);
            c.ops_since(a.frontier()).expect("an answer");
            seen.push(c.data_lost());
        }
        seen
    }
    let lines = logged("st26_off_resent_frames_warn_once", || {
        run();
    });
    assert_eq!(run(), vec![lost("anna", 3, 1); 4]);
    one_line(&lines, &[LOG, "peer anna", "shown 3", "own 1"]);
}

/// bert holds two ops more than anna: the warning is updated, and no second line is logged.
#[test]
fn st26_off_the_warning_grows_with_the_count() {
    fn run() -> Vec<Value> {
        let (mut a, mut b, mut c) = (anna(), bert(), carl());
        writes(5, &mut [(&mut a, 3), (&mut b, 5)]);
        let mut seen = Vec::new();
        for _ in 0..2 {
            for peer in [&mut a, &mut b] {
                let body = answer(peer, &c);
                let from = peer.replica_id().to_string();
                take(&mut c, &from, &body);
                seen.push(c.data_lost());
            }
        }
        submit(&mut c, "mine");
        let b1 = submit(&mut b, "b1");
        take(&mut c, "bert", &b1);
        seen.push(c.data_lost());
        seen
    }
    let lines = logged("st26_off_the_warning_grows_with_the_count", || {
        run();
    });
    let five = lost("bert", 5, 0);
    let want = [
        lost("anna", 3, 0),
        five.clone(),
        five.clone(),
        five.clone(),
        five,
    ];
    assert_eq!(run(), want);
    one_line(&lines, &[LOG, "peer anna", "shown 3", "own 0"]);
}

// ------------------------------------------------------------------ off: no false alarm

/// "from" saves its state and "to", the same replica started again, takes it back (ST.24's route).
fn put_back(to: &mut impl ReplicaPort, from: &mut impl ReplicaPort) {
    let me = to.replica_id().to_string();
    let (snapshot, log): (Opaque, LogPayload) = from
        .state_transfer(&me)
        .expect("set-up: a model log can be saved")
        .expect("set-up: the state is made");
    to.adopt_transfer(&me, snapshot, log)
        .expect("set-up: the own state is adopted");
}

/// The answer to c's request, p's next write and p's own request, each handed to c.
fn every_frame(c: &mut impl ReplicaPort, p: &mut impl ReplicaPort, key: &str) {
    let from = p.replica_id().to_string();
    let body = answer(p, c);
    take(c, &from, &body);
    let event = submit(p, key);
    take(c, &from, &event);
    c.ops_since(p.frontier())
        .expect("a delta request is answered");
}

#[test]
fn st26_off_own_ops_on_their_way_are_no_warning() {
    let mut a = anna();
    let mut c = carl();
    let mut seen = Vec::new();
    let ops = ["c1", "c2", "c3"].map(|key| submit(&mut c, key));
    for (k, op) in ops.iter().enumerate() {
        every_frame(&mut c, &mut a, &format!("a{k}"));
        seen.push(c.data_lost());
        take(&mut a, "carl", op);
    }
    every_frame(&mut c, &mut a, "a9");
    seen.push(c.data_lost());
    assert_eq!(seen, vec![Value::Null; 4]);
}

/// carl's own ops come back while it holds them, alone and in an answer made with another member
/// table that names someone carl has not heard of; and again once everyone has folded them.
#[test]
fn st26_off_a_relayed_own_op_is_no_warning() {
    let mut seen = Vec::new();
    let (mut b, mut c) = (bert(), carl());
    let ops = ["c1", "c2", "c3"].map(|key| submit(&mut c, key));
    for op in &ops {
        take(&mut b, "carl", op);
    }
    let body = answer(&mut b, &open("dora", &["dora"]));
    assert_eq!(len(&body), 3, "set-up");
    for body in [&ops[1], &body, &rotated(&body, 1), &ops[2], &ops[0]] {
        take(&mut c, "bert", body);
        seen.push(c.data_lost());
    }

    let names = ["anna", "bert", "carl"];
    let mut peers = [anna(), bert(), carl()];
    let mut bodies = Vec::new();
    for round in 0..2 {
        for i in [2, 0, 1] {
            let body = submit(&mut peers[i], &format!("{}{round}", names[i]));
            for other in (0..3).filter(|other| *other != i) {
                take(&mut peers[other], names[i], &body);
            }
            bodies.push(body);
        }
    }
    for (peer, me) in peers.iter_mut().zip(names) {
        assert!(
            frontier_of(peer)[me] >= 1,
            "set-up: {me} folded its first op"
        );
        for body in &bodies {
            take(peer, "bert", body);
        }
        seen.push(peer.data_lost());
    }
    assert_eq!(seen, vec![Value::Null; 8]);
}

#[test]
fn st26_off_a_new_name_that_adopts_a_state_is_no_warning() {
    let (mut a, _, old) = s2();
    let mut d = open("dora", &["dora"]);
    transfer(&mut d, &mut a);
    let mut seen = vec![d.data_lost()];
    for op in &old {
        take(&mut d, "carl", op);
    }
    let d1 = submit(&mut d, "d1");
    take(&mut a, "dora", &d1);
    every_frame(&mut d, &mut a, "a1");
    seen.push(d.data_lost());
    assert_eq!(seen, [Value::Null, Value::Null]);
}

/// carl gets its own three ops back: from anna's state, or from the state it saved itself.
#[test]
fn st26_off_a_state_with_the_own_older_ops_is_no_warning() {
    let mut seen = Vec::new();
    for own_save in [false, true] {
        let (mut a, mut c, old) = s2();
        if own_save {
            let mut before = carl();
            for key in ["c1", "c2", "c3"] {
                submit(&mut before, key);
            }
            put_back(&mut c, &mut before);
        } else {
            transfer(&mut c, &mut a);
        }
        seen.push(c.data_lost());
        take(&mut c, "bert", &old[1]);
        every_frame(&mut c, &mut a, "a1");
        seen.push(c.data_lost());
        let c4 = submit(&mut c, "c4");
        assert_eq!(number(&c4), 4, "set-up: its numbering goes on");
        take(&mut a, "carl", &c4);
        every_frame(&mut c, &mut a, "a2");
        seen.push(c.data_lost());
    }
    assert_eq!(seen, vec![Value::Null; 6]);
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

/// ST.25's schedules (writes, deliveries, resent copies, pulls, state transfers, late joiners),
/// with each op also sent back to its author. Nobody loses anything: no replica ever warns.
#[test]
fn st26_off_schedules_without_a_loss_never_warn() {
    let (mut own_back, mut adopted) = (0, 0);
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
        let mut in_flight: Vec<(usize, usize, usize, Opaque)> = Vec::new();
        let mut fresh = vec![true; n];
        for step in 0..80 {
            let roll = rng.below(20);
            if roll < 8 || (in_flight.is_empty() && roll < 15) {
                let i = rng.below(n);
                fresh[i] = false;
                let body = submit(&mut ports[i], &format!("k{}", step % 7));
                for to in 0..n {
                    in_flight.push((to, (to + 1 + rng.below(n - 1)) % n, i, body.clone()));
                }
            } else if roll < 15 {
                let k = rng.below(in_flight.len());
                let (to, from, author, body) = match rng.below(4) {
                    0 => in_flight[k].clone(),
                    _ => in_flight.swap_remove(k),
                };
                own_back += usize::from(to == author);
                fresh[to] &= to == author;
                take(&mut ports[to], &names[from], &body);
            } else {
                let i = rng.below(n);
                let from = (i + 1 + rng.below(n - 1)) % n;
                if roll >= 17 && fresh[i] && !fresh[from] {
                    let [joiner, donor] = ports.get_disjoint_mut([i, from]).expect("two replicas");
                    transfer(joiner, donor);
                    fresh[i] = false;
                    adopted += 1;
                } else {
                    let since = ports[i].frontier();
                    let body = ports[from].ops_since(since).expect("an answer");
                    fresh[i] &= len(&body) == 0;
                    take(&mut ports[i], &names[from], &body);
                }
            }
            for port in &ports {
                let got = port.data_lost();
                if got != Value::Null {
                    failures.push(format!(
                        "seed {seed} step {step} {}: {got}",
                        port.replica_id()
                    ));
                }
            }
        }
    }
    assert_eq!((own_back, adopted), COUNTED, "own ops sent back, transfers");
    assert!(
        failures.is_empty(),
        "{} failures, the first: {:#?}",
        failures.len(),
        &failures[..failures.len().min(3)]
    );
}

const COUNTED: (usize, usize) = (365, 19);

// ------------------------------------------------------------------ lite and signed

impl Peer {
    fn data_lost(&self) -> Value {
        self.model.model().expect("a model log").data_lost()
    }

    /// The whole read-out of this log's gate.
    fn entry(&self) -> Value {
        self.gov.read_state()["admission"][LOG].clone()
    }
}

/// a, b, c and d are members; d never writes, so nobody folds. b opened the model, c wrote three ops
/// and b holds the first "has" of them.
struct Governed {
    history: Vec<Opaque>,
    opened: Opaque,
    b: Peer,
    /// The c that never restarted.
    c: Peer,
    old: Vec<Opaque>,
}

fn started(mode: Mode, who: &str, history: &[Opaque]) -> Peer {
    let mut peer = peer(mode, who);
    for op in history {
        g_take(&mut peer, op);
    }
    peer
}

fn session(mode: Mode, has: usize) -> Governed {
    let mut a = peer(mode, "a");
    let history: Vec<Opaque> = ["b", "c", "d"].map(|who| admit(&mut a, who)).to_vec();
    let (mut b, mut c) = (started(mode, "b", &history), started(mode, "c", &history));
    let opened = install(&mut b.model);
    take(&mut c.model, &b.id, &opened);
    let old = ["c1", "c2", "c3"]
        .map(|key| submit(&mut c.model, key))
        .to_vec();
    for op in &old[..has] {
        take(&mut b.model, &c.id, op);
    }
    assert!(
        b.frontier().values().all(|n| *n == 0),
        "set-up: b folded nothing"
    );
    Governed {
        history,
        opened,
        b,
        c,
        old,
    }
}

/// c, restarted empty under its name, with the governance ops; and the model opened when "open".
fn restarted(mode: Mode, g: &Governed, open: bool) -> Peer {
    let mut c = started(mode, "c", &g.history);
    if open {
        take(&mut c.model, &g.b.id, &g.opened);
    }
    c
}

/// The read-out has the warning, and nothing else of the entry moved.
fn read_out(c: &Peer, quiet: &Value, want: &Value, what: &str) {
    assert!(quiet.get("data_lost").is_none(), "{what}: no key before");
    let mut entry = c.entry();
    assert_eq!(entry["data_lost"], *want, "{what}: the read-out {entry}");
    entry.as_object_mut().expect("an entry").remove("data_lost");
    assert_eq!(entry, *quiet, "{what}: the rest of the entry");
    assert_eq!(c.admission(), ([0; 3], vec![]), "{what}: no decision");
}

/// b's next write, alone, and in the answer to c's request. The version that shows c's three ops is
/// in b's own signed event.
#[test]
fn st26_governed_a_members_event_is_noticed_and_shown() {
    let mut checks = Vec::new();
    for mode in MODES {
        for (own, in_answer) in [(0, false), (1, false), (0, true), (1, true)] {
            let mut g = session(mode, 3);
            let b1 = submit(&mut g.b.model, "b1");
            assert_eq!(shown(&b1, &g.c.id), 3, "set-up");
            let mut c = restarted(mode, &g, true);
            for _ in 0..own {
                submit(&mut c.model, "mine");
            }
            let (quiet, before) = (c.entry(), c.data_lost());
            let body = match in_answer {
                false => b1,
                true => answer(&mut g.b.model, &c.model),
            };
            take(&mut c.model, &g.b.id, &body);
            let next = submit(&mut c.model, "later");
            assert_eq!(number(&next), own + 1, "{mode:?}: a write is taken");
            checks.push((mode, own, in_answer, c, quiet, before, g.b.id.clone()));
        }
    }
    for (mode, own, in_answer, c, quiet, before, b) in checks {
        let what = format!("{mode:?}, own {own}, in an answer: {in_answer}");
        assert_eq!(before, Value::Null, "{what}");
        let want = lost(&b, 3, own);
        assert_eq!(c.data_lost(), want, "{what}");
        read_out(&c, &quiet, &want, &what);
    }
}

/// b's event brought by another: the one named is who wrote the version.
#[test]
fn st26_governed_the_peer_is_the_author_of_the_version() {
    let mut seen = Vec::new();
    let mut want = Vec::new();
    for mode in MODES {
        let mut g = session(mode, 3);
        let b1 = submit(&mut g.b.model, "b1");
        let mut c = restarted(mode, &g, true);
        take(&mut c.model, &id(mode, "d"), &b1);
        seen.push(c.data_lost());
        want.push(lost(&g.b.id, 3, 0));
    }
    assert_eq!(seen, want);
}

/// The version of an answer or of a request is not signed. Lite believes it; signed does not.
#[test]
fn st26_governed_an_unsigned_version_counts_under_lite_only() {
    let mut seen = Vec::new();
    let mut want = Vec::new();
    let mut quiet = Vec::new();
    for mode in MODES {
        for request in [false, true] {
            let mut g = session(mode, 3);
            let mut c = restarted(mode, &g, true);
            let before = c.entry();
            if request {
                let asked = g.b.model.frontier();
                assert_eq!(shown(&asked, &c.id), 3, "set-up");
                c.model.ops_since(asked).expect("a request is answered");
            } else {
                let body = answer(&mut g.b.model, &c.model);
                assert_eq!((len(&body), shown(&body, &c.id)), (0, 3), "set-up");
                take(&mut c.model, &g.b.id, &body);
            }
            seen.push(c.data_lost());
            want.push(match mode {
                Mode::Lite => lost(&g.b.id, 3, 0),
                Mode::Signed => Value::Null,
            });
            quiet.push((c, before));
        }
    }
    assert_eq!(
        seen, want,
        "lite answer, lite request, signed answer, signed request"
    );
    for ((c, before), want) in quiet.iter().zip(&want) {
        match want {
            Value::Null => assert_eq!(c.entry(), *before, "{:?}", c.mode),
            want => read_out(c, before, want, "lite"),
        }
    }
}

/// The part of the body that holds the one version to change, with c's entry at 99.
fn raised(version: &mut Value, id: &str) {
    let decoded: Version = decoded(version);
    let idx = decoded
        .resolver()
        .get(&ReplicaId::from(id))
        .expect("set-up: the table names c");
    let entries = version["entries"].as_array_mut().expect("entries");
    while entries.len() <= idx.0 {
        entries.push(0.into());
    }
    entries[idx.0] = 99.into();
}

/// Signed: none of these proves anything about c's ops. b's real event afterward does.
#[test]
fn st26_signed_unproven_claims_are_no_warning() {
    let mode = Mode::Signed;
    let mut g = session(mode, 3);
    let me = g.c.id.clone();
    let batch = answer(&mut g.b.model, &peer(mode, "d").model);
    let b1 = submit(&mut g.b.model, "b1");
    let sig = |body: &Opaque| body["payload"]["Governed"][1]["signature"].clone();
    let with_sig = |body: &Opaque, sig: Value| {
        let mut body = body.clone();
        body["payload"]["Governed"][1]["signature"] = sig;
        body
    };

    // A stranger: a's twin admitted x, which c has not heard.
    let mut fold = started(mode, "a", &g.history);
    let x_in = admit(&mut fold, "x");
    let mut x = started(mode, "x", &g.history);
    g_take(&mut x, &x_in);
    take(&mut x.model, &g.b.id, &g.opened);
    for op in &g.old {
        take(&mut x.model, &me, op);
    }
    let x1 = submit(&mut x.model, "x1");
    assert_eq!(shown(&x1, &me), 3, "set-up");

    let mut event_at_99 = b1.clone();
    raised(&mut event_at_99["payload"]["Governed"][0]["version"], &me);
    let mut batch_at_99 = answer(&mut session(mode, 0).b.model, &peer(mode, "d").model);
    assert_eq!(
        (len(&batch_at_99), shown(&batch_at_99, &me)),
        (1, 0),
        "set-up"
    );
    raised(
        &mut batch_at_99["payload"]["GovernedBatch"][0]["version"],
        &me,
    );
    let mut unsigned_batch = batch.clone();
    for cut in unsigned_batch["payload"]["GovernedBatch"][1]
        .as_array_mut()
        .expect("cuts")
    {
        cut.as_object_mut()
            .expect("a cut")
            .remove("signature")
            .expect("set-up: signed");
    }
    assert_eq!(
        len(&unsigned_batch),
        4,
        "set-up: the opening op and c's three"
    );
    let frames = [
        ("b's event, not signed", with_sig(&b1, Value::Null)),
        (
            "b's event under another's signature",
            with_sig(&b1, sig(&g.opened)),
        ),
        ("b's event, its version changed", event_at_99),
        ("a batch, its version changed", batch_at_99),
        ("an own op, not signed", with_sig(&g.old[2], Value::Null)),
        (
            "an own op under another's signature",
            with_sig(&g.old[2], sig(&g.old[1])),
        ),
        ("a batch with own ops, not signed", unsigned_batch),
        ("a stranger's event", x1),
    ];
    let mut seen = Vec::new();
    for (what, frame) in &frames {
        for own in [0, 3] {
            let mut c = restarted(mode, &g, true);
            for k in 0..own {
                submit(&mut c.model, &format!("mine{k}"));
            }
            take(&mut c.model, &g.b.id, frame);
            seen.push((format!("{what}, own {own}"), c.data_lost()));
            if own == 0 {
                take(&mut c.model, &g.b.id, &b1);
                assert_eq!(number(&submit(&mut c.model, "later")), 1, "{what}");
                seen.push((format!("{what}, then b1"), c.data_lost()));
            }
        }
    }
    for (what, got) in seen {
        let want = match what.ends_with("then b1") {
            true => lost(&g.b.id, 3, 0),
            false => Value::Null,
        };
        assert_eq!(got, want, "{what}");
    }
}

/// c's old op comes back signed by c: alone, in an answer, and under a number c used again. c's
/// own op that it holds says nothing.
#[test]
fn st26_governed_an_own_op_not_held_is_noticed() {
    let mut seen = Vec::new();
    let mut want = Vec::new();
    for mode in MODES {
        let mut g = session(mode, 3);
        let b = g.b.id.clone();
        let body = answer(&mut g.b.model, &peer(mode, "d").model);
        assert_eq!(len(&body), 4, "set-up: the opening op and c's three");
        let mut check = |own: usize, frames: &[&Opaque], expect: Value| {
            let mut c = restarted(mode, &g, true);
            for k in 0..own {
                let mine = submit(&mut c.model, &format!("mine{k}"));
                take(&mut c.model, &b, &mine);
            }
            let quiet = c.data_lost();
            for frame in frames {
                take(&mut c.model, &b, frame);
            }
            seen.push((mode, own, quiet, c.data_lost()));
            want.push((mode, own, Value::Null, expect));
        };
        check(0, &[&g.old[1]], lost(&b, 2, 0));
        check(1, &[&g.old[1]], lost(&b, 2, 1));
        check(3, &[&g.old[1]], lost(&b, 2, 3));
        check(0, &[&body], lost(&b, 3, 0));
        check(3, &[&body], lost(&b, 3, 3));
        check(3, &[&g.old[0], &g.old[0]], lost(&b, 1, 3));
    }
    assert_eq!(seen, want);
}

/// c restarts without its governance ops too: b's event is held, and judged when they arrive.
#[test]
fn st26_governed_a_held_event_is_noticed_when_it_is_admitted() {
    let mut seen = Vec::new();
    let mut want = Vec::new();
    for mode in MODES {
        let mut g = session(mode, 3);
        let b1 = submit(&mut g.b.model, "b1");
        let mut c = peer(mode, "c");
        take(&mut c.model, &g.b.id, &b1);
        assert_eq!(c.admission().0, [1, 0, 0], "set-up: held");
        if mode == Mode::Signed {
            seen.push(c.data_lost());
            want.push(Value::Null);
        }
        for op in &g.history {
            g_take(&mut c, op);
        }
        assert_eq!(c.admission().0, [0, 0, 0], "set-up: released");
        seen.push(c.data_lost());
        seen.push(c.entry()["data_lost"].clone());
        want.extend(vec![lost(&g.b.id, 3, 0); 2]);
    }
    assert_eq!(seen, want);
}

#[test]
fn st26_governed_resent_frames_warn_once() {
    fn run(mode: Mode) -> (Value, String) {
        let mut g = session(mode, 3);
        let b1 = submit(&mut g.b.model, "b1");
        let mut c = restarted(mode, &g, true);
        for _ in 0..2 {
            take(&mut c.model, &g.b.id, &b1);
            take(&mut c.model, &g.b.id, &g.old[0]);
            let body = answer(&mut g.b.model, &c.model);
            take(&mut c.model, &g.b.id, &body);
        }
        (c.data_lost(), g.b.id)
    }
    let lines = logged("st26_governed_resent_frames_warn_once", || {
        for mode in MODES {
            run(mode);
        }
    });
    assert_eq!(lines.len(), 2, "one per mode: {lines:?}");
    for (mode, line) in MODES.into_iter().zip(lines) {
        let (got, b) = run(mode);
        assert_eq!(got, lost(&b, 3, 0), "{mode:?}");
        one_line(&[line], &[LOG, &format!("peer {b}"), "shown 3", "own 0"]);
    }
}

/// A normal c, a fresh d, and a c that got its own three ops back, from b's state or its own.
#[test]
fn st26_governed_normal_replicas_never_warn() {
    let mut seen = Vec::new();
    for mode in MODES {
        // c's latest ops are on their way; then they come back from b.
        let mut g = session(mode, 1);
        every_frame(&mut g.c.model, &mut g.b.model, "b1");
        seen.push((mode, "on their way", g.c.data_lost()));
        for op in &g.old[1..] {
            take(&mut g.b.model, &g.c.id, op);
        }
        let body = answer(&mut g.b.model, &peer(mode, "d").model);
        assert_eq!(len(&body), 5, "set-up: b's two and c's three");
        for body in [&g.old[1], &body, &g.old[0]] {
            take(&mut g.c.model, &g.b.id, body);
        }
        every_frame(&mut g.c.model, &mut g.b.model, "b2");
        seen.push((mode, "relayed", g.c.data_lost()));

        let mut g = session(mode, 3);
        let mut d = started(mode, "d", &g.history);
        transfer(&mut d.model, &mut g.b.model);
        for op in &g.old {
            take(&mut d.model, &g.c.id, op);
        }
        every_frame(&mut d.model, &mut g.b.model, "b1");
        seen.push((mode, "a new name", d.data_lost()));

        for own_save in [false, true] {
            let mut g = session(mode, 3);
            let mut c = restarted(mode, &g, false);
            if own_save {
                put_back(&mut c.model, &mut g.c.model);
            } else {
                transfer(&mut c.model, &mut g.b.model);
            }
            take(&mut c.model, &g.b.id, &g.old[1]);
            every_frame(&mut c.model, &mut g.b.model, "b1");
            let c4 = submit(&mut c.model, "c4");
            assert_eq!(number(&c4), 4, "set-up: its numbering goes on");
            take(&mut g.b.model, &c.id, &c4);
            every_frame(&mut c.model, &mut g.b.model, "b2");
            seen.push((mode, "its own ops back", c.data_lost()));
            let entry = c.entry();
            assert!(entry.get("data_lost").is_none(), "{mode:?}: {entry}");
        }
    }
    for (mode, what, got) in seen {
        assert_eq!(got, Value::Null, "{mode:?}, {what}");
    }
}
