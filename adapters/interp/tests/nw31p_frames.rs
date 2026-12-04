//! NW.31p oracle, part F (vault spec/items/NW.31p.md): the frames an
//! interpreted-model node on the netstack library sends equal, as JSON values
//! (key order inside payload objects is not wire v1, NW.31y; a deflated log is
//! compared inflated), the frames model_node's own node code sends for the
//! same script, and every
//! read equals the reference's at each checkpoint (the worlds: nw31p/world.rs).
//!
//! The candidate is `Node` over `moirai_netstack_interp::factory()`, which
//! opens empty logs as model_node hosts one before its `Install` arrives. No
//! answerer is given a frontier showing a lead it lacks, so the ask-back
//! (NW.31m) never fires on either side.
//!
//! Round 2 adds a script whose joiner is in no member table when it asks for
//! the transfer, so the donor must admit it before taking the snapshot, as
//! GenericNode's state_response_for does.

#[path = "nw31p/common.rs"]
mod common;
#[path = "nw31p/net.rs"]
mod net;
#[path = "nw31p/world.rs"]
mod world;

use common::{LOG, MEMBERS, OTHER, open_op, put};
use serde_json::Value;
use world::{
    Candidate, Line, Reference, Spec, World, assert_same, deliver, hello, kinds, read,
    state_request, take,
};

static THREE: [(&str, &[&str]); 3] = [("ann", &MEMBERS), ("bob", &MEMBERS), ("cy", &MEMBERS)];
static PAIR: [&str; 2] = ["ann", "bob"];
static JOINER: [(&str, &[&str]); 3] = [("ann", &PAIR), ("bob", &PAIR), ("dee", &["dee"])];

/// The round 1 script, on one world; every frame sent and every read it takes.
fn transcript(w: &mut dyn World) -> Vec<Line> {
    let mut t: Vec<Line> = Vec::new();
    // ann opens the model; bob takes the Install, cy stays fresh.
    w.apply(0, &open_op());
    let install = take(w, &mut t, "install", 0);
    deliver(w, 0, 1, &install);
    take(w, &mut t, "install taken", 1);
    // Concurrent writes, one Event each, then a two-op batch at bob.
    w.apply(0, &put("k1", 'a'));
    let e1 = take(w, &mut t, "op", 0);
    w.apply(1, &put("k2", 'b'));
    let e2 = take(w, &mut t, "op", 1);
    w.batch(1, &[put("k3", 'c'), put("k4", 'd')]);
    let b1 = take(w, &mut t, "batch", 1);
    deliver(w, 0, 1, &e1);
    deliver(w, 1, 0, &e2);
    deliver(w, 1, 0, &b1);
    take(w, &mut t, "ops taken", 0);
    take(w, &mut t, "ops taken", 1);
    // bob hears ann's Hello and asks her for a delta; she answers.
    w.handle(1, "ann", &hello("ann"));
    let sync = take(w, &mut t, "sync request", 1);
    deliver(w, 1, 0, &sync);
    let answer = take(w, &mut t, "sync answer", 0);
    deliver(w, 0, 1, &answer);
    take(w, &mut t, "sync answer taken", 1);
    read(w, &mut t, "read", 0);
    read(w, &mut t, "read", 1);
    // cy, fresh, asks ann for a state transfer and adopts it.
    w.ask(2, "ann");
    w.handle(0, "cy", &state_request("cy", LOG));
    let transfer = take(w, &mut t, "state response", 0);
    deliver(w, 0, 2, &transfer);
    let after = take(w, &mut t, "state adopted", 2);
    read(w, &mut t, "read after transfer", 2);
    deliver(w, 2, 0, &after);
    let answer = take(w, &mut t, "joiner sync answer", 0);
    deliver(w, 0, 2, &answer);
    take(w, &mut t, "joiner sync answer taken", 2);
    // The joiner writes; its Event reaches ann and bob.
    w.apply(2, &put("k5", 'e'));
    let e5 = take(w, &mut t, "joiner op", 2);
    deliver(w, 2, 0, &e5);
    deliver(w, 2, 1, &e5);
    take(w, &mut t, "joiner op taken", 0);
    take(w, &mut t, "joiner op taken", 1);
    for i in 0..3 {
        read(w, &mut t, "read at the end", i);
    }
    // Refusals: a returning member, and a log ann does not host.
    w.handle(0, "bob", &state_request("bob", LOG));
    take(w, &mut t, "returning member", 0);
    w.handle(0, "bob", &state_request("dee", OTHER));
    take(w, &mut t, "foreign log", 0);
    t
}

/// ann and bob share a table; dee, in none, joins by state transfer, then
/// every node writes once and every write reaches the two others.
fn joiner_transcript(w: &mut dyn World) -> Vec<Line> {
    let mut t: Vec<Line> = Vec::new();
    w.apply(0, &open_op());
    let install = take(w, &mut t, "install", 0);
    deliver(w, 0, 1, &install);
    take(w, &mut t, "install taken", 1);
    w.apply(0, &put("k1", 'a'));
    let e1 = take(w, &mut t, "op", 0);
    w.apply(1, &put("k2", 'b'));
    let e2 = take(w, &mut t, "op", 1);
    deliver(w, 0, 1, &e1);
    deliver(w, 1, 0, &e2);
    take(w, &mut t, "ops taken", 0);
    take(w, &mut t, "ops taken", 1);
    w.ask(2, "ann");
    w.handle(0, "dee", &state_request("dee", LOG));
    let transfer = take(w, &mut t, "state response", 0);
    deliver(w, 0, 2, &transfer);
    let after = take(w, &mut t, "state adopted", 2);
    read(w, &mut t, "read after transfer", 2);
    deliver(w, 2, 0, &after);
    let answer = take(w, &mut t, "joiner sync answer", 0);
    deliver(w, 0, 2, &answer);
    take(w, &mut t, "joiner sync answer taken", 2);
    for (i, (key, ch)) in [(0, ("k3", 'c')), (2, ("k5", 'e')), (1, ("k6", 'f'))] {
        w.apply(i, &put(key, ch));
        let sent = take(w, &mut t, "write", i);
        for j in (0..3).filter(|&j| j != i) {
            deliver(w, i, j, &sent);
            take(w, &mut t, "write taken", j);
        }
    }
    for i in 0..3 {
        read(w, &mut t, "read at the end", i);
    }
    t
}

/// NW.48 (Cam, 2026-12-02): the answer that a log is not hosted carries the
/// log asked for, where model_node's node code put the donor's own. Only that
/// field of the reference's "foreign log" frame changes.
fn the_asked_log(mut t: Vec<Line>) -> Vec<Line> {
    let mut n = 0;
    for (step, _, sent) in &mut t {
        if step == "foreign log" {
            for frame in sent.as_array_mut().expect("the frames sent") {
                assert_eq!(frame[1]["type"], "StateUnavailable", "set-up: {frame}");
                frame[1]["log_id"] = Value::from(OTHER);
                n += 1;
            }
        }
    }
    assert_eq!(n, 1, "set-up: one answer for the foreign log");
    t
}

fn run(spec: &Spec, script: fn(&mut dyn World) -> Vec<Line>) -> (Vec<Line>, Vec<Line>) {
    let mut r = Reference::with(spec);
    let reference = script(&mut r);
    assert_eq!(
        r.dropped,
        Vec::<String>::new(),
        "set-up: the reference decodes every frame"
    );
    let candidate = script(&mut Candidate::with(moirai_netstack_interp::factory, spec));
    (reference, candidate)
}

#[test]
fn nw31p_frames_and_reads_equal_model_node() {
    let (reference, candidate) = run(&THREE, transcript);
    // Set-up: the script reaches every frame type it means to compare.
    assert_eq!(
        kinds(&reference),
        [
            "Batch",
            "Event",
            "StateResponse",
            "StateUnavailable",
            "SyncRequest"
        ],
        "set-up: the reference transcript"
    );
    assert_same(&candidate, &the_asked_log(reference));
}

#[test]
fn nw31p_frames_joiner_outside_members_equal_model_node() {
    let (reference, candidate) = run(&JOINER, joiner_transcript);
    // Set-up: the reference's snapshot names dee, whom no table held before.
    let snapshot_names_dee = reference
        .iter()
        .filter(|(step, _, _)| step == "state response")
        .filter_map(|(_, _, sent)| sent.get(0)?.get(1))
        .any(|frame| frame["snapshot"].to_string().contains("\"dee\""));
    assert!(
        snapshot_names_dee,
        "set-up: the reference's snapshot names the joiner"
    );
    assert_same(&candidate, &reference);
}
