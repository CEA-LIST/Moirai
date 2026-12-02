//! GV.00 part 2 (vault spec/items/GV.00.md): the bytes moirai-netstack-interp's port puts out for
//! a fixed op script equal the bytes it put out at model-store 112289a, line for line, with
//! MOIRAI_GOVERNANCE unset and set to "off" (the gate runs this file under both). Each line of
//! gv00/port-bytes-112289a.txt is "<label>\t<bytes>", the bytes being serde_json::to_vec of what
//! the port returned (submit, frontier, ops_since, batch_body, state_transfer's snapshot and log),
//! as the node puts them in a frame body; reads, members and each replica's stability counters (their
//! Debug text, no mask set) close the script. GV00_RECORD=<file>
//! writes this run's lines to that file as well (how the fixture was made, at 112289a).

#[path = "nw31p/common.rs"]
mod common;

use common::{LOG, MEMBERS, json, open_op, put};
use moirai_netstack::{LogId, ReplicaFactory, ReplicaPort};

const FIXTURE: &str = include_str!("gv00/port-bytes-112289a.txt");

fn bytes(value: &impl serde::Serialize) -> String {
    String::from_utf8(serde_json::to_vec(value).expect("a port value serializes"))
        .expect("JSON is UTF-8")
}

fn script() -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut line = |label: &str, text: String| out.push(format!("{label}\t{text}"));
    let log = LogId::parse(LOG).expect("a log id");
    let members: Vec<String> = MEMBERS.iter().map(|m| m.to_string()).collect();
    let mut factory = moirai_netstack_interp::factory();
    let mut ann = factory.open(LOG, "ann", &members);
    let mut bob = factory.open(LOG, "bob", &members);
    let mut cy = factory.open(LOG, "cy", &members);
    line("frontier fresh ann", bytes(&ann.frontier()));
    let install = ann.submit(json(&open_op())).expect("ann takes the Install");
    line("submit install ann", bytes(&install));
    bob.apply_remote("ann", install)
        .expect("bob takes the Install");
    let e1 = ann.submit(json(&put("k1", 'a'))).expect("ann writes k1");
    line("submit k1 ann", bytes(&e1));
    let e2 = bob.submit(json(&put("k2", 'b'))).expect("bob writes k2");
    line("submit k2 bob", bytes(&e2));
    let (applied, refusal, events) =
        bob.submit_batch(vec![json(&put("k3", 'c')), json(&put("k4", 'd'))]);
    assert_eq!((applied, refusal), (2, None), "set-up: bob's batch");
    let batch = bob.batch_body(&log, &events);
    line("batch_body submit_batch bob", bytes(&batch));
    line("batch_body empty bob", bytes(&bob.batch_body(&log, &[])));
    bob.apply_remote("ann", e1).expect("bob takes k1");
    ann.apply_remote("bob", e2).expect("ann takes k2");
    let frontier_bob = bob.sync_body(&log);
    line("sync_body bob", bytes(&frontier_bob));
    let answer = ann
        .ops_since(bob.frontier_in(&frontier_bob))
        .expect("ann answers bob");
    line("ops_since bob at ann", bytes(&answer));
    line(
        "batch_body ops_since ann",
        bytes(&ann.batch_body(&log, std::slice::from_ref(&answer))),
    );
    ann.apply_remote("bob", batch).expect("ann takes the batch");
    for (who, r) in [("ann", &ann), ("bob", &bob)] {
        line(&format!("frontier {who}"), bytes(&r.frontier()));
    }
    let since_cy = cy.frontier();
    line(
        "ops_since fresh cy at ann",
        bytes(&ann.ops_since(since_cy).expect("ann answers cy")),
    );
    let (snapshot, log_payload) = ann
        .state_transfer("cy")
        .expect("ann offers a transfer")
        .expect("ann's transfer");
    line("state_transfer snapshot ann for cy", bytes(&snapshot));
    line("state_transfer log ann for cy", bytes(&log_payload));
    cy.adopt_transfer("ann", snapshot, log_payload)
        .expect("cy adopts");
    let e5 = cy.submit(json(&put("k5", 'e'))).expect("cy writes k5");
    line("submit k5 cy", bytes(&e5));
    ann.apply_remote("cy", e5).expect("ann takes k5");
    for (who, r) in [("ann", &ann), ("bob", &bob), ("cy", &cy)] {
        line(&format!("frontier end {who}"), bytes(&r.frontier()));
        line(&format!("read_state {who}"), bytes(&r.read_state()));
        line(&format!("members {who}"), bytes(&r.members()));
        line(
            &format!("stability {who}"),
            format!("{:?}", r.model().tcsb().stability()),
        );
    }
    out
}

#[test]
fn gv00_port_bytes_equal_112289a() {
    let got = script();
    if let Ok(path) = std::env::var("GV00_RECORD") {
        std::fs::write(&path, got.join("\n") + "\n").expect("GV00_RECORD is writable");
    }
    let want: Vec<&str> = FIXTURE.lines().collect();
    assert!(
        want.len() > 20,
        "set-up: the fixture has {} lines",
        want.len()
    );
    for (i, (g, w)) in got.iter().zip(&want).enumerate() {
        if g != w {
            let label = w.split('\t').next().unwrap_or("");
            panic!(
                "line {i} ({label}) differs from 112289a's:\n got  {}\n want {}",
                &g[..g.len().min(800)],
                &w[..w.len().min(800)]
            );
        }
    }
    assert_eq!(got.len(), want.len(), "the script's line count");
}
