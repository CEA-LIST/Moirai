//! DT.164a5a oracle (spec: cea-cdrt-knowledge/spec/items/DT.164a5a.md), check III-1 of
//! 388715b's `moirai-governance/tests/dt12a_slice.rs` (`dt12a_iii_readdressed_operation_is_not_delivered`),
//! moved here by the port design's T-D1 (spec/items/DT.164a-port-design.md, section 3.3):
//! model-store's protocol message carries no log id, so a frame is re-addressed in the
//! network envelope, as a peer on the path does it, by editing the line's `log_id`.
//! Same world as 388715b's III: dt-alice and dt-bob, members, each hosting F1 and F2
//! governed; dt-alice's second F1 operation, causally ready at dt-bob's F2, re-addressed
//! to F2. III-1 is 388715b's predicate: F2 at dt-bob delivers nothing new and its value
//! is unchanged. Ground truth: this file passes on a git archive of 388715b
//! (`tests/dt164/a5a/check.sh` step REF).
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-network --test dt12a_iii1_node -- --show-output
//! ```

#[path = "dt13_common/mod.rs"]
mod dt13_common;

use dt13_common::*;

/// The one model frame among `sent`, as a line.
fn model_line(sent: &[Sent], ctx: &str) -> String {
    let lines: Vec<&Sent> = sent
        .iter()
        .filter(|s| matches!(s.kind().as_str(), "Event" | "Batch"))
        .collect();
    if lines.len() != 1 {
        harness_error(
            ctx,
            format!("one model frame expected, {} written", lines.len()),
        );
    }
    lines[0].line.clone()
}

#[test]
fn dt12a_iii_readdressed_operation_is_not_delivered() {
    let gov = roster(&[ALICE, BOB]);
    let mut alice = Peer::governed(ALICE, &gov, &f1(), &[]);
    alice.host(&f2());
    let mut bob = Peer::governed(BOB, &gov, &f1(), &[]);
    bob.host(&f2());
    let mut c = Checks::new("iii1");

    for (log, value) in [(f1(), 101), (f2(), 151)] {
        let result = alice.write(&log, &[value]);
        if !applied(&result) {
            harness_error("iii1", describe(&result));
        }
        let sent = alice.take();
        bob.hand(&alice.id.clone(), &sent);
    }
    if bob.delivered_values(&f1()) != [101] || bob.delivered_values(&f2()) != [151] {
        harness_error(
            "iii1",
            format!(
                "dt-bob holds dt-alice's first operation in each log: F1 {:?}, F2 {:?}",
                bob.delivered_values(&f1()),
                bob.delivered_values(&f2())
            ),
        );
    }
    let result = alice.write(&f1(), &[102]);
    if !applied(&result) {
        harness_error("iii1", describe(&result));
    }
    let genuine = model_line(&alice.take(), "iii1");

    let before_delivered = bob.delivered_values(&f2());
    let before_value = bob.value(&f2());
    let readdressed = retarget(&genuine, &f1(), &f2());
    if bob.offer(&alice.id.clone(), &readdressed).is_err() {
        harness_error("iii1", "the re-addressed line decodes as a frame");
    }
    c.check(
        "III-1",
        bob.times(&f2(), 102) == 0
            && bob.delivered_values(&f2()) == before_delivered
            && bob.value(&f2()) == before_value,
        format!(
            "F2 at dt-bob after the re-addressed frame: delivered {:?}, value {:?}",
            bob.delivered_values(&f2()),
            bob.value(&f2())
        ),
    );
    c.report(
        "III-1-held",
        format!("F2 at dt-bob holds {} operation(s)", bob.held(&f2())),
    );
    c.finish();
}
