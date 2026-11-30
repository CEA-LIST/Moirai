//! NW.37 end to end (vault spec/items/NW.37.md): two discovery-only nodes
//! never both join as the first node of their session and diverge.
//! tests/nw37/gate.sh builds this file beside nw35.rs, NW.35's e2e
//! (tests/nw35/e2e.rs) with its //! lines dropped and its main renamed, and
//! this file uses its helpers (Run, Up, spawn, until, http, join_refusal,
//! lone_first_node). NW37_NODE_BIN is tests/nw31k/node.rs built with the
//! start crate's bootnode feature, NW37_BOOTNODE_BIN this lane's
//! moirai-bootnode; the gate runs this binary in a network namespace with only
//! loopback. RECONCILE_SECS is 1, every wait 30 s.
//!
//! Schedules, each trial printed "NW37 <schedule> trial <i> PASS|FAIL: <why>",
//! then "NW37 <schedule> PASS|FAIL <passed>/<trials>":
//! - race_first (10 trials): a and b start at the same moment against a fresh
//!   bootnode; each writes once accepted; both serve a1, b1 within 30 s.
//! - race_first_forced (3): a, alone, writes a1; the bootnode restarts empty
//!   and a is held (SIGSTOP) just before its next re-registration; b starts,
//!   registers (its first roster names no other peer) and tries b1 once; a
//!   continues; b writes b1 once accepted; both serve a1, b1 within 30 s.
//! - bootnode_restart (3): a and b write and serve a1, b1; the bootnode
//!   restarts empty and a and b are each held just before their next
//!   re-registration; c starts, registers and tries c1 once; a and b continue;
//!   c writes c1 once accepted; all three serve a1, b1, c1 within 30 s.
//! - lone_first (1): NW.35's lone_first_node, a write accepted within 5 s.
//! Every refusal on the way must name the join (join_refusal). Facts to
//! NW37_FACTS. Exit 0 when every trial passes (last line "NW37 E2E OK"), 1
//! when one fails, 2 on a set-up failure ("set-up:").
#![allow(dead_code)]

include!("nw35.rs");

/// The node's first log line that says how it joined, or null.
fn joined(node: &Up) -> Value {
    node.proc_
        .text()
        .lines()
        .find(|l| l.contains("joined:"))
        .map_or(Value::Null, |l| json!(l))
}

fn registered(run: &Run, ids: &[&str]) -> Result<(), String> {
    until(Duration::from_secs(10), || {
        let r = run.roster()?;
        match ids.iter().find(|id| !r.iter().any(|p| p == *id)) {
            Some(id) => Err(format!("roster {r:?} lacks {id}")),
            None => Ok(()),
        }
    })
    .map_err(|e| format!("set-up: {e}"))
}

fn failures(node: &Up) -> usize {
    node.proc_.text().matches("bootnode register failed").count()
}

/// With the bootnode down: wait for the node's next failed registration, then
/// stop it 900 ms later, inside the 1 s sleep before its next one (each sleep
/// is ten 100 ms naps), so on SIGCONT it registers within about 100 ms.
fn hold_before_register(node: &Up) -> Result<(), String> {
    let seen = failures(node);
    until(Duration::from_secs(5), || {
        if failures(node) > seen {
            Ok(())
        } else {
            Err(format!("{} logged no failed registration", node.id))
        }
    })
    .map_err(|e| format!("set-up: {e}"))?;
    thread::sleep(Duration::from_millis(900));
    node.proc_.signal("-STOP")
}

fn restart(run: &Run, boot: &mut Proc, name: &str, held: &[&Up]) -> Result<Proc, String> {
    let _ = boot.child.kill();
    let _ = boot.child.wait();
    for node in held {
        hold_before_register(node)?;
    }
    run.bootnode(name)
}

/// The joiner registers (its first roster names nobody: every peer is held),
/// tries `key` once 200 ms later, the held peers continue, and the joiner
/// writes `key` once accepted. Records how long the peers took to register.
fn join_after_restart(run: &mut Run, joiner: &Up, key: &str, held: &[&Up]) -> Result<(), String> {
    registered(run, &[joiner.id])?;
    let since = Instant::now();
    thread::sleep(Duration::from_millis(200));
    let (first, answer) = run.try_write(joiner, key)?;
    for node in held {
        node.proc_.signal("-CONT")?;
    }
    let ids: Vec<&str> = held.iter().map(|n| n.id).collect();
    registered(run, &ids)?;
    run.facts.insert(
        format!("{}_first_try", joiner.id),
        json!({ "success": first, "answer": answer }),
    );
    run.facts.insert(
        "peers_registered_ms_after_joiner".into(),
        json!(since.elapsed().as_millis() as u64),
    );
    if !first {
        join_refusal(joiner, &answer)?;
        run.write(joiner, key)?;
    }
    Ok(())
}

fn note_joins(run: &mut Run, nodes: &[&Up]) {
    for n in nodes {
        run.facts.insert(format!("{}_joined", n.id), joined(n));
    }
}

fn race_first(run: &mut Run) -> Result<(), String> {
    let _boot = run.bootnode("bootnode")?;
    let both = {
        let r: &Run = run;
        thread::scope(|s| {
            let a = s.spawn(|| r.start("a", &[]));
            let b = s.spawn(|| r.start("b", &[]));
            (a.join(), b.join())
        })
    };
    let (Ok(a), Ok(b)) = both else {
        return Err("set-up: a start thread panicked".into());
    };
    let (a, b) = (a?, b?);
    let out = run
        .write(&a, "a1")
        .and_then(|_| run.write(&b, "b1"))
        .and_then(|_| run.converge(&[&a, &b], &["a1", "b1"]));
    note_joins(run, &[&a, &b]);
    out
}

fn race_first_forced(run: &mut Run) -> Result<(), String> {
    let mut boot = run.bootnode("bootnode")?;
    let a = run.start("a", &[])?;
    run.write(&a, "a1")?;
    let _boot = restart(run, &mut boot, "bootnode-again", &[&a])?;
    let b = run.start("b", &[])?;
    let out = join_after_restart(run, &b, "b1", &[&a])
        .and_then(|_| run.converge(&[&a, &b], &["a1", "b1"]));
    note_joins(run, &[&a, &b]);
    out
}

fn bootnode_restart(run: &mut Run) -> Result<(), String> {
    let mut boot = run.bootnode("bootnode")?;
    let (a, b) = (run.start("a", &[])?, run.start("b", &[])?);
    run.write(&a, "a1")?;
    run.write(&b, "b1")?;
    run.converge(&[&a, &b], &["a1", "b1"])?;
    let _boot = restart(run, &mut boot, "bootnode-again", &[&a, &b])?;
    let c = run.start("c", &[])?;
    let out = join_after_restart(run, &c, "c1", &[&a, &b])
        .and_then(|_| run.converge(&[&a, &b, &c], &["a1", "b1", "c1"]));
    note_joins(run, &[&a, &b, &c]);
    out
}

fn main() {
    let (bin, boot_bin, dir, facts_path) = (
        var("NW37_NODE_BIN"),
        var("NW37_BOOTNODE_BIN"),
        var("NW37_DIR"),
        var("NW37_FACTS"),
    );
    let schedules: [(&str, Schedule, usize); 4] = [
        ("race_first", race_first, 10),
        ("race_first_forced", race_first_forced, 3),
        ("bootnode_restart", bootnode_restart, 3),
        ("lone_first", lone_first_node, 1),
    ];
    let (mut all, mut failed) = (Map::new(), false);
    for (name, f, trials) in schedules {
        let mut passed = 0;
        for i in 0..trials {
            let mut run = Run {
                bin: bin.clone(),
                boot_bin: boot_bin.clone(),
                dir: dir.join(format!("{name}-{i}")),
                boot_port: free_port(),
                facts: Map::new(),
            };
            let started = Instant::now();
            let verdict = f(&mut run);
            let mut facts = run.facts;
            facts.insert("seconds".into(), json!(started.elapsed().as_secs()));
            match &verdict {
                Ok(()) => {
                    passed += 1;
                    println!("NW37 {name} trial {i} PASS");
                }
                Err(why) if why.starts_with("set-up:") => {
                    println!("NW37 {name} trial {i} SETUP: {why}");
                    std::process::exit(2);
                }
                Err(why) => println!("NW37 {name} trial {i} FAIL: {why}"),
            }
            facts.insert(
                "verdict".into(),
                json!(verdict.err().unwrap_or_else(|| "PASS".into())),
            );
            all.insert(format!("{name}-{i}"), Value::Object(facts));
        }
        let ok = passed == trials;
        failed |= !ok;
        println!("NW37 {name} {} {passed}/{trials}", if ok { "PASS" } else { "FAIL" });
    }
    let text = serde_json::to_string_pretty(&Value::Object(all)).expect("facts serialize");
    fs::write(&facts_path, text).unwrap_or_else(|e| panic!("set-up: {e}"));
    if failed {
        std::process::exit(1);
    }
    println!("NW37 E2E OK");
}
