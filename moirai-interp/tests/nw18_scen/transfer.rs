//! NW.18, P3: DT.14's transfer case (`dt14_transfer_cases`,
//! `dt14_governed_nodes_l3.rs:921-1099@08b6791`) on a row's transport (vault
//! `spec/items/NW.18.md`, section 5). The case below is DT.14's, copied line
//! for line with four changes and no other: each node also gets the row's
//! transport variables (`Transport::node_env`: none on TCP; on Zenoh
//! `MOIRAI_TRANSPORT=zenoh`, peer mode with the same `PEERS`); DT.14's forger
//! is the row's donor (`Transport::donor`: on TCP DT.14's `Forger`; on Zenoh
//! `nw18z::RawDonor`, a raw Zenoh session standing for K_bob at dt-carol only,
//! answering the same unsigned frame); T-UP also requires every node started
//! to be witnessed on the row's transport under its principal; and after
//! T-F1 an instrument line records that only dt-carol sees the donor. Every
//! check id and condition is DT.14's.
//!
//! DT.171: re-pointed to the model store (GV.11): refused transfers are read from
//! `admission[<log>].transfers` on GET /api/governance, TI-2 expects GV.11's
//! `bad_signature` (no nonce on this line), and the forger speaks moirai-netstack's wire.
#![allow(dead_code)]

use std::{
    path::Path,
    thread,
    time::{Duration, Instant},
};

use crate::dt14_common::*;
use crate::nw18::Checks;
use serde_json::{Value, json};

/// The donor standing for K_bob at dt-carol.
pub trait Donor {
    fn port(&self) -> u16;
    /// Sessions or connections linked to it (the forger's `connections`).
    fn linked(&self) -> usize;
    fn target(&self, f1: &str);
    fn requests(&self) -> usize;
    fn answered(&self) -> usize;
    fn record(&self) -> String;
}

/// What a row runs the case on.
pub trait Transport {
    fn name(&self) -> &'static str;
    fn prefix(&self) -> &'static str;
    fn node_env(&self) -> Vec<(String, String)>;
    fn donor(&self, as_id: &str) -> Box<dyn Donor>;
    fn witness(&self, p: &Proc) -> Result<String, String>;
}

/// DT.14's forger, as the TCP row's donor.
pub struct TcpDonor(pub Forger);

impl Donor for TcpDonor {
    fn port(&self) -> u16 {
        self.0.port
    }
    fn linked(&self) -> usize {
        self.0.connections.load(std::sync::atomic::Ordering::SeqCst)
    }
    fn target(&self, f1: &str) {
        self.0.target(f1)
    }
    fn requests(&self) -> usize {
        self.0.requests.load(std::sync::atomic::Ordering::SeqCst)
    }
    fn answered(&self) -> usize {
        self.0.answered.load(std::sync::atomic::Ordering::SeqCst)
    }
    fn record(&self) -> String {
        format!(
            "tcp forger on {}: {} connections, {} requests, {} answered",
            self.0.port,
            self.linked(),
            self.requests(),
            self.answered()
        )
    }
}

pub struct Tcp;

impl Transport for Tcp {
    fn name(&self) -> &'static str {
        "tcp"
    }
    fn prefix(&self) -> &'static str {
        "NW.18 TCP DT.14"
    }
    fn node_env(&self) -> Vec<(String, String)> {
        // NW.20 pin P-13 (vault spec/items/NW.20.md, section 4): the TCP row
        // of a pair, with DT.14's forger, a TCP peer.
        vec![("MOIRAI_TRANSPORT".into(), "tcp".into())]
    }
    fn donor(&self, _as_id: &str) -> Box<dyn Donor> {
        Box::new(TcpDonor(Forger::start()))
    }
    fn witness(&self, _p: &Proc) -> Result<String, String> {
        Ok("tcp: nothing to witness".into())
    }
}

pub const IDS: &[&str] = &[
    "T-UP", "T-F1", "TI-0", "TI-1", "TI-2", "TI-3", "TI-4", "TB-1", "TB-2",
];

/// The case's checks, under the row's prefix.
pub fn run(t: &dyn Transport) {
    let mut c = Checks::new(t.prefix(), "TRANSFER", IDS);
    let dir = scratch(&format!("nw18-transfer-{}", t.name()));
    let stopped = transfer(&mut c, &dir, t).err();
    c.finish(stopped);
}

fn blocked(c: &mut Checks, id: &str, why: impl std::fmt::Display) -> String {
    c.check(id, false, &why);
    format!("{id} failed ({why})")
}

fn doc_holds(http: &Http, p: &Proc, f1: &str, key: &str) -> bool {
    http.state(p, f1).is_some_and(|d| holds(&d, key))
}

/// DT.171: the model store counts a log's refused transfers on GET
/// /api/governance, `admission[<log>].transfers` = `{"refused": n, "last":
/// "<token>: <text>"}` (GV.11), where the Detune line counted
/// `transfer_refused[<reason>]` in the log's metrics.
fn transfers(http: &Http, p: &Proc, f1: &str) -> Option<Value> {
    http.view(p)
        .map(|v| v["admission"][f1]["transfers"].clone())
}

/// The refusals counted when the latest one is `token`'s, else 0.
fn refused(transfers: &Option<Value>, token: &str) -> u64 {
    transfers
        .as_ref()
        .filter(|t| {
            t["last"]
                .as_str()
                .is_some_and(|l| l.starts_with(&format!("{token}: ")))
        })
        .and_then(|t| t["refused"].as_u64())
        .unwrap_or(0)
}

pub fn transfer(c: &mut Checks, dir: &Path, t: &dyn Transport) -> Result<(), String> {
    let http = Http::new();
    let js = Json::new();
    let digest = json_digest();
    let other = bt_digest();
    let rules = rules_dir(dir, true).to_string_lossy().to_string();
    let minted = match mint_fixture(dir) {
        Ok(m) => m,
        Err(e) => return Err(blocked(c, "T-UP", format!("gov-mint: {e}"))),
    };
    let (ka, kb, kc, kj) = (k(ALICE), k(BOB), k(CAROL), k(JO));
    let node_env = |phrase: &str| {
        let mut env = minted.env(phrase);
        env.push(("METAMODEL_DIR".into(), rules.clone()));
        // NW.18: the transport the row runs on (nothing on TCP).
        env.extend(t.node_env());
        env
    };
    // The forger stands, at dt-carol only, under dt-bob's id: an admitted
    // principal, so dt-carol asks it, and the asked donor when it answers.
    // NW.18: on TCP DT.14's forger, on Zenoh the raw Zenoh donor.
    let forger = t.donor(&kb);
    let specs = vec![
        Spec::new("alice", &ka, Program::ModelNode, node_env(ALICE)).peers(&["carol", "jo"]),
        Spec::new("carol", &kc, Program::ModelNode, node_env(CAROL))
            .peers(&["alice"])
            .extra(&kb, forger.port()),
        Spec::new("jo", &kj, Program::ModelNode, node_env(JO)).peers(&["alice"]),
    ];
    let procs = match launch(dir, specs) {
        Ok(p) => p,
        Err(e) => return Err(blocked(c, "T-UP", e)),
    };
    let (alice, carol, jo) = (&procs[0], &procs[1], &procs[2]);
    let up = await_health(&http, &[alice, carol, jo]).and_then(|_| {
        await_mesh(
            &http,
            &[
                (alice, vec![kc.clone(), kj.clone()]),
                (carol, vec![ka.clone(), kb.clone()]),
                (jo, vec![ka.clone()]),
            ],
        )
    });
    let governed = [alice, carol, jo].iter().all(|n| {
        wait_for(Duration::from_secs(15), || http.view(n))
            .is_some_and(|v| v["session"] == json!(minted.session()))
    });
    // NW.18: every node started is witnessed on the row's transport under
    // its principal (on TCP there is nothing to witness).
    let witnessed: Vec<Result<String, String>> =
        [alice, carol, jo].iter().map(|n| t.witness(n)).collect();
    let all_witnessed = witnessed.iter().all(Result::is_ok);
    if !c.check(
        "T-UP",
        up.is_ok() && governed && forger.linked() >= 1 && all_witnessed,
        format!(
            "{up:?}; governed {governed}; carol dialled the forger as K_bob; {}: {witnessed:?}",
            t.name()
        ),
    ) {
        return Err("T-UP failed".into());
    }
    let created = http
        .register(alice, None, &digest)
        .and_then(|f1| http.write(alice, &f1, &js.put("A0", 'a')).map(|_| f1));
    let f1 = match created {
        Ok(f1) => f1,
        Err(e) => return Err(blocked(c, "T-F1", e)),
    };
    c.check(
        "T-F1",
        doc_holds(&http, alice, &f1, "A0"),
        format!("F1 {f1}"),
    );
    forger.target(&f1);
    // NW.18: the donor stands for K_bob at dt-carol only, as DT.14's forger
    // does (dt14_governed_nodes_l3.rs:956-977@08b6791): neither dt-alice nor
    // dt-jo may see it. An instrument condition, never a check.
    let seen_by: Vec<String> = [alice, jo]
        .iter()
        .filter(|n| http.peers(n).iter().any(|(id, _)| id == &kb))
        .map(|n| n.name.clone())
        .collect();
    crate::nw18::instrument(
        t.prefix(),
        "donor-visibility",
        seen_by.is_empty(),
        format!(
            "K_bob's stand-in listed by {seen_by:?} (alice lists {:?}, jo {:?})",
            http.peers(alice),
            http.peers(jo)
        ),
    );

    // ---- TI: an answer with no statement to the outstanding request ----
    let paused = http.pause(carol, &ka);
    let peers = http.peers(carol);
    let status = |id: &str| peers.iter().find(|(p, _)| p == id).map(|(_, s)| s.clone());
    if !c.check(
        "TI-0",
        paused.is_ok()
            && status(&ka).as_deref() == Some("Paused")
            && status(&kb).as_deref() == Some("Connected"),
        format!("{paused:?}; carol's peers {peers:?}"),
    ) {
        return Err("TI-0 failed".into());
    }
    let carol_join = http.register(carol, Some(&f1), &digest);
    let jo_join_at = Instant::now();
    let jo_join = http.register(jo, Some(&f1), &other);
    let asked = wait_for(Duration::from_secs(15), || {
        (forger.answered() >= 2).then_some(())
    });
    c.check(
        "TI-1",
        carol_join.is_ok() && asked.is_some(),
        format!(
            "carol's join {carol_join:?}; the forger read {} requests for F1 and answered {}",
            forger.requests(),
            forger.answered()
        ),
    );
    // Let the last answer be read before the counters are.
    thread::sleep(Duration::from_millis(500));
    // DT.171: the model store has no nonce (GV.11, "dt20's nonce cases ... are not
    // ported"), so the unsigned answer is refused by GV.11's first check, a statement
    // signed by the donor, where the Detune line refused it as unsolicited.
    let table = transfers(&http, carol, &f1);
    c.check(
        "TI-2",
        refused(&table, "bad_signature") >= 1
            && table.as_ref().is_some_and(|t| {
                t["last"]
                    .as_str()
                    .is_some_and(|l| l.contains("it carries no signed statement"))
            }),
        format!("carol's admission[F1].transfers {table:?}"),
    );
    c.check(
        "TI-3",
        !doc_holds(&http, carol, &f1, "A0"),
        format!("carol serves {:?}", http.state(carol, &f1)),
    );
    let resumed = http.resume(carol, &ka);
    let adopted = wait_for(Duration::from_secs(30), || {
        let mine = http.state(carol, &f1)?;
        (holds(&mine, "A0") && Some(&mine) == http.state(alice, &f1).as_ref()).then_some(mine)
    });
    c.check(
        "TI-4",
        resumed.is_ok() && adopted.is_some(),
        format!(
            "resume {resumed:?}; carol serves {:?}, alice {:?}; transfer_refused {:?}",
            http.state(carol, &f1),
            http.state(alice, &f1),
            transfers(&http, carol, &f1)
        ),
    );

    // ---- TB: a join registered under other rules ----
    let mismatch = jo_join.is_ok()
        && wait_for(
            Duration::from_secs(20).saturating_sub(jo_join_at.elapsed()),
            || (refused(&transfers(&http, jo, &f1), "rules_mismatch") >= 1).then_some(()),
        )
        .is_some();
    let first_read = http.state(jo, &f1);
    c.check(
        "TB-1",
        mismatch,
        format!(
            "jo's join under {other}: {jo_join:?}; admission[F1].transfers {:?}",
            transfers(&http, jo, &f1)
        ),
    );
    let waited = jo_join_at.elapsed();
    if waited < Duration::from_secs(12) {
        thread::sleep(Duration::from_secs(12) - waited);
    }
    let last_read = http.state(jo, &f1);
    c.check(
        "TB-2",
        jo_join.is_ok()
            && !first_read.as_ref().is_some_and(|d| holds(d, "A0"))
            && !last_read.as_ref().is_some_and(|d| holds(d, "A0")),
        format!(
            "jo serves {first_read:?} then, {} s after its join, {last_read:?}",
            jo_join_at.elapsed().as_secs()
        ),
    );
    Ok(())
}
