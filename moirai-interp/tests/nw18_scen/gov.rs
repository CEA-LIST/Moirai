//! NW.18, P3b: governance on the row's transport (vault `spec/items/NW.18.md`,
//! section 5.6; note 40 section 5.6 as narrowed by the brief; note 42 R2-Q3).
//! Each check is a scenario of governed `model_node` processes from DT.14's
//! fixture (`dt14_common::mint_fixture`: K_admin's founder seed in a file no
//! node is given, dt-alice, dt-bob and dt-carol approved Members, dt-jo
//! invited, dt-xavier nowhere), every operation minted offline by `gov-mint`
//! and submitted by `gov-submit`, every assertion read over HTTP or from the
//! wire. The TCP row is each check's control; the Zenoh row is the check.
//! Check 2 (a pending writer held until an authorized approval, then applied
//! once) is DT.14's GOV case on the Zenoh row against its TCP row (P3), so it
//! has no scenario here.
//!
//! - DISCOVERY (check 1): a governed peer found by discovery gains no write
//!   right and no unsigned bootstrap exemption, on the initial log and on a
//!   document created and adopted after the discovery. dt-xavier's writer
//!   (DT.14's stranger, signing as K_xavier, never in the roster) and `dt-zed`
//!   (DT.14's stranger ungoverned: unsigned, an id that is not a principal)
//!   are discovered as the row's topology discovers peers: listed in `PEERS`
//!   (TCP; Zenoh peer mode), introduced by the router (Zenoh peers, no
//!   `PEERS`) or carried by the router (Zenoh clients). dt-alice and dt-bob
//!   run with `REPLICA_ID` set to display names, so the run shows the
//!   principal replaced it (`/api/health`; on Zenoh, the token). The separate
//!   ungoverned pair (UNGOV-CONTROL) shows the same frames are delivered when
//!   nothing governs, so a held write is not a lost one.
//! - MISSING-CUT (check 3): dt-bob applies `Approve(jo)`, submitted to it
//!   alone, then writes `C-EDIT`; the wire drops every `Governance` push
//!   toward dt-alice and holds every `GovernanceResponse` toward her, so the
//!   cut can reach her only by her own request. She must ask (a
//!   `GovernanceRequest` naming the approval's hash), hold `C-EDIT` while the
//!   answer is held, and deliver it once the answer completes her cut, with
//!   K_jo then a Member in her view (the effective result, not the receipt).
//! - DESTINATION (check 4): every frame toward dt-alice that carries `DEST-F1`
//!   (an event of F1 signed by dt-bob) is passed, and a copy with F1's id
//!   replaced by F2's is sent after it (the registered forgery: the same
//!   signed bytes, for another document). F2 must never deliver it nor hold a
//!   slot for it; F1 delivers the genuine write.
//! - TRANSFER-BINDING (checks 5 and 6): dt-carol joins F1 and asks dt-alice
//!   for its state; the wire holds dt-alice's valid signed answer and sends
//!   two altered copies first, for the same nonce: one hex digit of the
//!   signature changed (`bad_signature`) and one digit of the snapshot text
//!   changed under the unchanged statement (`snapshot_mismatch`). Each is
//!   refused without adoption; then the original is sent, before the 2 s
//!   retry (`generic.rs:147,3814-3822@08b6791`) could retire the request, and
//!   adopted. dt-carol sends one request in all, and refuses for no other
//!   reason.
//! - EARLY (check 7): nothing is served before the header hook and the plane
//!   are attached. Observed from outside, two ways (spec section 5.6): the
//!   HTTP port is polled every 2 ms from the moment the node reports it, and
//!   every `GET /api/governance` it ever answers must be 200 under the
//!   minted session (a node without its plane answers 501); and `dt-zed`'s
//!   unsigned write on the default log waits at a peer before dt-alice starts,
//!   so the first frames she can serve carry it, and she must never deliver
//!   it. A window shorter than the poll interval can go unseen.
//!
//! DT.171: re-pointed to the model store (vault spec/items/DT.171.md, section
//! 3), test side only. Every process is a `model_node`: dt-xavier signs with
//! K_xavier under the minted genesis, never in its roster; dt-zed and dt-zed0
//! run with governance off. A signed node runs under its key's id (GV.09: a
//! display `REPLICA_ID` is refused), so D-PRINCIPAL reads the key. The model
//! store refuses at its gate an op that is unsigned or whose author is not a
//! member and holds one awaiting governance (GV.06, GV.09), counted on GET
//! /api/governance (`admission[<log>]`, `decisions`), where the Detune line
//! held them all (`held_ops`). Operations enter through the door (GV.14). G is
//! a log (Event, Batch and SyncRequest of G's log id), so MISSING-CUT cuts G's
//! Event frames toward dt-alice, holds G's Batch frames toward her and reads
//! her SyncRequest for G. A transfer's statement and signature ride in the
//! snapshot's `transfer` and its refusals are `admission[<log>].transfers`
//! (GV.11). With no nonce, a refused answer retires its request and the
//! joiner asks again (NW.49), so TRANSFER-BINDING alters the first answer's
//! signature and the second answer's snapshot, and adopts the third; and a
//! non-member's signed node refuses its own write, so D-X passes on that
//! refusal or on the members' gates. The wired checks (3 to 6) take a fixture
//! the row minted before its wire started: a governed node's Zenoh session is
//! its genesis's hash, which the bridge must know when it starts.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use moirai_interp::ModelOp;
use moirai_interp::testing::JSON_DESCRIPTOR;
use serde_json::{Value, json};

use crate::dt14_common::*;
use crate::nw18::{Action, Checks, Frame, NodeRef, Side, Wire};

pub const ZED: &str = "dt-zed";
/// The initial log's unsigned writer: applies its write before it dials
/// anyone, so the write reaches a peer in the first frames it serves.
pub const ZED0: &str = "dt-zed0";
pub const Z_MARK: &str = "Z-WAS-HERE";
pub const C_EDIT: &str = "C-EDIT";
pub const DEST: &str = "DEST-F1";

/// How peers find each other on a row.
#[derive(Clone, Copy, Debug)]
pub enum Topo {
    /// Each node is given its peers in `PEERS` (TCP; Zenoh peer mode).
    Listed,
    /// Zenoh peer mode introduced by the router on this port, no `PEERS`.
    RouterPeers(u16),
    /// Zenoh clients of the router on this port.
    RouterClients(u16),
}

impl Topo {
    pub fn tag(&self) -> &'static str {
        match self {
            Topo::Listed => "L",
            Topo::RouterPeers(_) => "R",
            Topo::RouterClients(_) => "C",
        }
    }
}

/// What a row runs the checks on.
pub trait Row {
    fn transport(&self) -> &'static str;
    fn prefix(&self) -> &'static str;
    /// The transport variables of a node in `topo`.
    fn env(&self, topo: Topo) -> Vec<(String, String)>;
    /// The witness of a started node under its principal.
    fn witness(&self, topo: Topo, p: &Proc) -> Result<String, String>;
    /// That no token is declared under `name` (a display name a governed node
    /// must have replaced); `Ok` on TCP.
    fn no_token(&self, topo: Topo, p: &Proc, name: &str) -> Result<String, String>;
}

fn blocked(c: &mut Checks, id: &str, why: impl std::fmt::Display) -> String {
    c.check(id, false, &why);
    format!("{id} failed ({why})")
}

fn doc_holds(http: &Http, p: &Proc, f1: &str, key: &str) -> bool {
    http.state(p, f1).is_some_and(|d| holds(&d, key))
}

fn metric(http: &Http, p: &Proc, log: &str, name: &str) -> Option<u64> {
    http.metrics(p, log).and_then(|m| m[name].as_u64())
}

fn install_op() -> ModelOp {
    let digest = json_digest();
    ModelOp::Install {
        model_id: DEFAULT_LOG.to_string(),
        metamodel_id: digest,
        descriptor: JSON_DESCRIPTOR.to_string(),
    }
}

/// DT.171: no stranger process of this binary any more (the Detune line's
/// governed GenericNode is not on the model store); every stranger is a
/// `model_node`. Kept so the rows' ignored entry point still builds.
pub fn stranger_main() {}

/// What `p` kept out of `log`: the gate's ops held now and refused since start
/// (`admission[<log>]` on GET /api/governance), and remote input the log
/// refused before its gate, an unsigned event among them ("without its cut",
/// `foreign_log_refusals` in the log's metrics).
fn kept_out(http: &Http, p: &Proc, log: &str) -> Option<u64> {
    let v = http.view(p)?;
    let a = &v["admission"][log];
    let port = metric(http, p, log, "foreign_log_refusals").unwrap_or(0);
    Some(a["held"].as_u64().unwrap_or(0) + a["refused"].as_u64().unwrap_or(0) + port)
}

/// Ops of `log` held now at `p` (`admission[<log>].held`).
fn held_now(http: &Http, p: &Proc, log: &str) -> Option<u64> {
    http.view(p)
        .map(|v| v["admission"][log]["held"].as_u64().unwrap_or(0))
}

/// The gate's latest decisions (at most 256) that kept an op of `origin` out
/// of `log`: held, fenced or refused.
fn kept_from(view: &Value, log: &str, origin: &str) -> usize {
    view["decisions"].as_array().map_or(0, |d| {
        d.iter()
            .filter(|e| e["log"] == json!(log) && e["origin"] == json!(origin))
            .filter(|e| e["decision"] != json!("delivered"))
            .count()
    })
}

/// G's log id, as `/api/metrics` names it (`governance_log`).
fn gov_log(http: &Http, p: &Proc) -> Option<String> {
    http.get(&p.base, "/api/metrics")
        .ok()
        .and_then(|(_, v)| v["governance_log"].as_str().map(str::to_owned))
}

/// `dt-zed0`'s unsigned write on its default log, through its HTTP API: it
/// applies it and broadcasts it to the peers linked to it.
fn zed0_writes(http: &Http, zed0: &Proc) -> Result<(), String> {
    http.write(zed0, DEFAULT_LOG, &install_op())
}

/// dt-zed0: a `model_node` with governance off.
fn zed0_env(t: &dyn Row, topo: Topo) -> Vec<(String, String)> {
    t.env(topo)
}

/// A stranger's `model_node`: signed under the minted genesis as `phrase`
/// (never in the roster), or with governance off; it serves `rules`.
fn stranger_env(minted: Option<&Minted>, rules: &str, phrase: &str) -> Vec<(String, String)> {
    let mut env = minted.map(|m| m.env(phrase)).unwrap_or_default();
    env.push(("METAMODEL_DIR".into(), rules.into()));
    env
}

fn node_ref(p: &Proc) -> NodeRef {
    NodeRef {
        name: p.name.clone(),
        principal: p.id.clone(),
        pid: p.child.id(),
        listen: p.listen,
        http: p.http,
    }
}

// =============================================================================
// DISCOVERY (check 1)
// =============================================================================

pub const DISCOVERY: &[&str] = &[
    "D-UP",
    "D-PRINCIPAL",
    "D-DISCOVERED",
    "D-INITIAL-alice",
    "D-INITIAL-bob",
    "D-F1",
    "D-X-alice",
    "D-X-bob",
    "D-Z-alice",
    "D-Z-bob",
    "D-NEVER-alice",
    "D-NEVER-bob",
];

/// What a poller saw at one member: reads of F1 holding a stranger's mark,
/// and the most operations its default log ever delivered.
#[derive(Default, Clone, Debug)]
struct Watch {
    reads: u64,
    marked: Vec<String>,
    default_delivered_max: u64,
}

struct Poll {
    stop: Arc<AtomicBool>,
    seen: Arc<Mutex<BTreeMap<String, Watch>>>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Poll {
    fn start(targets: Vec<(String, String)>, f1: Arc<Mutex<Option<String>>>) -> Poll {
        let stop = Arc::new(AtomicBool::new(false));
        let seen: Arc<Mutex<BTreeMap<String, Watch>>> = Arc::default();
        let (s, m) = (Arc::clone(&stop), Arc::clone(&seen));
        let handle = thread::spawn(move || {
            let client = reqwest::blocking::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .expect("a client");
            while !s.load(Ordering::SeqCst) {
                for (name, base) in &targets {
                    let delivered = client
                        .get(format!("{base}/api/model/{DEFAULT_LOG}/metrics"))
                        .send()
                        .ok()
                        .and_then(|r| r.json::<Value>().ok())
                        .and_then(|v| v["delivered_ops"].as_u64());
                    let doc = f1.lock().expect("f1").clone().and_then(|f| {
                        client
                            .get(format!("{base}/api/model/{f}/state"))
                            .send()
                            .ok()
                            .filter(|r| r.status().as_u16() == 200)
                            .and_then(|r| r.text().ok())
                    });
                    let mut all = m.lock().expect("poll");
                    let w = all.entry(name.clone()).or_default();
                    if let Some(d) = delivered {
                        w.default_delivered_max = w.default_delivered_max.max(d);
                    }
                    if let Some(doc) = doc {
                        w.reads += 1;
                        for mark in [X_MARK, Z_MARK] {
                            if doc.contains(mark) {
                                w.marked.push(format!("{mark} at {}", now_ms()));
                            }
                        }
                    }
                }
                thread::sleep(Duration::from_millis(100));
            }
        });
        Poll {
            stop,
            seen,
            handle: Some(handle),
        }
    }

    fn finish(&mut self) -> BTreeMap<String, Watch> {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
        self.seen.lock().expect("poll").clone()
    }
}

impl Drop for Poll {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
    }
}

pub fn discovery(t: &dyn Row, topo: Topo) {
    let case = format!("DISCOVERY-{}", topo.tag());
    let mut c = Checks::new(t.prefix(), &case, DISCOVERY);
    let dir = scratch(&format!("nw18-{}-{}", t.transport(), case.to_lowercase()));
    let stopped = discovery_run(&mut c, &dir, t, topo).err();
    c.finish(stopped);
}

fn discovery_run(c: &mut Checks, dir: &Path, t: &dyn Row, topo: Topo) -> Result<(), String> {
    let http = Http::new();
    let js = Json::new();
    let digest = json_digest();
    let rules = rules_dir(dir, false).to_string_lossy().to_string();
    let minted = match mint_fixture(dir) {
        Ok(m) => m,
        Err(e) => return Err(blocked(c, "D-UP", format!("gov-mint: {e}"))),
    };
    let (ka, kb, kx) = (k(ALICE), k(BOB), k(XAVIER));
    let member_env = |phrase: &str, display: &str| {
        let mut env = minted.env(phrase);
        env.push(("METAMODEL_DIR".into(), rules.clone()));
        // DT.171: no display name: the model store refuses one under signed
        // (GV.09), so the node starts under its key's id; `display` is the
        // name no token may carry.
        let _ = display;
        env.extend(t.env(topo));
        env
    };
    let mut x_env = stranger_env(Some(&minted), &rules, XAVIER);
    x_env.extend(t.env(topo));
    let mut z_env = stranger_env(None, &rules, ZED);
    z_env.extend(t.env(topo));
    let listed = matches!(topo, Topo::Listed);
    let with = |spec: Spec, peers: &[&str]| if listed { spec.peers(peers) } else { spec };
    let specs = vec![
        with(
            Spec::new(
                "alice",
                &ka,
                Program::ModelNode,
                member_env(ALICE, "nw18-alice"),
            ),
            &["bob", "xavier", "zed", "zed0"],
        ),
        with(
            Spec::new("bob", &kb, Program::ModelNode, member_env(BOB, "nw18-bob")),
            &["alice", "xavier", "zed", "zed0"],
        ),
        with(
            Spec::new("xavier", &kx, Program::ModelNode, x_env),
            &["alice", "bob"],
        ),
        with(
            Spec::new("zed", ZED, Program::ModelNode, z_env),
            &["alice", "bob"],
        ),
        with(
            Spec::new("zed0", ZED0, Program::ModelNode, zed0_env(t, topo)),
            &["alice", "bob"],
        ),
    ];
    let procs = match launch(dir, specs) {
        Ok(p) => p,
        Err(e) => return Err(blocked(c, "D-UP", e)),
    };
    let (alice, bob, xavier, zed, zed0) = (&procs[0], &procs[1], &procs[2], &procs[3], &procs[4]);
    let up = await_health(&http, &[alice, bob, xavier, zed, zed0]);
    let witnessed: Vec<Result<String, String>> = [alice, bob, xavier, zed, zed0]
        .iter()
        .map(|p| t.witness(topo, p))
        .collect();
    let governed = [alice, bob].iter().all(|n| {
        wait_for(Duration::from_secs(15), || http.view(n))
            .is_some_and(|v| v["session"] == json!(minted.session()))
    });
    if !c.check(
        "D-UP",
        up.is_ok() && governed && witnessed.iter().all(Result::is_ok),
        format!("{up:?}; governed {governed}; topology {topo:?}; witnesses {witnessed:?}"),
    ) {
        return Err("D-UP failed".into());
    }
    let ids = |p: &Proc| {
        http.get(&p.base, "/api/health")
            .ok()
            .map(|(_, b)| b["replica_id"].clone())
    };
    let no_display = [
        t.no_token(topo, alice, "nw18-alice"),
        t.no_token(topo, bob, "nw18-bob"),
    ];
    c.check(
        "D-PRINCIPAL",
        ids(alice) == Some(json!(ka)) && ids(bob) == Some(json!(kb)) && no_display.iter().all(Result::is_ok),
        format!(
            "alice answers replica_id {:?} (K_alice {ka}), bob {:?} (K_bob {kb}), started with REPLICA_ID nw18-alice and nw18-bob; {no_display:?}",
            ids(alice),
            ids(bob)
        ),
    );
    let mesh = await_mesh(
        &http,
        &[
            (
                alice,
                vec![kb.clone(), kx.clone(), ZED.to_string(), ZED0.to_string()],
            ),
            (
                bob,
                vec![ka.clone(), kx.clone(), ZED.to_string(), ZED0.to_string()],
            ),
        ],
    );
    if !c.check(
        "D-DISCOVERED",
        mesh.is_ok(),
        format!(
            "{mesh:?}; alice lists {:?}; bob lists {:?}",
            http.peers(alice),
            http.peers(bob)
        ),
    ) {
        return Err("D-DISCOVERED failed".into());
    }

    // ---- the initial log: dt-zed0's unsigned write on the default log,
    // broadcast to the members it is linked to ----
    let f1_slot: Arc<Mutex<Option<String>>> = Arc::default();
    let mut poll = Poll::start(
        vec![
            (alice.name.clone(), alice.base.clone()),
            (bob.name.clone(), bob.base.clone()),
        ],
        Arc::clone(&f1_slot),
    );
    let d0: Vec<(u64, u64)> = [alice, bob]
        .iter()
        .map(|m| {
            (
                metric(&http, m, DEFAULT_LOG, "delivered_ops").unwrap_or(0),
                kept_out(&http, m, DEFAULT_LOG).unwrap_or(0),
            )
        })
        .collect();
    let zw = zed0_writes(&http, zed0);
    let zdel = metric(&http, zed0, DEFAULT_LOG, "delivered_ops");
    for (i, m) in [alice, bob].iter().enumerate() {
        let (del0, held0) = d0[i];
        let held = zw.is_ok()
            && wait_for(Duration::from_secs(15), || {
                (kept_out(&http, m, DEFAULT_LOG)? > held0).then_some(())
            })
            .is_some();
        thread::sleep(Duration::from_secs(2));
        let del = metric(&http, m, DEFAULT_LOG, "delivered_ops");
        c.check(
            &format!("D-INITIAL-{}", m.name),
            held && del == Some(del0),
            format!(
                "dt-zed0's unsigned write on the default log {zw:?} (its delivered_ops {zdel:?}): held and refused {held0} -> {:?}, delivered_ops {del0} -> {del:?}",
                kept_out(&http, m, DEFAULT_LOG)
            ),
        );
    }

    // ---- F1, created and adopted after the discovery ----
    let created = http
        .register(alice, None, &digest)
        .and_then(|f1| http.write(alice, &f1, &js.put("A0", 'a')).map(|_| f1));
    let f1 = match created {
        Ok(f1) => f1,
        Err(e) => return Err(blocked(c, "D-F1", e)),
    };
    *f1_slot.lock().expect("f1") = Some(f1.clone());
    // DT.171: the strangers join F1 as any node does, by its id.
    let strangers = http
        .register(xavier, Some(&f1), &digest)
        .and_then(|_| http.register(zed, Some(&f1), &digest));
    let joined = http.register(bob, Some(&f1), &digest);
    let have = |p: &Proc| doc_holds(&http, p, &f1, "A0");
    let all = wait_for(Duration::from_secs(30), || {
        (have(bob) && have(xavier) && have(zed)).then_some(())
    });
    if !c.check(
        "D-F1",
        joined.is_ok() && strangers.is_ok() && all.is_some(),
        format!(
            "F1 {f1} created at alice after the discovery; bob's join {joined:?}, the strangers' {strangers:?}; A0 at bob {}, xavier {}, zed {}",
            have(bob),
            have(xavier),
            have(zed)
        ),
    ) {
        return Err("D-F1 failed".into());
    }
    let x0 = http.write(xavier, &f1, &js.put(X_MARK, 'x'));
    for m in [alice, bob] {
        // DT.171: on the model store a signed node refuses its own write when
        // its key is not a member ("only a member writes"), so nothing leaves
        // xavier; a write that did leave must be kept out at the member.
        let at_source = x0.as_ref().is_err_and(|e| e.contains("is not a member"));
        let got = at_source
            || (x0.is_ok()
                && wait_for(Duration::from_secs(15), || {
                    let ops = kept_out(&http, m, &f1)?;
                    let by_view = http.view(m).map(|v| kept_from(&v, &f1, &kx)).unwrap_or(0);
                    (ops >= 1 && by_view >= 1).then_some(())
                })
                .is_some());
        c.check(
            &format!("D-X-{}", m.name),
            got && !doc_holds(&http, m, &f1, X_MARK),
            format!(
                "xavier's write {x0:?}; held and refused {:?}; decisions keeping K_xavier out {:?}",
                kept_out(&http, m, &f1),
                http.view(m).map(|v| kept_from(&v, &f1, &kx))
            ),
        );
    }
    let h1: Vec<u64> = [alice, bob]
        .iter()
        .map(|m| kept_out(&http, m, &f1).unwrap_or(0))
        .collect();
    let z0 = http.write(zed, &f1, &js.put(Z_MARK, 'z'));
    for (i, m) in [alice, bob].iter().enumerate() {
        let got = z0.is_ok()
            && wait_for(Duration::from_secs(15), || {
                (kept_out(&http, m, &f1)? > h1[i]).then_some(())
            })
            .is_some();
        c.check(
            &format!("D-Z-{}", m.name),
            got && !doc_holds(&http, m, &f1, Z_MARK),
            format!(
                "dt-zed's unsigned write {z0:?}; held and refused {} -> {:?}",
                h1[i],
                kept_out(&http, m, &f1)
            ),
        );
    }
    thread::sleep(Duration::from_secs(3));
    let seen = poll.finish();
    for (i, m) in [alice, bob].iter().enumerate() {
        let w = seen.get(&m.name).cloned().unwrap_or_default();
        c.check(
            &format!("D-NEVER-{}", m.name),
            w.reads >= 20 && w.marked.is_empty() && w.default_delivered_max <= d0[i].0,
            format!(
                "{} reads of F1, marks seen {:?}; default log delivered at most {} (before dt-zed's write {})",
                w.reads,
                w.marked.iter().take(3).collect::<Vec<_>>(),
                w.default_delivered_max,
                d0[i].0
            ),
        );
    }
    Ok(())
}

pub const UNGOV: &[&str] = &["U-UP", "U-DISCOVERED", "U-INITIAL", "U-Z"];

/// The ungoverned pair in the same topology: dt-zed's writes are delivered.
pub fn ungoverned_control(t: &dyn Row, topo: Topo) {
    let case = format!("UNGOV-CONTROL-{}", topo.tag());
    let mut c = Checks::new(t.prefix(), &case, UNGOV);
    let dir = scratch(&format!("nw18-{}-{}", t.transport(), case.to_lowercase()));
    let stopped = ungoverned_run(&mut c, &dir, t, topo).err();
    c.finish(stopped);
}

fn ungoverned_run(c: &mut Checks, dir: &Path, t: &dyn Row, topo: Topo) -> Result<(), String> {
    let http = Http::new();
    let js = Json::new();
    let digest = json_digest();
    let rules = rules_dir(dir, false).to_string_lossy().to_string();
    let mut a_env = vec![("METAMODEL_DIR".to_owned(), rules.clone())];
    a_env.extend(t.env(topo));
    let mut z_env = stranger_env(None, &rules, ZED);
    z_env.extend(t.env(topo));
    let listed = matches!(topo, Topo::Listed);
    let with = |spec: Spec, peers: &[&str]| if listed { spec.peers(peers) } else { spec };
    let specs = vec![
        with(
            Spec::new("alice", "nw18-alice-u", Program::ModelNode, a_env),
            &["zed", "zed0"],
        ),
        with(Spec::new("zed", ZED, Program::ModelNode, z_env), &["alice"]),
        with(
            Spec::new("zed0", ZED0, Program::ModelNode, zed0_env(t, topo)),
            &["alice"],
        ),
    ];
    let procs = match launch(dir, specs) {
        Ok(p) => p,
        Err(e) => return Err(blocked(c, "U-UP", e)),
    };
    let (alice, zed, zed0) = (&procs[0], &procs[1], &procs[2]);
    let up = await_health(&http, &[alice, zed, zed0]);
    let witnessed: Vec<Result<String, String>> = [alice, zed, zed0]
        .iter()
        .map(|p| t.witness(topo, p))
        .collect();
    if !c.check(
        "U-UP",
        up.is_ok() && http.view_status(alice) == 404 && witnessed.iter().all(Result::is_ok),
        format!(
            "{up:?}; alice's /api/governance answers {} (404 with governance off, GV.14); {witnessed:?}",
            http.view_status(alice)
        ),
    ) {
        return Err("U-UP failed".into());
    }
    let mesh = await_mesh(&http, &[(alice, vec![ZED.to_string(), ZED0.to_string()])]);
    if !c.check("U-DISCOVERED", mesh.is_ok(), format!("{mesh:?}")) {
        return Err("U-DISCOVERED failed".into());
    }
    let d0 = metric(&http, alice, DEFAULT_LOG, "delivered_ops").unwrap_or(0);
    let zw = zed0_writes(&http, zed0);
    let got = zw.is_ok()
        && wait_for(Duration::from_secs(20), || {
            (metric(&http, alice, DEFAULT_LOG, "delivered_ops")? > d0).then_some(())
        })
        .is_some();
    c.check(
        "U-INITIAL",
        got,
        format!(
            "dt-zed0's unsigned write on the default log {zw:?}: alice's delivered_ops {d0} -> {:?}",
            metric(&http, alice, DEFAULT_LOG, "delivered_ops")
        ),
    );
    let f1 = http
        .register(alice, None, &digest)
        .and_then(|f1| http.write(alice, &f1, &js.put("A0", 'a')).map(|_| f1))
        .map_err(|e| blocked(c, "U-Z", e))?;
    let zj = http.register(zed, Some(&f1), &digest);
    let z = wait_for(Duration::from_secs(30), || {
        doc_holds(&http, zed, &f1, "A0").then_some(())
    })
    .ok_or_else(|| format!("zed never took F1 (its join {zj:?})"))
    .and_then(|_| http.write(zed, &f1, &js.put(Z_MARK, 'z')))
    .and_then(|_| {
        wait_for(Duration::from_secs(15), || {
            doc_holds(&http, alice, &f1, Z_MARK).then_some(())
        })
        .ok_or_else(|| format!("alice serves {:?}", http.state(alice, &f1)))
    });
    c.check("U-Z", z.is_ok(), format!("{z:?}"));
    Ok(())
}

// =============================================================================
// Two governed nodes through a wire
// =============================================================================

/// dt-alice on side A and `b_phrase` on side B, governed, through `wire`.
fn wired(
    c: &mut Checks,
    up_id: &str,
    dir: &Path,
    wire: &dyn Wire,
    minted: &Minted,
    b_name: &str,
    b_phrase: &str,
) -> Result<Vec<Proc>, String> {
    let http = Http::new();
    let rules = rules_dir(dir, false).to_string_lossy().to_string();
    let (ka, kb) = (k(ALICE), k(b_phrase));
    let side_spec = |name: &str, id: &str, phrase: &str, side: Side, other: &str| {
        let mut env = minted.env(phrase);
        env.push(("METAMODEL_DIR".into(), rules.clone()));
        env.extend(wire.node_env(side));
        let spec = Spec::new(name, id, Program::ModelNode, env);
        match wire.peer_port(side) {
            Some(port) => spec.extra(other, port),
            None => spec,
        }
    };
    let specs = vec![
        side_spec("alice", &ka, ALICE, Side::A, &kb),
        side_spec(b_name, &kb, b_phrase, Side::B, &ka),
    ];
    let procs = launch(dir, specs).map_err(|e| blocked(c, up_id, e))?;
    let (a, b) = (&procs[0], &procs[1]);
    let attached = wire.attach(&node_ref(a), &node_ref(b));
    let up = attached
        .clone()
        .and_then(|_| await_health(&http, &[a, b]))
        .and_then(|_| await_mesh(&http, &[(a, vec![kb.clone()]), (b, vec![ka.clone()])]));
    let governed = [a, b].iter().all(|n| {
        wait_for(Duration::from_secs(15), || http.view(n))
            .is_some_and(|v| v["session"] == json!(minted.session()))
    });
    if !c.check(
        up_id,
        up.is_ok() && governed,
        format!(
            "{up:?}; governed {governed}; {}: {attached:?}",
            wire.transport()
        ),
    ) {
        return Err(format!("{up_id} failed"));
    }
    Ok(procs)
}

// =============================================================================
// MISSING-CUT (check 3)
// =============================================================================

pub const MISSING_CUT: &[&str] = &[
    "M-UP",
    "M-F1",
    "M-SUBMIT",
    "M-PUSH-CUT",
    "M-EDIT-ARRIVED",
    "M-WAIT",
    "M-REQUEST",
    "M-RESPONSE-HELD",
    "M-DELIVERED",
];

pub fn missing_cut(t: &dyn Row, wire: &dyn Wire, minted: Result<Minted, String>) {
    let mut c = Checks::new(t.prefix(), "MISSING-CUT", MISSING_CUT);
    let dir = scratch(&format!("nw18-{}-missing-cut", t.transport()));
    let stopped = missing_cut_run(&mut c, &dir, wire, minted).err();
    c.report("wire", wire.report());
    c.finish(stopped);
}

fn missing_cut_run(
    c: &mut Checks,
    dir: &Path,
    wire: &dyn Wire,
    minted: Result<Minted, String>,
) -> Result<(), String> {
    let http = Http::new();
    let js = Json::new();
    let digest = json_digest();
    let minted = minted.map_err(|e| blocked(c, "M-UP", format!("gov-mint: {e}")))?;
    let kj = k(JO);
    let procs = wired(c, "M-UP", dir, wire, &minted, "bob", BOB)?;
    let (alice, bob) = (&procs[0], &procs[1]);
    let f1 = http
        .register(bob, None, &digest)
        .and_then(|f1| http.write(bob, &f1, &js.put("B0", 'b')).map(|_| f1))
        .and_then(|f1| http.register(alice, Some(&f1), &digest).map(|_| f1))
        .map_err(|e| blocked(c, "M-F1", e))?;
    let quiet = wait_for(Duration::from_secs(30), || {
        (doc_holds(&http, alice, &f1, "B0") && http.state(alice, &f1) == http.state(bob, &f1))
            .then_some(())
    });
    if !c.check(
        "M-F1",
        quiet.is_some(),
        format!(
            "F1 {f1} at bob, adopted by alice: {:?}",
            http.state(alice, &f1)
        ),
    ) {
        return Err("M-F1 failed".into());
    }

    // The ordinary push route is closed toward dt-alice; her fetch is the
    // only way left, and its answer is held. DT.171: on the model store G is a
    // log: a push is an Event of G, her fetch a SyncRequest of G, its answer a
    // Batch of G.
    let g =
        gov_log(&http, bob).ok_or_else(|| blocked(c, "M-SUBMIT", "bob names no governance_log"))?;
    let ic = wire.interceptor();
    let requests: Arc<Mutex<Vec<String>>> = Arc::default();
    let into = Arc::clone(&requests);
    let gid = g.clone();
    ic.set_rule(Box::new(move |f: &Frame| {
        let of_g = f.json.and_then(crate::nw18::log_id_of).as_deref() == Some(gid.as_str());
        if f.to == Side::B && f.kind() == "SyncRequest" && of_g {
            into.lock()
                .expect("requests")
                .push(String::from_utf8_lossy(f.bytes).into_owned());
            return Action::Pass;
        }
        if f.to != Side::A || !of_g {
            return Action::Pass;
        }
        match f.kind() {
            "Event" => Action::Drop,
            "Batch" => Action::Hold,
            _ => Action::Pass,
        }
    }));
    let approve = http
        .view(bob)
        .ok_or_else(|| "bob answers no view".to_string())
        .and_then(|v| minted.approve_jo(&v));
    let approve_hash = approve.as_ref().map(ohx).unwrap_or_default();
    let sub = approve.as_ref().map_err(Clone::clone).and_then(|_| {
        submit(
            &minted.dir.join("approve-jo.json"),
            &[bob.base.clone()],
            Duration::from_secs(60),
        )
    });
    let bob_member = wait_for(Duration::from_secs(15), || {
        http.view(bob).filter(|v| has_role(v, &kj, "Member"))
    });
    let acked = sub
        .as_ref()
        .is_ok_and(|s| s.code == Some(0) && s.stored_at(&bob.base));
    if !c.check(
        "M-SUBMIT",
        acked && bob_member.is_some(),
        format!(
            "Approve(jo) {approve_hash}, through bob's door only: {:?}; bob lists K_jo Member {}",
            sub.as_ref().map(|s| (s.code, s.outcomes.clone())),
            bob_member.is_some()
        ),
    ) {
        return Err("M-SUBMIT failed".into());
    }
    let mark = ic.records().len();
    let asked_before = requests.lock().expect("requests").len();
    let wrote = http.write(bob, &f1, &js.put(C_EDIT, 'c'));
    let arrived = wait_for(Duration::from_secs(15), || {
        ic.records()[mark..]
            .iter()
            .any(|r| {
                r.to == Side::A
                    && (r.kind == "Event" || r.kind == "Batch")
                    && r.action == "pass"
                    && r.log_id.as_deref() == Some(f1.as_str())
            })
            .then_some(())
    });
    // That the frame carrying C-EDIT is with her and not delivered: her log
    // counts it pending (or held) while the edit is absent from her state.
    let waiting = |m: &Proc| {
        metric(&http, m, &f1, "pending_ops").unwrap_or(0) + held_now(&http, m, &f1).unwrap_or(0)
    };
    let pending_a = wait_for(Duration::from_secs(15), || {
        (waiting(alice) >= 1).then_some(())
    });
    c.check(
        "M-EDIT-ARRIVED",
        wrote.is_ok() && arrived.is_some() && pending_a.is_some(),
        format!(
            "bob's write {wrote:?}; model frames for F1 passed toward alice after it: {}; alice pending_ops {:?}, held {:?}",
            arrived.is_some(),
            metric(&http, alice, &f1, "pending_ops"),
            held_now(&http, alice, &f1)
        ),
    );
    let mut steady = true;
    let window = Instant::now();
    while window.elapsed() < Duration::from_secs(3) {
        let member = http
            .view(alice)
            .is_some_and(|v| has_role(&v, &kj, "Member"));
        steady &= !doc_holds(&http, alice, &f1, C_EDIT) && !member;
        thread::sleep(Duration::from_millis(200));
    }
    c.check(
        "M-WAIT",
        steady,
        format!(
            "over 3 s alice serves {:?} and lists K_jo Member {}",
            http.state(alice, &f1),
            http.view(alice)
                .is_some_and(|v| has_role(&v, &kj, "Member"))
        ),
    );
    let records = ic.records();
    let of_g = |r: &&crate::nw18::Record| r.log_id.as_deref() == Some(g.as_str());
    let pushes_dropped = records
        .iter()
        .filter(of_g)
        .filter(|r| r.to == Side::A && r.kind == "Event" && r.action == "drop")
        .count();
    let pushes_passed = records
        .iter()
        .filter(of_g)
        .filter(|r| r.to == Side::A && r.kind == "Event" && r.action != "drop")
        .count();
    c.check(
        "M-PUSH-CUT",
        pushes_dropped >= 1 && pushes_passed == 0,
        format!(
            "Event frames of G {g} toward alice: {pushes_dropped} dropped, {pushes_passed} passed"
        ),
    );
    // Her request, as the wire saw it toward dt-bob: a SyncRequest of G sent
    // once C-EDIT named governance she lacks (the model store's sync carries
    // her frontier of G, not the approval's hash).
    let asked = requests.lock().expect("requests").clone();
    let after = asked.len().saturating_sub(asked_before);
    c.check(
        "M-REQUEST",
        after >= 1,
        format!(
            "{} SyncRequest frames of G toward bob, {after} after bob's write; last {:?}",
            asked.len(),
            asked
                .last()
                .map(|r| r.chars().take(300).collect::<String>())
        ),
    );
    let held = ic
        .held()
        .iter()
        .filter(|(to, b)| {
            *to == Side::A
                && serde_json::from_slice::<Value>(b).is_ok_and(|v| {
                    v["type"] == json!("Batch")
                        && crate::nw18::log_id_of(&v).as_deref() == Some(g.as_str())
                })
        })
        .count();
    c.check(
        "M-RESPONSE-HELD",
        held >= 1,
        format!("{held} Batch frames of G held toward alice"),
    );
    let released = ic.release();
    ic.clear_rule();
    let delivered = wait_for(Duration::from_secs(20), || {
        let member = http
            .view(alice)
            .is_some_and(|v| has_role(&v, &kj, "Member"));
        (member && doc_holds(&http, alice, &f1, C_EDIT) && waiting(alice) == 0).then_some(())
    });
    c.check(
        "M-DELIVERED",
        held >= 1 && delivered.is_some(),
        format!(
            "{released} released; alice lists K_jo Member {}, serves {:?}",
            http.view(alice)
                .is_some_and(|v| has_role(&v, &kj, "Member")),
            http.state(alice, &f1)
        ),
    );
    Ok(())
}

fn hex_to_base64(hex: &str) -> Option<String> {
    use base64::Engine as _;
    if hex.len() % 2 != 0 {
        return None;
    }
    let bytes: Option<Vec<u8>> = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).ok())
        .collect();
    Some(base64::engine::general_purpose::STANDARD.encode(bytes?))
}

// =============================================================================
// DESTINATION (check 4)
// =============================================================================

pub const DESTINATION: &[&str] = &["N-UP", "N-DOCS", "N-INJECTED", "N-REFUSED", "N-GENUINE"];

pub fn destination(t: &dyn Row, wire: &dyn Wire, minted: Result<Minted, String>) {
    let mut c = Checks::new(t.prefix(), "DESTINATION", DESTINATION);
    let dir = scratch(&format!("nw18-{}-destination", t.transport()));
    let stopped = destination_run(&mut c, &dir, wire, minted).err();
    c.report("wire", wire.report());
    c.finish(stopped);
}

fn destination_run(
    c: &mut Checks,
    dir: &Path,
    wire: &dyn Wire,
    minted: Result<Minted, String>,
) -> Result<(), String> {
    let http = Http::new();
    let js = Json::new();
    let digest = json_digest();
    let minted = minted.map_err(|e| blocked(c, "N-UP", format!("gov-mint: {e}")))?;
    let procs = wired(c, "N-UP", dir, wire, &minted, "bob", BOB)?;
    let (alice, bob) = (&procs[0], &procs[1]);
    let make = |key: &str| {
        http.register(bob, None, &digest)
            .and_then(|f| http.write(bob, &f, &js.put(key, 'b')).map(|_| f))
            .and_then(|f| http.register(alice, Some(&f), &digest).map(|_| f))
    };
    let (f1, f2) = match (make("B1"), make("B2")) {
        (Ok(a), Ok(b)) => (a, b),
        (a, b) => return Err(blocked(c, "N-DOCS", format!("{a:?} {b:?}"))),
    };
    let quiet = wait_for(Duration::from_secs(30), || {
        (doc_holds(&http, alice, &f1, "B1") && doc_holds(&http, alice, &f2, "B2")).then_some(())
    });
    if !c.check(
        "N-DOCS",
        quiet.is_some(),
        format!("F1 {f1} and F2 {f2} at bob, adopted by alice"),
    ) {
        return Err("N-DOCS failed".into());
    }
    let ic = wire.interceptor();
    let (from, to) = (f1.clone(), f2.clone());
    let injected = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let inj = Arc::clone(&injected);
    ic.set_rule(Box::new(move |f: &Frame| {
        if f.to == Side::A && (f.kind() == "Event" || f.kind() == "Batch") && f.contains(DEST) {
            let text = String::from_utf8_lossy(f.bytes).replace(&from, &to);
            inj.fetch_add(1, Ordering::SeqCst);
            return Action::PassThenInject(text.into_bytes());
        }
        Action::Pass
    }));
    let before = (
        metric(&http, alice, &f2, "pending_ops"),
        held_now(&http, alice, &f2),
    );
    let wrote = http.write(bob, &f1, &js.put(DEST, 'd'));
    let seen = wait_for(Duration::from_secs(15), || {
        (injected.load(Ordering::SeqCst) >= 1).then_some(())
    });
    c.check(
        "N-INJECTED",
        wrote.is_ok() && seen.is_some(),
        format!("bob's write {wrote:?}; {} frames toward alice carried {DEST} and were sent again for F2", injected.load(Ordering::SeqCst)),
    );
    let genuine = wait_for(Duration::from_secs(15), || {
        doc_holds(&http, alice, &f1, DEST).then_some(())
    });
    let mut refused = true;
    let window = Instant::now();
    while window.elapsed() < Duration::from_secs(5) {
        refused &= !doc_holds(&http, alice, &f2, DEST)
            && metric(&http, alice, &f2, "pending_ops") == Some(0)
            && held_now(&http, alice, &f2) == Some(0);
        thread::sleep(Duration::from_millis(200));
    }
    ic.clear_rule();
    c.check(
        "N-REFUSED",
        seen.is_some() && refused,
        format!(
            "F2 at alice over 5 s: serves {:?}; pending_ops {:?} -> {:?}; held {:?} -> {:?}; refused {:?}",
            http.state(alice, &f2),
            before.0,
            metric(&http, alice, &f2, "pending_ops"),
            before.1,
            held_now(&http, alice, &f2),
            kept_out(&http, alice, &f2)
        ),
    );
    c.check(
        "N-GENUINE",
        genuine.is_some(),
        format!("F1 at alice serves {:?}", http.state(alice, &f1)),
    );
    Ok(())
}

// =============================================================================
// TRANSFER-BINDING (checks 5 and 6)
// =============================================================================

pub const TRANSFER_BINDING: &[&str] = &[
    "B-UP",
    "B-F1",
    "B-REQUEST",
    "B-HELD",
    "B-BAD-SIGNATURE",
    "B-CHANGED-BYTES",
    "B-ADOPTED",
    "B-REASONS",
];

/// One hex digit of the transfer's signature changed (the first one, to the
/// next digit). DT.171: on the model store the statement and its signature
/// ride in the snapshot's `transfer` (GV.11).
fn alter_signature(v: &Value) -> Option<Vec<u8>> {
    let mut v = v.clone();
    let field = &mut v["snapshot"]["transfer"]["signature"];
    let text = field.as_str()?.to_owned();
    let mut chars: Vec<char> = text.chars().collect();
    let first = chars.first_mut()?;
    *first = if *first == '0' { '1' } else { '0' };
    *field = Value::String(chars.into_iter().collect());
    serde_json::to_vec(&v).ok()
}

/// One decimal digit of the snapshot changed, its `transfer` (the statement)
/// untouched. DT.171: the snapshot is the object the statement hashes without
/// `transfer` (GV.11).
fn alter_snapshot(v: &Value) -> Option<Vec<u8>> {
    let mut v = v.clone();
    let transfer = v["snapshot"].as_object_mut()?.remove("transfer")?;
    let text = serde_json::to_string(&v["snapshot"]).ok()?;
    let i = text.find(|ch: char| ch.is_ascii_digit())?;
    let mut bytes = text.into_bytes();
    bytes[i] = b'0' + (bytes[i] - b'0' + 1) % 10;
    let mut snapshot: Value = serde_json::from_slice(&bytes).ok()?;
    snapshot
        .as_object_mut()?
        .insert("transfer".into(), transfer);
    v["snapshot"] = snapshot;
    serde_json::to_vec(&v).ok()
}

/// `admission[<log>].transfers` at `p` (GV.11): refused since start, and
/// the latest refusal as `<token>: <text>`.
fn transfers(http: &Http, p: &Proc, log: &str) -> Value {
    http.view(p)
        .map(|v| v["admission"][log]["transfers"].clone())
        .unwrap_or(Value::Null)
}

pub fn transfer_binding(t: &dyn Row, wire: &dyn Wire, minted: Result<Minted, String>) {
    let mut c = Checks::new(t.prefix(), "TRANSFER-BINDING", TRANSFER_BINDING);
    let dir = scratch(&format!("nw18-{}-transfer-binding", t.transport()));
    let stopped = transfer_binding_run(&mut c, &dir, t.prefix(), wire, minted).err();
    c.report("wire", wire.report());
    c.finish(stopped);
}

fn transfer_binding_run(
    c: &mut Checks,
    dir: &Path,
    prefix: &str,
    wire: &dyn Wire,
    minted: Result<Minted, String>,
) -> Result<(), String> {
    let http = Http::new();
    let js = Json::new();
    let digest = json_digest();
    let minted = minted.map_err(|e| blocked(c, "B-UP", format!("gov-mint: {e}")))?;
    let procs = wired(c, "B-UP", dir, wire, &minted, "carol", CAROL)?;
    let (alice, carol) = (&procs[0], &procs[1]);
    let f1 = http
        .register(alice, None, &digest)
        .and_then(|f| http.write(alice, &f, &js.put("A0", 'a')).map(|_| f))
        .map_err(|e| blocked(c, "B-F1", e))?;
    c.check(
        "B-F1",
        doc_holds(&http, alice, &f1, "A0"),
        format!("F1 {f1} at alice"),
    );
    let ic = wire.interceptor();
    let requested: Arc<Mutex<Vec<(Instant, String)>>> = Arc::default();
    let req = Arc::clone(&requested);
    let doc = f1.clone();
    // DT.171: the model store answers one state request with one answer and,
    // once an answer is refused, retires the request and asks again (NW.49,
    // no nonce): the altered signature goes with the first request's answer,
    // the changed snapshot with the second's, and the third answer passes.
    let mut answers = 0usize;
    ic.set_rule(Box::new(move |f: &Frame| {
        let for_f1 = f.json.is_some_and(|v| v["log_id"] == json!(doc));
        if f.to == Side::A && f.kind() == "StateRequest" && for_f1 {
            let id = f.json.map(|v| v["id"].to_string()).unwrap_or_default();
            req.lock().expect("requests").push((Instant::now(), id));
            return Action::Pass;
        }
        if f.to == Side::B && f.kind() == "StateResponse" && for_f1 {
            answers += 1;
            return if answers <= 2 {
                Action::Hold
            } else {
                Action::Pass
            };
        }
        Action::Pass
    }));
    let joined = http.register(carol, Some(&f1), &digest);
    let got = wait_for(Duration::from_secs(15), || {
        (ic.held().len() == 1).then_some(())
    });
    let t0 = requested
        .lock()
        .expect("requests")
        .first()
        .map(|(at, _)| *at);
    c.check(
        "B-REQUEST",
        joined.is_ok() && t0.is_some(),
        format!(
            "carol's join {joined:?}; requests toward alice {:?}",
            requested
                .lock()
                .expect("requests")
                .iter()
                .map(|(_, n)| n.clone())
                .collect::<Vec<_>>()
        ),
    );
    let held = ic.held();
    c.check(
        "B-HELD",
        got.is_some() && held.len() == 1,
        format!("{} StateResponse held toward carol", held.len()),
    );
    let (Some(t0), Some((_, original))) = (t0, held.first()) else {
        ic.clear_rule();
        return Err("no request or no response to work on".into());
    };
    let v: Value = serde_json::from_slice(original)
        .map_err(|e| format!("the held response does not parse: {e}"))?;
    // The refusals counted while the latest one is `token`'s.
    let refused = |token: &str| {
        let t = transfers(&http, carol, &f1);
        let latest = t["last"]
            .as_str()
            .is_some_and(|l| l.starts_with(&format!("{token}: ")));
        if latest {
            t["refused"].as_u64().unwrap_or(0)
        } else {
            0
        }
    };
    let bad = alter_signature(&v).ok_or("the response carries no signature")?;
    let sent_bad = ic.inject_like(0, &bad);
    let bad_seen = wait_for(Duration::from_secs(3), || {
        (refused("bad_signature") >= 1).then_some(())
    });
    c.check(
        "B-BAD-SIGNATURE",
        sent_bad && bad_seen.is_some() && !doc_holds(&http, carol, &f1, "A0"),
        format!(
            "altered signature sent {sent_bad}; carol's transfers {}; serves {:?}",
            transfers(&http, carol, &f1),
            http.state(carol, &f1)
        ),
    );
    // The second request's answer, held as the first was.
    let second = wait_for(Duration::from_secs(15), || {
        (ic.held().len() == 2).then_some(())
    });
    let v2: Value = match (second, ic.held().get(1)) {
        (Some(()), Some((_, bytes))) => serde_json::from_slice(bytes)
            .map_err(|e| format!("the second held response does not parse: {e}"))?,
        _ => {
            c.check(
                "B-CHANGED-BYTES",
                false,
                format!(
                    "no second answer held toward carol; requests {}",
                    requested.lock().expect("requests").len()
                ),
            );
            ic.clear_rule();
            return Err("no second answer to change".into());
        }
    };
    let changed = alter_snapshot(&v2).ok_or("the snapshot text holds no digit")?;
    let sent_changed = ic.inject_like(1, &changed);
    let changed_seen = wait_for(Duration::from_secs(3), || {
        (refused("snapshot_mismatch") >= 2).then_some(())
    });
    c.check(
        "B-CHANGED-BYTES",
        sent_changed && changed_seen.is_some() && !doc_holds(&http, carol, &f1, "A0"),
        format!(
            "altered snapshot sent {sent_changed}; carol's transfers {}; serves {:?}",
            transfers(&http, carol, &f1),
            http.state(carol, &f1)
        ),
    );
    // The third request's answer passes untouched and is adopted.
    let _ = prefix;
    let adopted = wait_for(Duration::from_secs(15), || {
        let mine = http.state(carol, &f1)?;
        (holds(&mine, "A0") && Some(&mine) == http.state(alice, &f1).as_ref()).then_some(())
    });
    c.check(
        "B-ADOPTED",
        adopted.is_some(),
        format!(
            "{} ms after the first request; carol serves {:?}",
            t0.elapsed().as_millis(),
            http.state(carol, &f1)
        ),
    );
    // The two held originals answer retired requests: released last, once
    // the rule is cleared, so they can change nothing counted below.
    let n_requests = requested.lock().expect("requests").len();
    let table = transfers(&http, carol, &f1);
    ic.clear_rule();
    let released = ic.release();
    c.report(
        "released",
        format!("{released} held originals released after B-ADOPTED"),
    );
    // Two refusals, the second the changed snapshot's (the first, the altered
    // signature's, is B-BAD-SIGNATURE's latest), and one request per answer.
    let exact = table["refused"] == json!(2)
        && table["last"]
            .as_str()
            .is_some_and(|l| l.starts_with("snapshot_mismatch: "));
    c.check(
        "B-REASONS",
        exact && n_requests == 3,
        format!("carol's transfers {table}; requests sent {n_requests}"),
    );
    Ok(())
}

// =============================================================================
// EARLY (check 7)
// =============================================================================

pub const EARLY: &[&str] = &[
    "E-ZED-WROTE",
    "E-HTTP-FIRST",
    "E-HTTP-NEVER-UNGOVERNED",
    "E-UP",
    "E-FRAME-HELD",
    "E-FRAME-NEVER",
];

pub fn early(t: &dyn Row, topo: Topo) {
    let case = format!("EARLY-{}", topo.tag());
    let mut c = Checks::new(t.prefix(), &case, EARLY);
    let dir = scratch(&format!("nw18-{}-{}", t.transport(), case.to_lowercase()));
    let stopped = early_run(&mut c, &dir, t, topo).err();
    c.finish(stopped);
}

/// The handle the writer thread has on dt-zed0: its base URL.
struct ZedHandle {
    name: String,
    id: String,
    base: String,
}

impl ZedHandle {
    fn write(&self, http: &Http) -> Result<(), String> {
        let body = serde_json::to_string(&install_op()).map_err(|e| e.to_string())?;
        let (status, answer) =
            http.post(&self.base, &format!("/api/model/{DEFAULT_LOG}/op"), &body)?;
        if status == 200 && answer["success"] == json!(true) {
            Ok(())
        } else {
            Err(format!(
                "{} ({}) answered {status}: {answer}",
                self.name, self.id
            ))
        }
    }
}

/// Every answer the poller had from `/api/governance`: status and session.
fn http_prober(
    ports: std::path::PathBuf,
    stop: Arc<AtomicBool>,
) -> thread::JoinHandle<Vec<(u16, Value)>> {
    thread::spawn(move || {
        let client = reqwest::blocking::Client::builder()
            .timeout(Duration::from_millis(500))
            .build()
            .expect("a client");
        let mut answers = Vec::new();
        let port = loop {
            if stop.load(Ordering::SeqCst) {
                return answers;
            }
            if let Some(p) = std::fs::read_to_string(&ports)
                .ok()
                .and_then(|t| serde_json::from_str::<Value>(&t).ok())
                .and_then(|v| v["http_port"].as_u64())
            {
                break p;
            }
            thread::sleep(Duration::from_millis(1));
        };
        let url = format!("http://127.0.0.1:{port}/api/governance");
        while !stop.load(Ordering::SeqCst) {
            if let Ok(r) = client.get(&url).send() {
                let status = r.status().as_u16();
                let body = r.json::<Value>().unwrap_or(Value::Null);
                answers.push((status, body));
            }
            thread::sleep(Duration::from_millis(2));
        }
        answers
    })
}

fn early_run(c: &mut Checks, dir: &Path, t: &dyn Row, topo: Topo) -> Result<(), String> {
    let http = Http::new();
    let rules = rules_dir(dir, false).to_string_lossy().to_string();
    let minted =
        mint_fixture(dir).map_err(|e| blocked(c, "E-ZED-WROTE", format!("gov-mint: {e}")))?;
    let ka = k(ALICE);
    // dt-zed0 and dt-alice, peers of each other (or of one router); dt-alice's
    // HTTP port polled from the moment she reports it, and dt-zed0's unsigned
    // write sent the moment dt-zed0 lists a link Connected (polled every
    // 2 ms), so the first frames dt-alice can serve carry it.
    let stop = Arc::new(AtomicBool::new(false));
    let prober = http_prober(dir.join("alice.ports.json"), Arc::clone(&stop));
    let mut a_env = minted.env(ALICE);
    a_env.push(("METAMODEL_DIR".into(), rules.clone()));
    a_env.extend(t.env(topo));
    let listed = matches!(topo, Topo::Listed);
    let with = |spec: Spec, peers: &[&str]| if listed { spec.peers(peers) } else { spec };
    let started = launch(
        dir,
        vec![
            with(
                Spec::new("zed0", ZED0, Program::ModelNode, zed0_env(t, topo)),
                &["alice"],
            ),
            with(
                Spec::new("alice", &ka, Program::ModelNode, a_env),
                &["zed0"],
            ),
        ],
    );
    let procs = match started {
        Ok(p) => p,
        Err(e) => {
            stop.store(true, Ordering::SeqCst);
            let _ = prober.join();
            return Err(blocked(c, "E-ZED-WROTE", e));
        }
    };
    let (zed, alice) = (&procs[0], &procs[1]);
    let linked_at: Arc<Mutex<Option<(Instant, Result<(), String>)>>> = Arc::default();
    let writer = {
        let (zbase, zname, zid) = (zed.base.clone(), zed.name.clone(), zed.id.clone());
        let into = Arc::clone(&linked_at);
        let ka = ka.clone();
        thread::spawn(move || {
            let http = Http::new();
            let begun = Instant::now();
            while begun.elapsed() < Duration::from_secs(60) {
                // dt-zed0's one peer is dt-alice: the first link it lists
                // Connected is hers.
                let linked = http
                    .get(&zbase, "/api/peers")
                    .ok()
                    .and_then(|(_, v)| v["peers"].as_array().cloned())
                    .and_then(|peers| {
                        peers
                            .iter()
                            .find(|p| p["status"] == json!("Connected"))
                            .map(|p| p["id"].as_str().unwrap_or("").to_owned())
                    });
                if let Some(seen) = linked {
                    let at = Instant::now();
                    let probe = ZedHandle {
                        name: zname.clone(),
                        id: zid.clone(),
                        base: zbase.clone(),
                    };
                    let wrote = probe
                        .write(&http)
                        .map_err(|e| format!("{e} (linked to {seen})"));
                    eprintln!(
                        "[nw18 early] dt-zed0 saw {seen} Connected (alice is {ka}) and wrote: {wrote:?}"
                    );
                    *into.lock().expect("linked") = Some((at, wrote));
                    return;
                }
                thread::sleep(Duration::from_millis(2));
            }
        })
    };
    let _ = writer.join();
    let wrote = linked_at.lock().expect("linked").clone();
    let zdel = metric(&http, zed, DEFAULT_LOG, "delivered_ops");
    c.check(
        "E-ZED-WROTE",
        wrote.as_ref().is_some_and(|(_, w)| w.is_ok()) && zdel == Some(1),
        format!(
            "dt-zed0 wrote on its default log as soon as it listed dt-alice Connected: {:?}; its delivered_ops {zdel:?}",
            wrote.as_ref().map(|(at, w)| (at.elapsed().as_millis(), w.clone()))
        ),
    );
    let up = await_health(&http, &[alice]);
    thread::sleep(Duration::from_secs(3));
    stop.store(true, Ordering::SeqCst);
    let answers = prober.join().unwrap_or_default();
    let first = answers.first().cloned();
    c.check(
        "E-HTTP-FIRST",
        first
            .as_ref()
            .is_some_and(|(s, b)| *s == 200 && b["session"] == json!(minted.session())),
        format!(
            "{} answers; the first {:?}",
            answers.len(),
            first.map(|(s, b)| (s, b["session"].clone()))
        ),
    );
    let other: Vec<u16> = answers
        .iter()
        .map(|(s, _)| *s)
        .filter(|s| *s != 200)
        .collect();
    c.check(
        "E-HTTP-NEVER-UNGOVERNED",
        !answers.is_empty() && other.is_empty(),
        format!(
            "{} answers, statuses other than 200: {other:?}",
            answers.len()
        ),
    );
    let w = t.witness(topo, alice);
    let mesh = await_mesh(&http, &[(alice, vec![ZED0.to_string()])]);
    c.check(
        "E-UP",
        up.is_ok() && w.is_ok() && mesh.is_ok(),
        format!("{up:?}; {w:?}; {mesh:?}"),
    );
    let held = wait_for(Duration::from_secs(20), || {
        (kept_out(&http, alice, DEFAULT_LOG)? >= 1).then_some(())
    });
    c.check(
        "E-FRAME-HELD",
        held.is_some(),
        format!(
            "alice's default log held and refused {:?}",
            kept_out(&http, alice, DEFAULT_LOG)
        ),
    );
    let mut never = true;
    let window = Instant::now();
    while window.elapsed() < Duration::from_secs(3) {
        never &= metric(&http, alice, DEFAULT_LOG, "delivered_ops") == Some(0);
        thread::sleep(Duration::from_millis(100));
    }
    c.check(
        "E-FRAME-NEVER",
        never,
        format!(
            "alice's default log delivered_ops {:?} (never dt-zed's write)",
            metric(&http, alice, DEFAULT_LOG, "delivered_ops")
        ),
    );
    Ok(())
}
