//! ST.27 oracle (vault spec/items/ST.27.md), the adapters on the store: rows read back from the file of
//! a running node replay into a fresh replica that shows the same. "st27_reader" is the second process
//! of tests/st27/nodes.py: with ST27_READ it reads that directory and prints one JSON line.

#[path = "../../interp/tests/nw31p/common.rs"]
mod nw31p;
#[path = "../../interp/tests/st27/replay.rs"]
mod replay;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use moirai_governance::policy::{Credential, Role};
use moirai_governance::{GenesisCertificate, GovOp, Policy, Principal, ReplicaKeypair, SignedGovOp};
use moirai_netstack::{Opaque, ReplicaFactory, ReplicaPort};
use moirai_netstack_governed::{Row, governed, log_id, signed};
use moirai_netstack_interp::factory;
use moirai_netstack_store::{Store, read};
use nw31p::{LOG, OTHER, json, open_op, put};
use replay::*;
use serde_json::{Value, json as j};

const LOGS: [&str; 2] = [LOG, OTHER];

fn key(who: &str) -> ReplicaKeypair {
    ReplicaKeypair::from_phrase(&format!("st27-{who}"))
}

struct Node {
    id: String,
    logs: Vec<Port>,
    gov: Option<Port>,
    store: Store,
    dir: PathBuf,
}

/// "mode" is off, lite or signed.
fn open(mode: &str, who: &str, genesis: &Option<GenesisCertificate>) -> Node {
    let id = if mode == "signed" { key(who).public().display_id() } else { who.to_string() };
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("st27-replay-{mode}-{who}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let store = Store::open(&dir, &id, Duration::from_millis(50)).expect("opens");
    let members = if mode == "off" { vec!["a".into(), "b".into()] } else { vec![id.clone()] };
    let mut inner = factory();
    inner.record_to(store.recorder());
    let mut f = match genesis {
        Some(genesis) if mode == "signed" => signed(inner, genesis.clone(), key(who)),
        genesis => governed(inner, genesis.clone()),
    };
    f.record_to(store.recorder());
    let logs = LOGS.map(|log| f.open(log, &id, &members)).into();
    let gov = genesis.as_ref().map(|g| f.open(log_id(&g.session_id()).as_str(), &id, &members));
    Node { id, logs, gov, store, dir }
}

/// a and b, two logs: both write while apart, then exchange everything. Each one's file replays to what
/// it shows.
#[test]
fn st27_the_saved_rows_replay_to_the_same_state() {
    for mode in ["off", "lite", "signed"] {
        let genesis = match mode {
            "off" => None,
            "lite" => Some(GenesisCertificate::create_unsigned(Principal::new("a").expect("a principal"), "st27", Policy::default())),
            _ => Some(GenesisCertificate::create(&key("a"), "st27", Policy::default())),
        };
        let mut nodes = [open(mode, "a", &genesis), open(mode, "b", &genesis)];
        let [a, b] = &mut nodes;
        let pass = |from: &str, to: &mut Port, body: &Opaque| to.apply_remote(from, body.clone()).expect("taken");
        if let (Some(from), Some(to)) = (&mut a.gov, &mut b.gov) {
            let principal = Principal::from_display_id(&b.id).or_else(|| Principal::new("b")).expect("a principal");
            let op = GovOp::Approve { principal, role: Role::Member, credential: Credential::Human };
            let body = from.submit(serde_json::to_value(op).expect("JSON")).expect("set-up: admitted");
            pass(&a.id, to, &body);
        }
        for log in 0..2 {
            let body = a.logs[log].submit(json(&open_op())).expect("set-up: opened");
            pass(&a.id, &mut b.logs[log], &body);
            let mut apart = Vec::new();
            for k in 0..5 {
                for (who, node) in [&mut *a, &mut *b].into_iter().enumerate() {
                    apart.push((who, node.logs[log].submit(json(&put(&format!("{who}{k}"), 'x'))).expect("set-up")));
                }
            }
            for (who, body) in apart.iter().rev() {
                match who {
                    0 => pass(&a.id, &mut b.logs[log], body),
                    _ => pass(&b.id, &mut a.logs[log], body),
                }
            }
        }
        for node in &nodes {
            let start = Instant::now();
            while node.store.saved() < node.store.last() || node.store.last() == 0 {
                assert!(start.elapsed() < Duration::from_secs(10), "{mode} {}: saved {} of {}", node.id, node.store.saved(), node.store.last());
                std::thread::sleep(Duration::from_millis(5));
            }
            let rows: Vec<Row> = read(&node.dir).expect("reads").rows.into_iter().map(|(_, row)| row).collect();
            order(&rows, &BTreeMap::new()).unwrap_or_else(|e| panic!("{mode} {}: {e}", node.id));
            let ops = rows.iter().filter(|row| matches!(row, Row::Op(_))).count();
            assert_eq!(ops, 22, "{mode} {}: the ops of both logs, the opening ones too", node.id);
            let (logs, gov) = replay(genesis.clone(), &rows).unwrap_or_else(|e| panic!("{mode} {}: {e}", node.id));
            for (log, port) in LOGS.iter().zip(&node.logs) {
                assert_eq!(logs[*log], shown(port), "{mode} {}: log {log}", node.id);
            }
            assert_eq!(gov, node.gov.as_ref().map(fold), "{mode} {}: G", node.id);
        }
    }
}

/// ST27_READ: the directory. ST27_GENESIS: a file with the genesis op, under governance. ST27_LOGS: the
/// logs to replay, comma-separated (others are only listed). Prints "ST27 " and one JSON object:
/// owner, rows as [number, kind, log, author, seq, local] ("op"), [number, "member", id],
/// [number, "gov", hash] or [number, "state", log], the first thing wrong with their order, and the
/// replayed logs and fold, or why they do not replay.
#[test]
fn st27_reader() {
    let Ok(dir) = std::env::var("ST27_READ") else { return };
    let stored = match read(Path::new(&dir)) {
        Ok(stored) => stored,
        Err(e) => {
            println!("ST27 {}", j!({ "error": e.to_string() }));
            return;
        }
    };
    let list: Vec<Value> = stored.rows.iter().map(|(n, row)| match row {
        Row::Op(op) => j!([n, "op", op.log, op.author, op.seq, op.local]),
        Row::Member { id } => j!([n, "member", id]),
        Row::Gov { hash, .. } => j!([n, "gov", hash]),
        Row::State { log, .. } => j!([n, "state", log]),
    }).collect();
    let wanted = std::env::var("ST27_LOGS").unwrap_or_default();
    let rows: Vec<Row> = stored.rows.into_iter().map(|(_, row)| row).filter(|row| match row {
        Row::Op(op) => wanted.split(',').any(|log| log == op.log),
        _ => true,
    }).collect();
    let genesis = std::env::var("ST27_GENESIS").ok().map(|path| {
        let text = std::fs::read_to_string(path).expect("the genesis file");
        let op: SignedGovOp = serde_json::from_str(&text).expect("the genesis op");
        GenesisCertificate::from_signed(op).expect("a genesis")
    });
    let mut out = j!({ "owner": stored.owner, "rows": list, "order": order(&rows, &BTreeMap::new()).err() });
    match replay(genesis, &rows) {
        Ok((logs, fold)) => {
            let logs: BTreeMap<String, Value> = logs.into_iter().map(|(log, s)| (log, j!({ "state": s.state, "delivered": s.delivered }))).collect();
            out["logs"] = j!(logs);
            out["fold"] = j!(fold);
        }
        Err(e) => out["replay"] = j!(e),
    }
    println!("ST27 {out}");
}
