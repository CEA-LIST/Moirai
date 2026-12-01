//! GV.09 L2 checks (vault spec/items/GV.09.md, decision 4 of the DT.167 review): a model
//! operation's signature and name bind the model log it was issued on. Driven in process through
//! the compositions model_node uses (signed(factory(), genesis, keypair) and governed(factory(),
//! Some(genesis))) and the port traits only, with bodies passed as the node passes them; GV.06's and
//! GV.04's rigs (moirai-interp/tests/gv06_signed.rs, gv04_admission.rs) with two model logs, A and B.
//! A body is moved from A to B by rewriting its log id, the one field ReplicaPort::apply_remote reads
//! to refuse another log's payload. A name is read where the port publishes it: the cuts a state
//! transfer carries, `[origin, seq, cut, name]`. Deterministic test seeds only, never a real key.

#[path = "../../adapters/interp/tests/nw31p/common.rs"]
mod common;

use common::{LOG as A, OTHER as B, json, open_op};
use moirai_governance::policy::{Credential, Role};
use moirai_governance::{GenesisCertificate, GovOp, Policy, Principal, ReplicaKeypair};
use moirai_netstack::{Opaque, ReplicaFactory, ReplicaPort};
use moirai_netstack_governed::{GovernedFactory, governed, log_id, signed};
use moirai_netstack_interp::{Factory, factory};
use serde_json::Value;

type Port = <GovernedFactory<Factory> as ReplicaFactory>::Replica;

struct Peer {
    id: String,
    _factory: GovernedFactory<Factory>,
    gov: Port,
    /// One port per model log, in the order opened.
    logs: Vec<Port>,
}

fn key(who: &str) -> ReplicaKeypair {
    ReplicaKeypair::from_phrase(&format!("gv09-{who}"))
}

/// A replica's id: its key's display id when signed, the bare name when lite.
fn id(who: &str, is_signed: bool) -> String {
    if is_signed {
        key(who).key().display_id()
    } else {
        who.to_string()
    }
}

fn genesis(is_signed: bool) -> GenesisCertificate {
    if is_signed {
        GenesisCertificate::create(&key("a"), "gv09", Policy::default())
    } else {
        GenesisCertificate::create_unsigned(
            Principal::new("a").expect("a principal"),
            "gv09",
            Policy::default(),
        )
    }
}

/// One replica hosting `logs` (model logs first, as model_node opens them) and G.
fn peer(who: &str, g: &GenesisCertificate, is_signed: bool, logs: &[&str]) -> Peer {
    let me = id(who, is_signed);
    let mut f = if is_signed {
        signed(factory(), g.clone(), key(who))
    } else {
        governed(factory(), Some(g.clone()))
    };
    let members = [me.clone()];
    let logs = logs.iter().map(|log| f.open(log, &me, &members)).collect();
    let gov = f.open(log_id(&g.session_id()).as_str(), &me, &members);
    Peer {
        id: me,
        _factory: f,
        gov,
        logs,
    }
}

/// a, founder, and b, admitted by a's approve, which b's G has taken.
fn pair(is_signed: bool, a_logs: &[&str], b_logs: &[&str]) -> (Peer, Peer) {
    let g = genesis(is_signed);
    let mut a = peer("a", &g, is_signed, a_logs);
    let mut b = peer("b", &g, is_signed, b_logs);
    let principal = Principal::new(id("b", is_signed)).expect("a principal");
    let approve = GovOp::Approve {
        principal,
        role: Role::Member,
        credential: Credential::Human,
    };
    let body = a
        .gov
        .submit(serde_json::to_value(approve).expect("a governance op serializes"))
        .unwrap_or_else(|e| panic!("set-up: a refused its approve of b: {e}"));
    b.gov
        .apply_remote(&a.id, body)
        .unwrap_or_else(|e| panic!("set-up: b's G refused a's approve: {e}"));
    (a, b)
}

fn install(p: &mut Peer, at: usize) -> Opaque {
    p.logs[at]
        .submit(json(&open_op()))
        .unwrap_or_else(|e| panic!("set-up: {} refused its Install on log {at}: {e}", p.id))
}

/// `body` with every string equal to log id `from` set to `to`: the same op, addressed to `to`.
fn readdress(body: &Value, from: &str, to: &str) -> Value {
    match body {
        Value::String(s) if s == from => Value::String(to.to_string()),
        Value::Array(v) => Value::Array(v.iter().map(|x| readdress(x, from, to)).collect()),
        Value::Object(m) => Value::Object(
            m.iter()
                .map(|(k, x)| (k.clone(), readdress(x, from, to)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// The name the port gives `origin`'s op `seq` on this log, from the cuts its state transfer carries.
fn name(port: &mut Port, owner: &str, to: &str, origin: &str, seq: u64) -> Value {
    let (snapshot, _) = port
        .state_transfer(to)
        .unwrap_or_else(|| panic!("set-up: {owner} offers no state transfer"))
        .unwrap_or_else(|e| panic!("set-up: {owner} refused a state transfer: {e}"));
    let cuts = snapshot["cuts"].as_array().unwrap_or_else(|| {
        panic!(
            "set-up: {owner}'s snapshot carries no cuts: {}",
            short(&snapshot)
        )
    });
    cuts.iter()
        .find(|c| c[0] == origin && c[1] == seq)
        .map(|c| c[3].clone())
        .unwrap_or_else(|| panic!("set-up: {owner}'s snapshot has no cut for {origin} {seq}"))
}

fn short(v: &Value) -> String {
    v.to_string().chars().take(300).collect()
}

/// (decision, cause) of every decision on `log` about `origin`'s ops, from G's read-out.
fn decisions(p: &Peer, log: &str, origin: &str) -> Vec<(String, String)> {
    let view = p.gov.read_state();
    view["decisions"]
        .as_array()
        .unwrap_or_else(|| {
            panic!(
                "{}'s G read-out has no decisions list: {}",
                p.id,
                short(&view)
            )
        })
        .iter()
        .filter(|d| d["log"] == log && d["origin"] == origin)
        .map(|d| {
            (
                d["decision"].as_str().unwrap_or_default().to_string(),
                d["cause"].as_str().unwrap_or_default().to_string(),
            )
        })
        .collect()
}

/// Signed: a's Install on A, moved to B, is refused at b's B with a cause, and is admitted on A.
#[test]
fn gv09_signed_an_op_moved_to_another_model_log_is_refused_with_its_cause() {
    let (mut a, mut b) = pair(true, &[A], &[A, B]);
    let body = install(&mut a, 0);
    b.logs[0]
        .apply_remote(&a.id, body.clone())
        .unwrap_or_else(|e| panic!("control: b's A refused a's Install on A: {e}"));
    let on_a = b.logs[0].progress();
    assert!(
        on_a.delivered == 1 && on_a.pending == 0,
        "control: a's Install on A is not delivered at b's A: delivered {}, pending {}",
        on_a.delivered,
        on_a.pending
    );
    let moved = readdress(&body, A, B);
    assert_ne!(moved, body, "GV09 HARNESS: the body names no log id {A}");
    let answer = b.logs[1].apply_remote(&a.id, moved);
    let on_b = b.logs[1].progress();
    let refused: Vec<(String, String)> = decisions(&b, B, &a.id)
        .into_iter()
        .filter(|(d, _)| d == "refused")
        .collect();
    let named = |cause: &str| {
        let c = cause.to_ascii_lowercase();
        c.contains("signature") || c.contains("log")
    };
    assert!(
        on_b.delivered == 0 && on_b.pending == 0,
        "a's op signed for A was taken on B: delivered {}, pending {} (apply_remote {answer:?}, decisions {refused:?})",
        on_b.delivered,
        on_b.pending
    );
    assert!(
        matches!(&answer, Err(e) if named(e)) || refused.iter().any(|(_, c)| named(c)),
        "the op moved to B is not refused with a cause naming the signature or the log: apply_remote {answer:?}, decisions {refused:?}"
    );
}

/// Lite and signed: one op issued alike on A and B gets two names, and b names it as a does.
fn two_names(is_signed: bool) {
    let (mut a, mut b) = pair(is_signed, &[A, B], &[A]);
    let body = install(&mut a, 0);
    install(&mut a, 1);
    b.logs[0]
        .apply_remote(&a.id, body)
        .unwrap_or_else(|e| panic!("control: b's A refused a's Install: {e}"));
    let mode = if is_signed { "signed" } else { "lite" };
    let on_a = name(&mut a.logs[0], "a's A", &b.id, &a.id, 1);
    let on_b = name(&mut a.logs[1], "a's B", &b.id, &a.id, 1);
    let at_b = name(&mut b.logs[0], "b's A", &a.id, &a.id, 1);
    assert!(
        on_a.is_string() && on_b.is_string(),
        "{mode}: an op without a name: A {on_a}, B {on_b}"
    );
    assert_ne!(
        on_a, on_b,
        "{mode}: one op issued alike on A and B has one name, {on_a}: the name does not bind the log"
    );
    assert_eq!(
        at_b, on_a,
        "{mode}: b names a's op on A {at_b}, a names it {on_a}"
    );
}

#[test]
fn gv09_lite_names_bind_the_model_log() {
    two_names(false);
}

#[test]
fn gv09_signed_names_bind_the_model_log() {
    two_names(true);
}
