//! GV.04 L2 checks (vault spec/items/GV.04.md, step S4 of plan D3): model logs under
//! MOIRAI_GOVERNANCE=lite admit or hold every remote op by the governance fold. Driven in process
//! through the composition model_node uses, governed(factory(), Some(genesis)), and the port traits
//! only, with bodies passed as the node passes them. G's read_state is GET /api/governance without
//! "mode"; its "admission" and "decisions" keys are the contract the spec registers:
//!   admission[<log>] = {held, fenced, refused}: held now (any reason), held now as fenced,
//!                      refused at the gate since start
//!   decisions        = [{log, origin, decision: held|fenced|refused, cause}], oldest first

#[path = "../../adapters/interp/tests/nw31p/common.rs"]
mod common;

use common::{LOG as M, json, open_op, put};
use moirai_governance::policy::{Credential, Role};
use moirai_governance::{GenesisCertificate, GovOp, Policy, Principal};
use moirai_netstack::{LogId, Opaque, ReplicaFactory, ReplicaPort};
use moirai_netstack_governed::{GovernedFactory, governed, log_id};
use moirai_netstack_interp::{Factory, factory};
use serde_json::Value;

type Port = <GovernedFactory<Factory> as ReplicaFactory>::Replica;

struct Peer {
    id: &'static str,
    _factory: GovernedFactory<Factory>,
    model: Port,
    gov: Port,
}

fn genesis() -> GenesisCertificate {
    GenesisCertificate::create_unsigned(principal("a"), "gv04", Policy::default())
}

fn principal(who: &str) -> Principal {
    Principal::new(who).expect("a principal")
}

/// One replica: M opened first, as model_node opens its default log before G.
fn peer(id: &'static str, genesis: &GenesisCertificate) -> Peer {
    let mut f = governed(factory(), Some(genesis.clone()));
    let me = [id.to_string()];
    let model = f.open(M, id, &me);
    let gov = f.open(log_id(&genesis.session_id()).as_str(), id, &me);
    Peer {
        id,
        _factory: f,
        model,
        gov,
    }
}

fn gov_op(p: &mut Peer, op: GovOp) -> Opaque {
    let body = serde_json::to_value(op).expect("a governance op serializes");
    p.gov
        .submit(body)
        .unwrap_or_else(|e| panic!("set-up: {} refused a governance op: {e}", p.id))
}

fn admit(p: &mut Peer, who: &str) -> Opaque {
    gov_op(
        p,
        GovOp::Approve {
            principal: principal(who),
            role: Role::Member,
            credential: Credential::Human,
        },
    )
}

fn revoke(p: &mut Peer, who: &str) -> Opaque {
    gov_op(
        p,
        GovOp::Revoke {
            principal: principal(who),
        },
    )
}

/// Governance ops reach `to`'s G only; no model body moves.
fn g_take(to: &mut Peer, from: &str, body: &Opaque) {
    to.gov
        .apply_remote(from, body.clone())
        .unwrap_or_else(|e| panic!("set-up: {}'s G refused ops from {from}: {e}", to.id));
}

fn install(p: &mut Peer) -> Opaque {
    p.model
        .submit(json(&open_op()))
        .unwrap_or_else(|e| panic!("set-up: {} refused the Install: {e}", p.id))
}

fn write(p: &mut Peer, key: &str) -> Opaque {
    p.model
        .submit(json(&put(key, 'x')))
        .unwrap_or_else(|e| panic!("set-up: {} refused its write {key}: {e}", p.id))
}

fn take(to: &mut Peer, from: &str, body: &Opaque) -> Result<(), String> {
    to.model.apply_remote(from, body.clone())
}

fn took(to: &mut Peer, from: &str, body: &Opaque) {
    take(to, from, body)
        .unwrap_or_else(|e| panic!("set-up: {} refused a body from {from}: {e}", to.id));
}

/// What `asker` lacks of M, from `donor`, through the node's sync path
/// (sync_body, frontier_in, ops_since, batch_body), applied at `asker`.
fn sync(asker: &mut Peer, donor: &mut Peer) {
    let log = LogId::parse(M).expect("a log id");
    let since = asker.model.sync_body(&log);
    let frontier = donor.model.frontier_in(&since);
    let ops = donor
        .model
        .ops_since(frontier)
        .unwrap_or_else(|e| panic!("set-up: {} did not answer {}: {e}", donor.id, asker.id));
    let batch = donor.model.batch_body(&log, &[ops]);
    took(asker, donor.id, &batch);
}

/// `joiner` adopts `donor`'s state transfer of M.
fn transfer(joiner: &mut Peer, donor: &mut Peer) {
    let (snapshot, log) = donor
        .model
        .state_transfer(joiner.id)
        .unwrap_or_else(|| panic!("set-up: {} offers no transfer", donor.id))
        .unwrap_or_else(|e| panic!("set-up: {} refused {} a transfer: {e}", donor.id, joiner.id));
    joiner
        .model
        .adopt_transfer(donor.id, snapshot, log)
        .unwrap_or_else(|e| {
            panic!(
                "set-up: {} did not adopt {}'s transfer: {e}",
                joiner.id, donor.id
            )
        });
}

fn keys(p: &Peer) -> Vec<String> {
    let mut keys: Vec<String> = match p.model.read_state() {
        Value::Object(map) => map.keys().cloned().collect(),
        _ => Vec::new(),
    };
    keys.sort();
    keys
}

fn progress(p: &Peer) -> (u64, u64, u64) {
    let p = p.model.progress();
    (p.delivered, p.pending, p.retained)
}

fn short(v: &Value) -> String {
    v.to_string().chars().take(400).collect()
}

/// [held, fenced, refused] for M on `p`'s G read-out.
fn admission(p: &Peer) -> [u64; 3] {
    let view = p.gov.read_state();
    let entry = &view["admission"][M];
    let n = |k: &str| {
        entry[k].as_u64().unwrap_or_else(|| {
            panic!(
                "{}'s G read-out has no admission.{M}.{k}: {}",
                p.id,
                short(&view)
            )
        })
    };
    [n("held"), n("fenced"), n("refused")]
}

/// (decision, cause) of every decision on M about `origin`'s ops; a cause must be named.
fn decisions(p: &Peer, origin: &str) -> Vec<(String, String)> {
    let view = p.gov.read_state();
    let all = view["decisions"].as_array().unwrap_or_else(|| {
        panic!(
            "{}'s G read-out has no decisions list: {}",
            p.id,
            short(&view)
        )
    });
    all.iter()
        .filter(|d| d["log"] == M && d["origin"] == origin)
        .map(|d| {
            let cause = d["cause"].as_str().unwrap_or_default().to_string();
            assert!(
                !cause.is_empty(),
                "{} recorded a decision with no cause: {d}",
                p.id
            );
            (
                d["decision"].as_str().unwrap_or_default().to_string(),
                cause,
            )
        })
        .collect()
}

fn heads(p: &Peer) -> Vec<String> {
    p.gov.read_state()["heads"]
        .as_array()
        .map(|h| {
            h.iter()
                .filter_map(|x| x.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default()
}

/// A local write refused with its cause: the word member and every G head of the writer.
fn assert_refused_with_cause(p: &mut Peer, key: &str) {
    let before = keys(p);
    let refusal = match p.model.submit(json(&put(key, 'x'))) {
        Ok(_) => panic!(
            "{}'s write {key} was accepted though {} is not a member of its own fold",
            p.id, p.id
        ),
        Err(refusal) => refusal,
    };
    assert!(
        refusal.to_ascii_lowercase().contains("member"),
        "{}'s refusal does not name membership as its cause: {refusal}",
        p.id
    );
    for head in heads(p) {
        assert!(
            refusal.contains(&head),
            "{}'s refusal does not name G head {head}: {refusal}",
            p.id
        );
    }
    assert_eq!(
        keys(p),
        before,
        "{}'s refused write changed its state",
        p.id
    );
}

fn strings(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| s.to_string()).collect()
}

/// gm1's shape: c holds b's ops while its G lacks a head their gref names, and the governance
/// arrival alone delivers them.
#[test]
fn gv04_a_held_op_is_delivered_by_the_governance_arrival_alone() {
    let g = genesis();
    let (mut a, mut b, mut c) = (peer("a", &g), peer("b", &g), peer("c", &g));
    for who in ["b", "c"] {
        let op = admit(&mut a, who);
        g_take(&mut b, "a", &op);
        g_take(&mut c, "a", &op);
    }
    let open = install(&mut a);
    took(&mut b, "a", &open);
    took(&mut c, "a", &open);
    let e = admit(&mut a, "e");
    g_take(&mut b, "a", &e); // c does not hear it
    let b1 = write(&mut b, "b1");
    let b2 = write(&mut b, "b2");
    for body in [&b1, &b2] {
        assert_eq!(
            take(&mut c, "b", body),
            Ok(()),
            "a hold must answer Ok: the node stops a batch at the first Err"
        );
    }
    assert_eq!(
        keys(&c),
        Vec::<String>::new(),
        "c delivered ops whose gref names a G head it lacks"
    );
    assert_eq!(
        admission(&c)[0],
        2,
        "c neither delivered nor held b's two ops"
    );
    assert!(
        decisions(&c, "b").iter().any(|(d, _)| d == "held"),
        "c holds b's ops with no held decision on record"
    );
    // Nothing below is a model body.
    g_take(&mut c, "b", &e);
    assert_eq!(
        keys(&c),
        strings(&["b1", "b2"]),
        "the governance arrival did not release the held ops"
    );
    assert_eq!(
        admission(&c)[0],
        0,
        "c still counts ops as held after delivering them"
    );
}

/// gm2's shape: while c holds b1, neither a delta from c nor a state transfer from c carries it;
/// once c's G catches up, both do.
#[test]
fn gv04_a_held_op_is_never_served_to_a_third_peer() {
    let g = genesis();
    let mut a = peer("a", &g);
    let (mut b, mut c, mut d, mut j, mut k) = (
        peer("b", &g),
        peer("c", &g),
        peer("d", &g),
        peer("j", &g),
        peer("k", &g),
    );
    for who in ["b", "c", "d", "j", "k"] {
        let op = admit(&mut a, who);
        for p in [&mut b, &mut c, &mut d, &mut j, &mut k] {
            g_take(p, "a", &op);
        }
    }
    let open = install(&mut a);
    for p in [&mut b, &mut c, &mut d] {
        took(p, "a", &open);
    }
    let e = admit(&mut a, "e");
    g_take(&mut b, "a", &e);
    g_take(&mut d, "a", &e);
    let b1 = write(&mut b, "b1");
    assert_eq!(take(&mut c, "b", &b1), Ok(()), "a hold must answer Ok");
    assert_eq!(admission(&c)[0], 1, "set-up: c does not hold b1");
    sync(&mut d, &mut c);
    assert_eq!(
        keys(&d),
        Vec::<String>::new(),
        "c's delta to d carried an op c holds"
    );
    transfer(&mut j, &mut c);
    assert_eq!(
        keys(&j),
        Vec::<String>::new(),
        "c's state transfer to j carried an op c holds"
    );
    // The emptiness above is about the hold: the same two answers carry b1 once it is lifted.
    g_take(&mut c, "b", &e);
    assert_eq!(keys(&c), strings(&["b1"]), "set-up: c did not release b1");
    sync(&mut d, &mut c);
    assert_eq!(
        keys(&d),
        strings(&["b1"]),
        "c's delta to d lacks b1 after its release"
    );
    transfer(&mut k, &mut c);
    assert_eq!(
        keys(&k),
        strings(&["b1"]),
        "c's state transfer to k lacks b1 after its release"
    );
}

/// gm6's shape: b's op raced its revoke, a survivor's op names it; the three items reach r in
/// all six orders and r ends in one state, one hold count and one verdict.
#[test]
fn gv04_six_delivery_orders_give_one_verdict_per_op() {
    let g = genesis();
    let (mut a, mut b) = (peer("a", &g), peer("b", &g));
    let history = vec![admit(&mut a, "b"), admit(&mut a, "r")];
    for op in &history {
        g_take(&mut b, "a", op);
    }
    let open = install(&mut a);
    took(&mut b, "a", &open);
    let fenced = write(&mut b, "b1");
    took(&mut a, "b", &fenced);
    assert_eq!(keys(&a), strings(&["b1"]), "set-up: a did not deliver b1");
    let tying = write(&mut a, "a1");
    let revocation = revoke(&mut a, "b");

    #[derive(Clone, Copy, Debug)]
    enum Item {
        Revocation,
        Fenced,
        Tying,
    }
    use Item::*;
    const ORDERS: [[Item; 3]; 6] = [
        [Revocation, Fenced, Tying],
        [Revocation, Tying, Fenced],
        [Fenced, Revocation, Tying],
        [Fenced, Tying, Revocation],
        [Tying, Revocation, Fenced],
        [Tying, Fenced, Revocation],
    ];
    let mut answers = Vec::new();
    for order in ORDERS {
        let mut r = peer("r", &g);
        for op in &history {
            g_take(&mut r, "a", op);
        }
        took(&mut r, "a", &open);
        for item in order {
            match item {
                Revocation => g_take(&mut r, "a", &revocation),
                Fenced => assert_eq!(
                    take(&mut r, "b", &fenced),
                    Ok(()),
                    "{order:?}: b1 must be held or delivered, answered Ok"
                ),
                Tying => assert_eq!(take(&mut r, "a", &tying), Ok(()), "{order:?}: a1 refused"),
            }
        }
        answers.push((order, keys(&r), progress(&r), admission(&r)));
    }
    let (first, state, prog, adm) = answers[0].clone();
    assert_eq!(
        state,
        strings(&["a1", "b1"]),
        "{first:?}: b1 did not survive on a's tie"
    );
    assert_eq!(
        adm,
        [0, 0, 0],
        "{first:?}: something is still held or was refused"
    );
    for (order, s, p, ad) in &answers[1..] {
        assert_eq!(
            (s, p, ad),
            (&state, &prog, &adm),
            "{order:?} ended otherwise than {first:?}"
        );
    }
}

/// An admitted offline member pins the frontier; its revoke masks it after one round, a masked member's
/// op on its old view is held or refused visibly, its later local write is refused with its
/// cause, and a joiner admitted after the revoke keeps the mask through a state transfer.
#[test]
fn gv04_an_offline_admitted_member_pins_and_its_revoke_masks_it() {
    let g = genesis();
    let (mut a, mut b, mut c) = (peer("a", &g), peer("b", &g), peer("c", &g));
    let mut history = Vec::new();
    for who in ["b", "c"] {
        let op = admit(&mut a, who);
        g_take(&mut b, "a", &op);
        g_take(&mut c, "a", &op);
        history.push(op);
    }
    let open = install(&mut a);
    took(&mut b, "a", &open);
    took(&mut c, "a", &open); // c is offline from here on
    let round = |a: &mut Peer, b: &mut Peer, r: u32| {
        let x = write(a, &format!("a{r}"));
        took(b, "a", &x);
        let y = write(b, &format!("b{r}"));
        took(a, "b", &y);
    };
    for r in 1..=3 {
        round(&mut a, &mut b, r);
    }
    for p in [&a, &b] {
        let (delivered, _, retained) = progress(p);
        assert_eq!(
            delivered, 7,
            "set-up: {} delivered {delivered}, not 7",
            p.id
        );
        assert_eq!(
            retained, delivered,
            "{} folded ops the admitted offline member c lacks",
            p.id
        );
    }
    let mut table = a.model.members();
    assert_eq!(
        b.model.members(),
        table,
        "a and b order M's members differently"
    );
    table.sort();
    assert_eq!(
        table,
        strings(&["a", "b", "c"]),
        "M's member table is not the fold's"
    );

    let revocation = revoke(&mut a, "c");
    g_take(&mut b, "a", &revocation);
    history.push(revocation.clone());
    let pinned = |a: &Peer, b: &Peer, when: &str| {
        assert_eq!(
            progress(a).2,
            0,
            "{when}: a revoked silent member still pins a's frontier"
        );
        assert!(
            progress(b).2 <= 1,
            "{when}: a revoked silent member still pins b's frontier ({} retained)",
            progress(b).2
        );
    };
    // GV.19's ruling (Cam 2026-12-02): the mask waits for one write by every remaining writer.
    for p in [&a, &b] {
        assert_eq!(
            progress(p).2,
            7,
            "{} folded ops before the remaining writers showed the revoke",
            p.id
        );
    }
    round(&mut a, &mut b, 4);
    pinned(&a, &b, "a round after the revoke");

    // c, offline and unaware of its revoke, writes on its old view.
    let stale = write(&mut c, "c1");
    for p in [&mut a, &mut b] {
        let _ = take(p, "c", &stale);
        assert!(
            !keys(p).contains(&"c1".to_string()),
            "{} delivered masked c's op on its old view",
            p.id
        );
        let [_, fenced, refused] = admission(p);
        assert!(
            fenced + refused >= 1,
            "{} neither fenced nor refused masked c's op: it vanished",
            p.id
        );
        assert!(
            decisions(p, "c")
                .iter()
                .any(|(d, _)| d == "fenced" || d == "refused"),
            "{} has no fenced or refused decision on c's op",
            p.id
        );
    }
    // Once c holds its revoke, its later work is refused where it is written.
    g_take(&mut c, "a", &revocation);
    assert_refused_with_cause(&mut c, "c2");

    let welcome = admit(&mut a, "j");
    g_take(&mut b, "a", &welcome);
    history.push(welcome);
    let mut j = peer("j", &g);
    for op in &history {
        g_take(&mut j, "a", op);
    }
    transfer(&mut j, &mut a);
    assert_eq!(keys(&j), keys(&a), "j's adopted state differs from a's");
    assert_eq!(
        j.model.members(),
        a.model.members(),
        "j's member order differs from its donor's"
    );
    for r in 5..=6 {
        let x = write(&mut a, &format!("a{r}"));
        took(&mut b, "a", &x);
        took(&mut j, "a", &x);
        let y = write(&mut b, &format!("b{r}"));
        took(&mut a, "b", &y);
        took(&mut j, "b", &y);
        let z = write(&mut j, &format!("j{r}"));
        took(&mut a, "j", &z);
        took(&mut b, "j", &z);
    }
    assert_eq!(keys(&j), keys(&a), "j did not converge with a");
    assert_eq!(keys(&b), keys(&a), "b did not converge with a");
    assert!(
        progress(&j).2 <= 3,
        "j lost c's mask in the transfer: {} ops retained",
        progress(&j).2
    );
}

/// Every replica's M takes one member order from the fold, including a replica whose M was
/// opened while its G held only the genesis.
#[test]
fn gv04_model_logs_take_one_member_order_from_the_fold() {
    let g = genesis();
    let (mut a, mut b, mut c) = (peer("a", &g), peer("b", &g), peer("c", &g));
    for who in ["b", "c"] {
        let op = admit(&mut a, who);
        g_take(&mut b, "a", &op);
        g_take(&mut c, "a", &op);
    }
    let open = install(&mut a);
    took(&mut c, "a", &open);
    took(&mut b, "a", &open);
    let c1 = write(&mut c, "c1");
    took(&mut a, "c", &c1);
    took(&mut b, "c", &c1);
    let b1 = write(&mut b, "b1");
    took(&mut a, "b", &b1);
    took(&mut c, "b", &b1);
    let table = a.model.members();
    for p in [&b, &c] {
        assert_eq!(
            p.model.members(),
            table,
            "{} orders M's members otherwise than a",
            p.id
        );
    }
    let mut sorted = table.clone();
    sorted.sort();
    assert_eq!(
        sorted,
        strings(&["a", "b", "c"]),
        "M's member table is not the fold's"
    );
}

/// x holds G and M's Install but was never admitted: its local write is refused with its cause.
#[test]
fn gv04_a_non_member_local_write_is_refused_with_its_cause() {
    let g = genesis();
    let (mut a, mut x) = (peer("a", &g), peer("x", &g));
    let op = admit(&mut a, "b");
    g_take(&mut x, "a", &op);
    let open = install(&mut a);
    took(&mut x, "a", &open);
    assert_refused_with_cause(&mut x, "x1");
}

/// The first `gref` in a body, wherever its envelope puts it.
fn gref_in(v: &Value) -> Option<&Value> {
    match v {
        Value::Object(map) => map.get("gref").or_else(|| map.values().find_map(gref_in)),
        Value::Array(items) => items.iter().find_map(gref_in),
        _ => None,
    }
}

fn set_gref(v: &mut Value, gref: &Value) -> bool {
    match v {
        Value::Object(map) => match map.get_mut("gref") {
            Some(slot) => {
                *slot = gref.clone();
                true
            }
            None => map.values_mut().any(|x| set_gref(x, gref)),
        },
        Value::Array(items) => items.iter_mut().any(|x| set_gref(x, gref)),
        _ => false,
    }
}

/// Round 4 (A): j admits a5 while a2 to a4 are missing, so a5 waits in j's inbox, then j adopts
/// b's snapshot, which stops at a4. The adopt discards that inbox: a's resent a5, and a6 after
/// it, must deliver at j, and j converges with a and b.
#[test]
fn gv04_an_adopt_over_a_pending_inbox_delivers_the_resent_op() {
    let g = genesis();
    let (mut a, mut b, mut j) = (peer("a", &g), peer("b", &g), peer("j", &g));
    for who in ["b", "j"] {
        let op = admit(&mut a, who);
        g_take(&mut b, "a", &op);
        g_take(&mut j, "a", &op);
    }
    let open = install(&mut a);
    took(&mut b, "a", &open);
    for key in ["a2", "a3", "a4"] {
        let x = write(&mut a, key);
        took(&mut b, "a", &x);
    }
    let a5 = write(&mut a, "a5"); // b does not hear it yet
    took(&mut j, "a", &a5);
    assert_eq!(
        keys(&j),
        Vec::<String>::new(),
        "set-up: j delivered a5 without a's earlier ops"
    );
    transfer(&mut j, &mut b);
    assert_eq!(
        keys(&j),
        strings(&["a2", "a3", "a4"]),
        "set-up: j's adopted state is not b's"
    );
    took(&mut j, "a", &a5); // a resends it
    took(&mut b, "a", &a5);
    let a6 = write(&mut a, "a6");
    took(&mut j, "a", &a6);
    took(&mut b, "a", &a6);
    let all = strings(&["a2", "a3", "a4", "a5", "a6"]);
    assert_eq!(keys(&a), all, "set-up: a's own state");
    assert_eq!(keys(&b), all, "set-up: b did not deliver a5 and a6");
    assert_eq!(
        keys(&j),
        all,
        "j did not deliver the resent a5 (its inbox copy went with the adopt), so a6 waits behind it"
    );
    assert_eq!(progress(&j).1, 0, "j still has ops pending");
    assert_eq!(admission(&j), [0, 0, 0], "j still holds or refused ops");
}

/// Round 4 (B): j holds b1 as fenced (b's revoke is in j's fold and nothing j saw ties b1), then
/// adopts d's snapshot, which covers b1 and b2. The hold goes with the adopt; b3, which also raced
/// the revoke and survived on a's a2, is then not held behind it. Nothing j receives names b1, so
/// a hold kept past the adopt is never lifted.
#[test]
fn gv04_a_fenced_hold_the_adopted_snapshot_covers_is_dropped() {
    let g = genesis();
    let (mut a, mut b, mut d, mut j) = (peer("a", &g), peer("b", &g), peer("d", &g), peer("j", &g));
    for who in ["b", "d", "j"] {
        let op = admit(&mut a, who);
        for p in [&mut b, &mut d, &mut j] {
            g_take(p, "a", &op);
        }
    }
    let open = install(&mut a);
    took(&mut b, "a", &open);
    took(&mut d, "a", &open);
    let b1 = write(&mut b, "b1");
    let b2 = write(&mut b, "b2"); // names b1
    for body in [&b1, &b2] {
        took(&mut d, "b", body);
        took(&mut a, "b", body);
    }
    let b3 = write(&mut b, "b3"); // names b2
    took(&mut a, "b", &b3);
    let a2 = write(&mut a, "a2"); // names b3, before the revoke
    let revocation = revoke(&mut a, "b");
    g_take(&mut d, "a", &revocation);
    g_take(&mut j, "a", &revocation);
    assert_eq!(take(&mut j, "b", &b1), Ok(()), "a hold must answer Ok");
    assert_eq!(
        admission(&j),
        [1, 1, 0],
        "set-up: j does not hold b1 as fenced"
    );
    transfer(&mut j, &mut d);
    assert_eq!(
        keys(&j),
        strings(&["b1", "b2"]),
        "set-up: j's adopted state is not d's"
    );
    assert_eq!(
        admission(&j),
        [0, 0, 0],
        "j still holds b1 (fenced), which the snapshot it adopted already covers"
    );
    for p in [&mut j, &mut d] {
        assert_eq!(take(p, "b", &b3), Ok(()), "{}: a hold must answer Ok", p.id);
        took(p, "a", &a2);
    }
    let all = strings(&["a2", "b1", "b2", "b3"]);
    assert_eq!(keys(&a), all, "set-up: a's own state");
    assert_eq!(keys(&d), all, "set-up: d did not deliver b3 on a2's tie");
    assert_eq!(
        keys(&j),
        all,
        "j did not deliver b3 on a2's tie: b3 is held behind the covered b1"
    );
    assert_eq!(admission(&j), [0, 0, 0], "j still holds or refused ops");
}

/// Round 4 (C): c1 as a writer outside the lite gate would send it after c's revoke, declared at a
/// gref that holds the revoke, reaches b twice: one refusal, counted once, with one decision.
#[test]
fn gv04_an_unauthorized_op_received_twice_is_refused_once() {
    let g = genesis();
    let (mut a, mut b, mut c) = (peer("a", &g), peer("b", &g), peer("c", &g));
    for who in ["b", "c"] {
        let op = admit(&mut a, who);
        g_take(&mut b, "a", &op);
        g_take(&mut c, "a", &op);
    }
    let open = install(&mut a);
    took(&mut b, "a", &open);
    took(&mut c, "a", &open);
    let c1 = write(&mut c, "c1");
    let revocation = revoke(&mut a, "c");
    g_take(&mut b, "a", &revocation);
    let a1 = write(&mut a, "a1"); // declared after the revoke
    took(&mut b, "a", &a1);
    let after = gref_in(&a1)
        .expect("set-up: a1's body carries no gref")
        .clone();
    let mut late = c1.clone();
    assert!(
        set_gref(&mut late, &after),
        "set-up: c1's body carries no gref"
    );
    for _ in 0..2 {
        let _ = take(&mut b, "c", &late);
    }
    assert!(
        !keys(&b).contains(&"c1".to_string()),
        "b delivered c's op declared after its revoke"
    );
    let refused = decisions(&b, "c")
        .iter()
        .filter(|(d, _)| d == "refused")
        .count();
    assert_eq!(
        (admission(&b)[2], refused),
        (1, 1),
        "b's refusals of one op received twice (count, refused decisions)"
    );
}

/// Round 6 (6c): a refusal is not sticky. b refuses c1 declared after c's revoke (counted once, as
/// 6b), a then re-admits c (a later decision supersedes the revoke), and a resent c1 is judged
/// again at b's new heads and delivered, c's next op c2 too, and b converges with a, which
/// delivered c1. d is admitted and silent, so nothing is stable and c1 is never stale.
#[test]
fn gv04_a_refusal_is_not_sticky_after_readmission() {
    let g = genesis();
    let (mut a, mut b, mut c) = (peer("a", &g), peer("b", &g), peer("c", &g));
    for who in ["b", "c", "d"] {
        let op = admit(&mut a, who);
        g_take(&mut b, "a", &op);
        g_take(&mut c, "a", &op);
    }
    let open = install(&mut a);
    took(&mut b, "a", &open);
    took(&mut c, "a", &open);
    let c1 = write(&mut c, "c1");
    let revocation = revoke(&mut a, "c");
    g_take(&mut b, "a", &revocation);
    let a1 = write(&mut a, "a1"); // declared after the revoke
    took(&mut b, "a", &a1);
    let after = gref_in(&a1)
        .expect("set-up: a1's body carries no gref")
        .clone();
    let mut late = c1.clone();
    assert!(
        set_gref(&mut late, &after),
        "set-up: c1's body carries no gref"
    );
    let _ = take(&mut b, "c", &late);
    let refused = |p: &Peer| {
        decisions(p, "c")
            .iter()
            .filter(|(d, _)| d == "refused")
            .count()
    };
    assert_eq!(
        (admission(&b)[2], refused(&b), keys(&b)),
        (1, 1, strings(&["a1"])),
        "set-up: b does not refuse c1 declared after c's revoke once"
    );
    // A grant that differs from the first one in content, so it is its own decision, causally
    // after the revoke, and supersedes it (fold.rs a_later_decision_supersedes...); an identical
    // Approve would be a second vote for the first grant, which the revoke already superseded.
    let readmit = gov_op(
        &mut a,
        GovOp::Approve {
            principal: principal("c"),
            role: Role::Member,
            credential: Credential::Agent {
                accountable_to: principal("a"),
            },
        },
    );
    g_take(&mut b, "a", &readmit);
    g_take(&mut c, "a", &revocation);
    g_take(&mut c, "a", &readmit);
    took(&mut a, "c", &late);
    assert_eq!(
        keys(&a),
        strings(&["a1", "c1"]),
        "set-up: a does not deliver c1 once c is re-admitted"
    );
    assert_eq!(
        take(&mut b, "c", &late),
        Ok(()),
        "a resent copy must answer Ok"
    );
    assert!(
        keys(&b).contains(&"c1".to_string()),
        "b did not judge the resent c1 again after c's re-admission: its refusal stuck"
    );
    let c2 = write(&mut c, "c2");
    took(&mut c, "a", &a1);
    took(&mut a, "c", &c2);
    took(&mut b, "c", &c2);
    let all = strings(&["a1", "c1", "c2"]);
    assert_eq!(keys(&a), all, "set-up: a did not deliver c2");
    assert_eq!(keys(&c), all, "set-up: c's own state");
    assert_eq!(
        keys(&b),
        all,
        "b did not converge with a after c's re-admission"
    );
    assert_eq!(progress(&b).1, 0, "b still has ops pending");
    assert_eq!(
        (admission(&b), refused(&b)),
        ([0, 0, 1], 1),
        "b's admission after the re-admission (held, fenced, refused; refused decisions)"
    );
}
