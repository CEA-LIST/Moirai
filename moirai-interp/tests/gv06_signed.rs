//! GV.06 L2 checks (vault spec/items/GV.06.md, step S6 of plan D3): model logs and G under
//! MOIRAI_GOVERNANCE=signed, the gov-crypto build. Driven in process through the composition
//! model_node uses under signed, signed(factory(), genesis, keypair), and the port traits only,
//! with bodies passed as the node passes them. A replica's id is its key's display id
//! (gov_bootstrap's `id` column). Deterministic test seeds only, never a real key.
//!
//! Contract the spec registers, besides GV.04's (admission, decisions):
//!   G's read_state: gov_refused = governance ops refused at receive since start; equivocators =
//!     the display ids the fold names as equivocators; each G refusal is also a decision
//!     {log: <G's log id>, origin, decision: "refused", cause}
//!   model bodies: each event's signature sits in its cut, the object holding its `gref`, under
//!     `signature` (omitted when unsigned, round 3 ruling); a refusal for a bad, malformed or
//!     missing signature names "signature"
//!
//! The first eight tests are GV.04's in-process tests (moirai-interp/tests/gv04_admission.rs at
//! 188e5b8) with their bodies unchanged and their helpers taking a seed name for each replica;
//! GV.04's 6b and 6c rewrite a body's gref, which a signature now refutes, so they are not ported.
#![cfg(feature = "gov-crypto")]

#[path = "../../adapters/interp/tests/nw31p/common.rs"]
mod common;

use common::{LOG as M, json, open_op, put};
use moirai_governance::policy::{Credential, Role};
use moirai_governance::seam::hash::Hash;
use moirai_governance::{
    GenesisCertificate, GovOp, Policy, Principal, ReplicaKeypair, SignedGovOp,
};
use moirai_netstack::{LogId, Opaque, ReplicaFactory, ReplicaPort};
use moirai_netstack_governed::{GovernedFactory, log_id, signed};
use moirai_netstack_interp::{Factory, factory};
use serde_json::{Value, json as j};

type Port = <GovernedFactory<Factory> as ReplicaFactory>::Replica;

struct Peer {
    id: String,
    glog: String,
    factory: GovernedFactory<Factory>,
    model: Port,
    gov: Port,
}

/// The keypair a seed name derives, as MOIRAI_GOV_SEED would.
fn key(who: &str) -> ReplicaKeypair {
    ReplicaKeypair::from_phrase(&format!("gv06-{who}"))
}

/// What the replica seeded `who` answers to on the wire.
fn id(who: &str) -> String {
    key(who).public().display_id()
}

fn principal(who: &str) -> Principal {
    key(who).public()
}

/// The display ids of `who`, sorted.
fn ids(who: &[&str]) -> Vec<String> {
    let mut v: Vec<String> = who.iter().map(|w| id(w)).collect();
    v.sort();
    v
}

fn genesis() -> GenesisCertificate {
    GenesisCertificate::create(&key("a"), "gv06", Policy::default())
}

/// One replica: M opened first, as model_node opens its default log before G.
fn peer(who: &str, genesis: &GenesisCertificate) -> Peer {
    let me = id(who);
    let glog = log_id(&genesis.session_id()).as_str().to_string();
    let mut f = signed(factory(), genesis.clone(), key(who));
    let members = [me.clone()];
    let model = f.open(M, &me, &members);
    let gov = f.open(&glog, &me, &members);
    Peer {
        id: me,
        glog,
        factory: f,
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
        .apply_remote(&id(from), body.clone())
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
    to.model.apply_remote(&id(from), body.clone())
}

fn took(to: &mut Peer, from: &str, body: &Opaque) {
    take(to, from, body)
        .unwrap_or_else(|e| panic!("set-up: {} refused a body from {from}: {e}", to.id));
}

/// What `asker` lacks of M, from `donor`, as the node's sync path builds it (sync_body,
/// frontier_in, ops_since, batch_body).
fn batch_from(asker: &Peer, donor: &mut Peer) -> Opaque {
    let log = LogId::parse(M).expect("a log id");
    let since = asker.model.sync_body(&log);
    let frontier = donor.model.frontier_in(&since);
    let ops = donor
        .model
        .ops_since(frontier)
        .unwrap_or_else(|e| panic!("set-up: {} did not answer {}: {e}", donor.id, asker.id));
    donor.model.batch_body(&log, &[ops])
}

/// What `asker` lacks of M, from `donor`, applied at `asker`.
fn sync(asker: &mut Peer, donor: &mut Peer) {
    let batch = batch_from(asker, donor);
    asker
        .model
        .apply_remote(&donor.id, batch)
        .unwrap_or_else(|e| {
            panic!(
                "set-up: {} refused a batch from {}: {e}",
                asker.id, donor.id
            )
        });
}

/// `joiner` adopts `donor`'s state transfer of M.
fn transfer(joiner: &mut Peer, donor: &mut Peer) {
    let (snapshot, log) = donor
        .model
        .state_transfer(&joiner.id)
        .unwrap_or_else(|| panic!("set-up: {} offers no transfer", donor.id))
        .unwrap_or_else(|e| panic!("set-up: {} refused {} a transfer: {e}", donor.id, joiner.id));
    joiner
        .model
        .adopt_transfer(&donor.id, snapshot, log)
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

/// (decision, cause) of every decision on `log` about `origin`'s ops (any origin when None);
/// a cause must be named.
fn decisions_on(p: &Peer, log: &str, origin: Option<&str>) -> Vec<(String, String)> {
    let view = p.gov.read_state();
    let all = view["decisions"].as_array().unwrap_or_else(|| {
        panic!(
            "{}'s G read-out has no decisions list: {}",
            p.id,
            short(&view)
        )
    });
    all.iter()
        .filter(|d| d["log"] == log && origin.is_none_or(|o| d["origin"] == id(o)))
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

/// (decision, cause) of every decision on M about `origin`'s ops.
fn decisions(p: &Peer, origin: &str) -> Vec<(String, String)> {
    decisions_on(p, M, Some(origin))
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
fn gv06_signed_a_held_op_is_delivered_by_the_governance_arrival_alone() {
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
fn gv06_signed_a_held_op_is_never_served_to_a_third_peer() {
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
fn gv06_signed_six_delivery_orders_give_one_verdict_per_op() {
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
fn gv06_signed_an_offline_admitted_member_pins_and_its_revoke_masks_it() {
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
        ids(&["a", "b", "c"]),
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
fn gv06_signed_model_logs_take_one_member_order_from_the_fold() {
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
        ids(&["a", "b", "c"]),
        "M's member table is not the fold's"
    );
}

/// x holds G and M's Install but was never admitted: its local write is refused with its cause.
#[test]
fn gv06_signed_a_non_member_local_write_is_refused_with_its_cause() {
    let g = genesis();
    let (mut a, mut x) = (peer("a", &g), peer("x", &g));
    let op = admit(&mut a, "b");
    g_take(&mut x, "a", &op);
    let open = install(&mut a);
    took(&mut x, "a", &open);
    assert_refused_with_cause(&mut x, "x1");
}

/// Round 4 (A): j admits a5 while a2 to a4 are missing, so a5 waits in j's inbox, then j adopts
/// b's snapshot, which stops at a4. The adopt discards that inbox: a's resent a5, and a6 after
/// it, must deliver at j, and j converges with a and b.
#[test]
fn gv06_signed_an_adopt_over_a_pending_inbox_delivers_the_resent_op() {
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
fn gv06_signed_a_fenced_hold_the_adopted_snapshot_covers_is_dropped() {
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

/// The `signature` of every event's cut in a body, in order: one per object holding a `gref`.
fn signatures(v: &Value) -> Vec<Value> {
    fn walk(v: &Value, out: &mut Vec<Value>) {
        match v {
            Value::Object(map) => {
                if map.contains_key("gref") {
                    out.push(map.get("signature").cloned().unwrap_or(Value::Null));
                }
                map.values().for_each(|x| walk(x, out));
            }
            Value::Array(items) => items.iter().for_each(|x| walk(x, out)),
            _ => {}
        }
    }
    let mut out = Vec::new();
    walk(v, &mut out);
    out
}

/// `body` with the signature of its `nth` event's cut set to `to`.
fn with_signature(body: &Value, nth: usize, to: &Value) -> Value {
    fn set(v: &mut Value, nth: &mut usize, to: &Value) -> bool {
        match v {
            Value::Object(map) => {
                if map.contains_key("gref") {
                    if *nth == 0 {
                        map.insert("signature".to_string(), to.clone());
                        return true;
                    }
                    *nth -= 1;
                }
                map.values_mut().any(|x| set(x, nth, to))
            }
            Value::Array(items) => items.iter_mut().any(|x| set(x, nth, to)),
            _ => false,
        }
    }
    let mut out = body.clone();
    assert!(
        set(&mut out, &mut nth.clone(), to),
        "set-up: the body has no cut {nth}: {}",
        short(body)
    );
    out
}

/// The refused decisions on M about `origin`'s ops, each of which must name the signature.
fn signature_refusals(p: &Peer, origin: &str) -> usize {
    let refused: Vec<(String, String)> = decisions(p, origin)
        .into_iter()
        .filter(|(d, _)| d == "refused")
        .collect();
    for (_, cause) in &refused {
        assert!(
            cause.to_ascii_lowercase().contains("signature"),
            "{} refused {origin}'s op with a cause that does not name the signature: {cause}",
            p.id
        );
    }
    refused.len()
}

fn gov_refused(p: &Peer) -> u64 {
    let view = p.gov.read_state();
    view["gov_refused"].as_u64().unwrap_or_else(|| {
        panic!(
            "{}'s G read-out has no gov_refused count: {}",
            p.id,
            short(&view)
        )
    })
}

/// The heads of `p`'s G, as a writer on `p`'s view would name them.
fn plane_heads(p: &Peer) -> Vec<Hash> {
    p.factory
        .plane()
        .expect("a signed factory has a plane")
        .gref()
        .heads()
        .to_vec()
}

/// (b) G ops carry their author's signature and model bodies carry one in each cut, and a peer
/// verifies and applies both.
#[test]
fn gv06_g_ops_and_model_ops_are_signed_and_verified() {
    let g = genesis();
    let (mut a, mut d) = (peer("a", &g), peer("d", &g));
    let op = admit(&mut a, "d");
    let one = &op["ops"][0];
    assert_eq!(
        one["author"],
        serde_json::to_value(principal("a")).expect("a principal serializes"),
        "a's governance op is not authored by a's key: {}",
        short(&op)
    );
    assert!(
        !one["signature"].is_null(),
        "a's governance op carries no signature: {}",
        short(&op)
    );
    g_take(&mut d, "a", &op);
    assert!(
        d.gov.members().contains(&id("d")),
        "d's G did not apply a's signed admission"
    );
    let open = install(&mut a);
    let a1 = write(&mut a, "a1");
    for body in [&open, &a1] {
        let found = signatures(body);
        assert!(
            found.len() == 1 && !found[0].is_null(),
            "a's model body does not carry one signature in its cut: {}",
            short(body)
        );
        took(&mut d, "a", body);
    }
    assert_eq!(
        keys(&d),
        strings(&["a1"]),
        "d did not deliver a's signed ops"
    );
    assert_eq!(admission(&d), [0, 0, 0], "d held or refused a's signed ops");
}

/// (d) lm3's forged revoke (the founder's name, sixty-four bytes it never signed) and a revoke
/// signed by c, a member and no admin at its gref: neither bites at d, each is refused visibly.
#[test]
fn gv06_a_forged_revoke_is_not_applied_and_is_refused_with_its_cause() {
    let g = genesis();
    let (mut a, mut b, mut c, mut d) = (peer("a", &g), peer("b", &g), peer("c", &g), peer("d", &g));
    for who in ["b", "c", "d"] {
        let op = admit(&mut a, who);
        for p in [&mut b, &mut c, &mut d] {
            g_take(p, "a", &op);
        }
    }
    let open = install(&mut a);
    took(&mut b, "a", &open);
    took(&mut d, "a", &open);
    assert_eq!(
        gov_refused(&d),
        0,
        "set-up: d counts refusals before any forgery"
    );
    let revoke_b = GovOp::Revoke {
        principal: principal("b"),
    };
    let mut forged = serde_json::to_value(SignedGovOp::sign(
        revoke_b.clone(),
        plane_heads(&d),
        &key("a"),
    ))
    .expect("a governance op serializes");
    forged["signature"] = j!(format!("{}==", "A".repeat(86)));
    let _ = d.gov.apply_remote(&id("c"), j!({ "ops": [forged] }));
    let unauthorized = SignedGovOp::sign(revoke_b, plane_heads(&d), &key("c"));
    let _ = d.gov.apply_remote(&id("c"), j!({ "ops": [unauthorized] }));
    assert!(
        d.gov.members().contains(&id("b")),
        "d applied a forged revoke: b is no longer a member of its fold"
    );
    let b1 = write(&mut b, "b1");
    assert_eq!(take(&mut d, "b", &b1), Ok(()), "d refused b's op");
    assert_eq!(
        keys(&d),
        strings(&["b1"]),
        "d did not deliver b's op after the forged revokes"
    );
    let glog = d.glog.clone();
    let refused = decisions_on(&d, &glog, None)
        .into_iter()
        .filter(|(x, _)| x == "refused")
        .count();
    assert_eq!(
        (gov_refused(&d), refused),
        (2, 2),
        "d's refusals of two forged revokes (gov_refused, refused decisions with a cause on G's log)"
    );
}

/// (d) a model op whose cut carries another op's signature, and one whose signature is null, are
/// refused with the signature as their cause; the genuine copy of each is then delivered.
#[test]
fn gv06_a_forged_or_unsigned_model_op_is_refused_with_its_cause() {
    let g = genesis();
    let (mut a, mut b, mut d) = (peer("a", &g), peer("b", &g), peer("d", &g));
    for who in ["b", "d"] {
        let op = admit(&mut a, who);
        g_take(&mut b, "a", &op);
        g_take(&mut d, "a", &op);
    }
    let open = install(&mut a);
    took(&mut b, "a", &open);
    took(&mut d, "a", &open);
    let (b1, b2, b3) = (
        write(&mut b, "b1"),
        write(&mut b, "b2"),
        write(&mut b, "b3"),
    );
    took(&mut d, "b", &b1);
    let other = signatures(&b1)
        .into_iter()
        .next()
        .expect("set-up: b1 carries no cut");
    let _ = take(&mut d, "b", &with_signature(&b2, 0, &other));
    assert_eq!(
        keys(&d),
        strings(&["b1"]),
        "d delivered b2 under b1's signature"
    );
    assert_eq!(
        (admission(&d)[2], signature_refusals(&d, "b")),
        (1, 1),
        "d's refusal of b2 under b1's signature (refused, refused decisions)"
    );
    took(&mut d, "b", &b2);
    let _ = take(&mut d, "b", &with_signature(&b3, 0, &Value::Null));
    assert_eq!(
        keys(&d),
        strings(&["b1", "b2"]),
        "d did not deliver the genuine b2, or delivered b3 unsigned"
    );
    assert_eq!(
        (admission(&d)[2], signature_refusals(&d, "b")),
        (2, 2),
        "d's refusal of an unsigned b3 (refused, refused decisions)"
    );
    took(&mut d, "b", &b3);
    assert_eq!(
        keys(&d),
        strings(&["b1", "b2", "b3"]),
        "d did not deliver the genuine b3 after refusing its unsigned copy"
    );
}

/// (c) a batch of eight of b's ops through the node's sync path, one of them carrying b's
/// signature of another op, at each of the eight positions: d delivers every op before it, refuses
/// it with the signature as cause, and the genuine copy then delivers it and the ops behind it.
#[test]
fn gv06_a_forged_op_in_a_batch_of_eight_is_refused_wherever_it_sits() {
    let g = genesis();
    let (mut a, mut b) = (peer("a", &g), peer("b", &g));
    let history = vec![admit(&mut a, "b"), admit(&mut a, "d")];
    for op in &history {
        g_take(&mut b, "a", op);
    }
    let open = install(&mut a);
    took(&mut b, "a", &open);
    let want: Vec<String> = (1..=8).map(|i| format!("b{i}")).collect();
    for k in &want {
        write(&mut b, k);
    }
    for nth in 0..8 {
        let mut d = peer("d", &g);
        for op in &history {
            g_take(&mut d, "a", op);
        }
        took(&mut d, "a", &open);
        let batch = batch_from(&d, &mut b);
        let found = signatures(&batch);
        assert!(
            found.len() == 8 && found.iter().all(|s| !s.is_null()),
            "set-up: b's batch to d carries {} cuts, not eight signed ones: {}",
            found.len(),
            short(&batch)
        );
        let forged = with_signature(&batch, nth, &found[(nth + 1) % 8]);
        let _ = d.model.apply_remote(&b.id, forged);
        assert_eq!(
            keys(&d),
            want[..nth].to_vec(),
            "position {nth}: d did not deliver exactly the ops before the forged one"
        );
        assert_eq!(
            (admission(&d)[2], signature_refusals(&d, "b")),
            (1, 1),
            "position {nth}: d's refusal of the forged op (refused, refused decisions)"
        );
        let again = batch_from(&d, &mut b);
        let _ = d.model.apply_remote(&b.id, again);
        assert_eq!(
            keys(&d),
            want,
            "position {nth}: the genuine copy did not deliver the forged op and the ops behind it"
        );
        assert_eq!(progress(&d).1, 0, "position {nth}: d still has ops pending");
    }
}

/// (d) gm15's shape: a signs two governance ops at one cut, neither naming the other. d's fold
/// names a as the equivocator and voids both arms; a's admission of b, before the fork, stands.
#[test]
fn gv06_an_equivocation_voids_both_arms_and_is_shown() {
    let g = genesis();
    let (mut a, mut d) = (peer("a", &g), peer("d", &g));
    for who in ["b", "d"] {
        let op = admit(&mut a, who);
        g_take(&mut d, "a", &op);
    }
    let at = plane_heads(&d);
    let approve = |who: &str| GovOp::Approve {
        principal: principal(who),
        role: Role::Member,
        credential: Credential::Human,
    };
    let arms = [
        SignedGovOp::sign(approve("x"), at.clone(), &key("a")),
        SignedGovOp::sign(approve("y"), at, &key("a")),
    ];
    let _ = d.gov.apply_remote(&id("a"), j!({ "ops": arms }));
    let members = d.gov.members();
    assert!(
        !members.contains(&id("x")) && !members.contains(&id("y")),
        "d's fold keeps an arm of a's fork: members {members:?}"
    );
    assert!(
        members.contains(&id("b")),
        "the void reached a's admission of b, written before the fork: members {members:?}"
    );
    let view = d.gov.read_state();
    assert_eq!(
        view["equivocators"],
        j!([id("a")]),
        "d's G read-out does not name a as the equivocator: {}",
        short(&view)
    );
}

/// (S1, round 3) a batch of eight of b's ops through the node's sync path whose last cut carries a
/// signature that does not decode (bad base64, then a wrong length): the batch still decodes, that
/// one event is refused with the signature as cause and the seven before it are delivered; the
/// genuine copy then delivers it.
#[test]
fn gv06_a_malformed_signature_in_a_batch_refuses_that_event_alone() {
    let g = genesis();
    let (mut a, mut b) = (peer("a", &g), peer("b", &g));
    let history = vec![admit(&mut a, "b"), admit(&mut a, "d")];
    for op in &history {
        g_take(&mut b, "a", op);
    }
    let open = install(&mut a);
    took(&mut b, "a", &open);
    let want: Vec<String> = (1..=8).map(|i| format!("b{i}")).collect();
    for k in &want {
        write(&mut b, k);
    }
    let cases: [(&str, fn(&str) -> String); 2] = [
        ("bad base64", |s| format!("!{}", &s[1..])),
        ("wrong length", |s| s[..120].to_string()),
    ];
    for (what, malformed) in cases {
        let mut d = peer("d", &g);
        for op in &history {
            g_take(&mut d, "a", op);
        }
        took(&mut d, "a", &open);
        let batch = batch_from(&d, &mut b);
        let found = signatures(&batch);
        let last = found.get(7).and_then(Value::as_str).unwrap_or_else(|| {
            panic!(
                "set-up: b's batch has no signed eighth cut: {}",
                short(&batch)
            )
        });
        assert_eq!(
            last.len(),
            128,
            "set-up: a signature is not 128 base64 characters"
        );
        let forged = with_signature(&batch, 7, &j!(malformed(last)));
        assert_eq!(
            d.model.apply_remote(&b.id, forged),
            Ok(()),
            "{what}: one malformed signature failed the whole batch"
        );
        assert_eq!(
            keys(&d),
            want[..7].to_vec(),
            "{what}: d did not deliver exactly the seven honest ops"
        );
        assert_eq!(
            (admission(&d)[2], signature_refusals(&d, "b")),
            (1, 1),
            "{what}: d's refusal of the op with a malformed signature (refused, refused decisions)"
        );
        let again = batch_from(&d, &mut b);
        took(&mut d, "b", &again);
        assert_eq!(
            keys(&d),
            want,
            "{what}: the genuine copy of b8 was not delivered"
        );
        assert_eq!(progress(&d).1, 0, "{what}: d still has ops pending");
    }
}

/// (S2, round 3) a governance op signed by c, a member and no admin at its gref, relayed by b:
/// d's G refuses it once with c as origin and answers Ok, so a node goes on with the frame's
/// other payloads, and b's model op after it is delivered.
#[test]
fn gv06_an_unauthorized_g_op_is_refused_once_and_the_frame_goes_on() {
    let g = genesis();
    let (mut a, mut b, mut c, mut d) = (peer("a", &g), peer("b", &g), peer("c", &g), peer("d", &g));
    for who in ["b", "c", "d"] {
        let op = admit(&mut a, who);
        for p in [&mut b, &mut c, &mut d] {
            g_take(p, "a", &op);
        }
    }
    let open = install(&mut a);
    took(&mut b, "a", &open);
    took(&mut d, "a", &open);
    let unauthorized = SignedGovOp::sign(
        GovOp::Revoke {
            principal: principal("b"),
        },
        plane_heads(&d),
        &key("c"),
    );
    assert_eq!(
        d.gov.apply_remote(&id("b"), j!({ "ops": [unauthorized] })),
        Ok(()),
        "d's G answered Err for an op it merged: a node would skip the frame's other payloads"
    );
    assert!(
        d.gov.members().contains(&id("b")),
        "d applied c's unauthorized revoke of b"
    );
    let glog = d.glog.clone();
    let refused = |origin: Option<&str>| {
        decisions_on(&d, &glog, origin)
            .into_iter()
            .filter(|(x, _)| x == "refused")
            .count()
    };
    assert_eq!(
        (gov_refused(&d), refused(None), refused(Some("c"))),
        (1, 1, 1),
        "d's refusal of c's op relayed by b (gov_refused, refused decisions on G, of them with c as origin)"
    );
    let b1 = write(&mut b, "b1");
    took(&mut d, "b", &b1);
    assert_eq!(
        keys(&d),
        strings(&["b1"]),
        "d did not deliver b's op after the refusal"
    );
}

/// (S3, round 3) c, a member and no admin, submits a revoke of b at its own G: refused at local
/// intake with its cause, nothing written to c's G, so nothing to broadcast.
#[test]
fn gv06_a_non_admin_local_g_submit_is_refused_at_intake() {
    let g = genesis();
    let (mut a, mut c) = (peer("a", &g), peer("c", &g));
    for who in ["b", "c"] {
        let op = admit(&mut a, who);
        g_take(&mut c, "a", &op);
    }
    let before = heads(&c);
    let body = serde_json::to_value(GovOp::Revoke {
        principal: principal("b"),
    })
    .expect("a governance op serializes");
    match c.gov.submit(body) {
        Ok(sent) => panic!(
            "c's unauthorized revoke was accepted for broadcast: {}",
            short(&sent)
        ),
        Err(cause) => {
            let lower = cause.to_ascii_lowercase();
            assert!(
                lower.contains("authori") || lower.contains("admin"),
                "c's refusal does not name its lack of authority: {cause}"
            );
        }
    }
    assert_eq!(heads(&c), before, "c's refused revoke was written to its G");
    assert!(
        c.gov.members().contains(&id("b")),
        "c's refused revoke took effect on its own fold"
    );
}
