//! GV.19 L2 checks (vault spec/items/GV.19.md): the admission gate of a governed model log, lite and
//! signed, driven in process through gv11/world.rs (the composition model_node uses, port traits only).
//!  1. An admitted remote op that still waits for its causal predecessors is judged again when they
//!     arrive. The order rule, by hand: a revoked member's op with no survivor's tie ends delivered
//!     if and only if it, its predecessors and the governance it names all arrived before the revoke.
//!     Otherwise it ends held and fenced. Every order is enumerated. (Detune dt164a2_h4.)
//!  2. A forged or refuted tie, or one by no surviving member, lifts no fence. (Detune dt12b_c3,
//!     dt12b_c10, dt12b_c3_node.)
//!  3. One revocation applied once acts on two model logs of one node. (Detune
//!     one_revocation_fences_every_subscribed_log, dt13_c4.)
//!  4. When a withdrawn member leaves the stable minimum (gv19_mask_*), Fable's schedules first.
//!  5. When an op counts as written after a withdrawal (gv19_votes_*): only if its cut holds every
//!     authorized op known here that withdraws its writer, so the order of two votes changes nothing.
#![cfg(feature = "network")]

#[path = "../../adapters/interp/tests/nw31p/common.rs"]
mod common;
#[path = "gv11/world.rs"]
mod world;

use common::{LOG as M, OTHER, json, open_op, put};
use moirai_governance::{
    Credential, FenceEntry, GenesisCertificate, GovOp, Policy, Role, SignedGovOp, TieBreak,
};
use moirai_netstack::{LogId, Opaque, ReplicaFactory, ReplicaPort};
use serde_json::{Value, json as j};
use world::*;

const MODES: [Mode; 2] = [Mode::Lite, Mode::Signed];

/// A session by a that admitted `members` in order, with the bodies that did.
struct Session {
    mode: Mode,
    genesis: GenesisCertificate,
    /// a's governance bodies so far, in order.
    gov: Vec<Opaque>,
    a: Peer,
    open: Opaque,
}

impl Session {
    fn new(mode: Mode, members: &[&str]) -> Self {
        Self::founded(mode, genesis(mode, "gv19"), members)
    }

    /// Members b and r and the admins `admins` beside a, under a revocation quorum of two.
    fn quorum_two(mode: Mode, admins: &[&str]) -> Self {
        let policy = Policy::new(1, 2, 1, TieBreak::DenyPrecedence);
        let genesis = match mode {
            Mode::Lite => {
                GenesisCertificate::create_unsigned(principal(mode, "a"), "gv19-votes", policy)
            }
            Mode::Signed => GenesisCertificate::create(&key("a"), "gv19-votes", policy),
        };
        let mut s = Self::founded(mode, genesis, &["b", "r"]);
        for who in admins {
            s.gov.push(admit_as(&mut s.a, who, Role::Admin));
        }
        s
    }

    fn founded(mode: Mode, genesis: GenesisCertificate, members: &[&str]) -> Self {
        let mut a = peer(mode, "a", &genesis);
        let gov = members.iter().map(|who| admit(&mut a, who)).collect();
        let open = install(&mut a);
        Self {
            mode,
            genesis,
            gov,
            a,
            open,
        }
    }

    /// A replica holding this session's governance so far, and nothing of M.
    fn bare(&self, who: &str) -> Peer {
        let mut p = peer(self.mode, who, &self.genesis);
        for body in &self.gov {
            g_take(&mut p, "a", body);
        }
        p
    }

    /// [`Self::bare`] with M's Install.
    fn peer(&self, who: &str) -> Peer {
        let mut p = self.bare(who);
        take(&mut p, "a", &self.open);
        p
    }
}

fn take(to: &mut Peer, from: &str, body: &Opaque) {
    let from = id(to.mode, from);
    to.model
        .apply_remote(&from, body.clone())
        .unwrap_or_else(|e| panic!("{} answered {from}'s body with an error: {e}", to.id));
}

/// [held, fenced, refused] of `log` on G's read-out.
fn admission(p: &Peer, log: &str) -> [u64; 3] {
    let view = p.gov.read_state();
    ["held", "fenced", "refused"].map(|k| {
        let n = view["admission"][log][k].as_u64();
        n.unwrap_or_else(|| panic!("{}'s G read-out has no admission.{log}.{k}", p.id))
    })
}

/// The `decision` decisions on record about `origin`'s ops in `log`, each with its cause.
fn decided(p: &Peer, log: &str, origin: &str, decision: &str) -> Vec<String> {
    let origin = id(p.mode, origin);
    let view = p.gov.read_state();
    let all = view["decisions"].as_array().expect("a decisions list");
    all.iter()
        .filter(|d| d["log"] == log && d["origin"] == origin && d["decision"] == decision)
        .map(|d| d["cause"].as_str().unwrap_or_default().to_string())
        .collect()
}

fn tie_count(p: &Peer) -> usize {
    let plane = p.factory.plane().expect("a governed factory has a plane");
    plane.read().tie_count()
}

/// Both read-outs of M.
fn readout(p: &Peer) -> (Value, Value) {
    (p.model.read_state(), p.model.read_identified())
}

fn strings(keys: &[&str]) -> Vec<String> {
    let mut keys: Vec<String> = keys.iter().map(|k| k.to_string()).collect();
    keys.sort();
    keys
}

/// Every order of 0..n.
fn orders(n: usize) -> Vec<Vec<usize>> {
    if n == 0 {
        return vec![Vec::new()];
    }
    let mut out = Vec::new();
    for shorter in orders(n - 1) {
        for at in 0..n {
            let mut order = shorter.clone();
            order.insert(at, n - 1);
            out.push(order);
        }
    }
    out
}

/// One body to hand to a replica.
struct Item {
    name: &'static str,
    from: &'static str,
    body: Opaque,
    gov: bool,
}

fn model(name: &'static str, from: &'static str, body: &Opaque) -> Item {
    let body = body.clone();
    Item {
        name,
        from,
        body,
        gov: false,
    }
}

fn gov(name: &'static str, body: &Opaque) -> Item {
    let body = body.clone();
    Item {
        name,
        from: "a",
        body,
        gov: true,
    }
}

/// One order checked to its end. r, holding `history`, takes `items` in `order`. It must end with
/// the keys `base`, plus `subject` when `lives` (else the subject is held as fenced), with nothing
/// waiting and nothing refused. Then a, which heard the revoke before the subject, and r exchange
/// one write each and must read alike. Last, j adopts r's state, gets every model body again and
/// must read as r does. Answers what differs, or nothing.
fn check_order(
    s: &mut Session,
    items: &[Item],
    order: &[usize],
    (base, subject): (&[&str], &str),
    lives: bool,
    history: &[Opaque],
) -> Option<String> {
    let names: Vec<&str> = order.iter().map(|i| items[*i].name).collect();
    let mode = s.mode;
    let fail = |what: String| Some(format!("{mode:?} {}: {what}", names.join(" ")));
    let mut r = peer(mode, "r", &s.genesis);
    for body in history {
        g_take(&mut r, "a", body);
    }
    take(&mut r, "a", &s.open);
    for i in order {
        let item = &items[*i];
        if item.gov {
            g_take(&mut r, item.from, &item.body);
        } else {
            take(&mut r, item.from, &item.body);
        }
    }
    let with = |extra: &[&str]| {
        let mut all = base.to_vec();
        all.extend(extra);
        if lives {
            all.push(subject);
        }
        strings(&all)
    };
    let held = if lives { [0, 0, 0] } else { [1, 1, 0] };
    let got = (keys(&r.model), progress(&r.model).1, admission(&r, M));
    let want = (with(&[]), 0, held);
    if got != want {
        return fail(format!("r ends {got:?}, not {want:?}"));
    }
    let rx = write(&mut r, "rx");
    take(&mut s.a, "r", &rx);
    let ax = write(&mut s.a, "ax");
    take(&mut r, "a", &ax);
    let want = (with(&["rx", "ax"]), 0, held);
    for p in [&r, &s.a] {
        let got = (keys(&p.model), progress(&p.model).1, admission(p, M));
        if got != want {
            return fail(format!(
                "after the exchange {} has {got:?}, not {want:?}",
                if p.id == r.id { "r" } else { "a" }
            ));
        }
    }
    if readout(&r) != readout(&s.a) {
        return fail("r and a read otherwise after the exchange".to_string());
    }
    let mut joiner = s.bare("j");
    let (snapshot, log) = served(&mut r, &joiner.id.clone());
    if let Err(e) = joiner.model.adopt_transfer(&r.id, snapshot, log) {
        return fail(format!("j refused r's state: {e}"));
    }
    for item in items.iter().filter(|item| !item.gov) {
        take(&mut joiner, item.from, &item.body);
    }
    let got = (
        keys(&joiner.model),
        progress(&joiner.model).1,
        admission(&joiner, M),
    );
    if got != want {
        return fail(format!("j, joined from r, has {got:?}, not {want:?}"));
    }
    if readout(&joiner) != readout(&r) {
        return fail("j reads otherwise than its donor r".to_string());
    }
    None
}

fn assert_none_differ(differ: Vec<String>, of: usize) {
    assert!(
        differ.is_empty(),
        "{} of {of} orders end otherwise than the rule says:\n{}",
        differ.len(),
        differ.join("\n")
    );
}

// ---- 1. the second judgement -----------------------------------------------------------------

/// b's b1 and b2, a's a1, which ties b1 alone, and a's revoke of b, in all 24 orders. b1 always
/// survives on a1; b2 lives exactly when b1 and b2 both arrived before the revoke.
fn own_predecessor(mode: Mode) {
    let mut differ = Vec::new();
    let all = orders(4);
    for order in &all {
        let mut s = Session::new(mode, &["b", "r", "j"]);
        let history = s.gov.clone();
        let mut b = s.peer("b");
        let b1 = write(&mut b, "b1");
        take(&mut s.a, "b", &b1);
        let a1 = write(&mut s.a, "a1");
        let b2 = write(&mut b, "b2");
        let revocation = revoke(&mut s.a, "b");
        s.gov.push(revocation.clone());
        take(&mut s.a, "b", &b2);
        let items = [
            model("b1", "b", &b1),
            model("b2", "b", &b2),
            gov("revoke", &revocation),
            model("a1", "a", &a1),
        ];
        let at = |i: usize| order.iter().position(|x| *x == i);
        let lives = at(0) < at(2) && at(1) < at(2);
        differ.extend(check_order(
            &mut s,
            &items,
            order,
            (&["a1", "b1"], "b2"),
            lives,
            &history,
        ));
    }
    assert_none_differ(differ, all.len());
}

#[test]
fn gv19_lite_every_order_of_two_ops_a_tie_and_the_revoke_follows_the_rule() {
    own_predecessor(Mode::Lite);
}

#[test]
fn gv19_signed_every_order_of_two_ops_a_tie_and_the_revoke_follows_the_rule() {
    own_predecessor(Mode::Signed);
}

/// dt164a2_h4's shape: b1 follows c1, by member c, which stays. c's c2 waits for c1 too and, its
/// writer being a member, is delivered in every order; b1 lives exactly when c1 and b1 both
/// arrived before the revoke.
fn other_predecessor(mode: Mode) {
    let mut differ = Vec::new();
    let all = orders(4);
    for order in &all {
        let mut s = Session::new(mode, &["b", "c", "r", "j"]);
        let history = s.gov.clone();
        let (mut b, mut c) = (s.peer("b"), s.peer("c"));
        let c1 = write(&mut c, "c1");
        let c2 = write(&mut c, "c2");
        take(&mut b, "c", &c1);
        let b1 = write(&mut b, "b1");
        let revocation = revoke(&mut s.a, "b");
        s.gov.push(revocation.clone());
        for (from, body) in [("c", &c1), ("c", &c2), ("b", &b1)] {
            take(&mut s.a, from, body);
        }
        let items = [
            model("c1", "c", &c1),
            model("c2", "c", &c2),
            model("b1", "b", &b1),
            gov("revoke", &revocation),
        ];
        let at = |i: usize| order.iter().position(|x| *x == i);
        let lives = at(0) < at(3) && at(2) < at(3);
        differ.extend(check_order(
            &mut s,
            &items,
            order,
            (&["c1", "c2"], "b1"),
            lives,
            &history,
        ));
    }
    assert_none_differ(differ, all.len());
}

#[test]
fn gv19_lite_every_order_with_another_members_predecessor_follows_the_rule() {
    other_predecessor(Mode::Lite);
}

#[test]
fn gv19_signed_every_order_with_another_members_predecessor_follows_the_rule() {
    other_predecessor(Mode::Signed);
}

/// b2 is written under governance head e, which r may lack: it is held, released by e into the wait
/// for b1, and judged again after that. 120 orders of b1, b2, e, a1 (a1 ties b1) and the revoke,
/// which follows e and so acts from whichever of the two comes last; b2 lives exactly when b1, b2
/// and e all arrived before the revoke.
fn held_and_released(mode: Mode) {
    let mut differ = Vec::new();
    let all = orders(5);
    for order in &all {
        let mut s = Session::new(mode, &["b", "r", "j"]);
        let history = s.gov.clone();
        let mut b = s.peer("b");
        let b1 = write(&mut b, "b1");
        take(&mut s.a, "b", &b1);
        let a1 = write(&mut s.a, "a1");
        let e = admit(&mut s.a, "e");
        g_take(&mut b, "a", &e);
        let b2 = write(&mut b, "b2");
        let revocation = revoke(&mut s.a, "b");
        s.gov.extend([e.clone(), revocation.clone()]);
        take(&mut s.a, "b", &b2);
        let items = [
            model("b1", "b", &b1),
            model("b2", "b", &b2),
            gov("e", &e),
            gov("revoke", &revocation),
            model("a1", "a", &a1),
        ];
        let at = |i: usize| order.iter().position(|x| *x == i);
        let lives = [0, 1, 2].iter().all(|i| at(*i) < at(3));
        differ.extend(check_order(
            &mut s,
            &items,
            order,
            (&["a1", "b1"], "b2"),
            lives,
            &history,
        ));
    }
    assert_none_differ(differ, all.len());
}

#[test]
fn gv19_lite_every_order_through_a_held_and_released_op_follows_the_rule() {
    held_and_released(Mode::Lite);
}

#[test]
fn gv19_signed_every_order_through_a_held_and_released_op_follows_the_rule() {
    held_and_released(Mode::Signed);
}

/// b1, b2 and the revoke alone, in all six orders: with no tie, r delivers exactly the ops that had
/// arrived with their predecessors before the revoke, and shows the rest: held, or waiting behind
/// a held one, with a fence on record.
#[test]
fn gv19_every_order_without_a_tie_delivers_only_what_was_ready_before_the_revoke() {
    for mode in MODES {
        for order in orders(3) {
            let mut s = Session::new(mode, &["b", "r"]);
            let mut b = s.peer("b");
            let mut r = s.peer("r");
            let b1 = write(&mut b, "b1");
            let b2 = write(&mut b, "b2");
            let revocation = revoke(&mut s.a, "b");
            for i in &order {
                match i {
                    0 => take(&mut r, "b", &b1),
                    1 => take(&mut r, "b", &b2),
                    _ => g_take(&mut r, "a", &revocation),
                }
            }
            let at = |i: usize| order.iter().position(|x| *x == i);
            let ready1 = at(0) < at(2);
            let ready2 = ready1 && at(1) < at(2);
            let want: &[&str] = match (ready1, ready2) {
                (_, true) => &["b1", "b2"],
                (true, _) => &["b1"],
                _ => &[],
            };
            let case = format!("{mode:?} order {order:?} of b1, b2, revoke");
            assert_eq!(keys(&r.model), strings(want), "{case}: what r delivered");
            let [held, fenced, refused] = admission(&r, M);
            let left = 2 - want.len() as u64;
            assert_eq!(
                (held + progress(&r.model).1, refused),
                (left, 0),
                "{case}: an op vanished, was counted twice or was refused"
            );
            assert_eq!(
                (fenced > 0, !decided(&r, M, "b", "fenced").is_empty()),
                (left > 0, left > 0),
                "{case}: the fence on record"
            );
        }
    }
}

/// r holds b2 waiting for b1, hears the revoke, then catches up from a through the node's sync path,
/// as a batch. b2 is fenced, with a decision on record, and a resent copy changes nothing. Member
/// s, which delivered b2 before the revoke, ties it: the fenced b2 is then delivered, not lost.
#[test]
fn gv19_the_catch_up_fences_a_waiting_op_and_a_survivors_tie_lifts_it() {
    for mode in MODES {
        let mut s = Session::new(mode, &["b", "r", "s"]);
        let (mut b, mut r, mut t) = (s.peer("b"), s.peer("r"), s.peer("s"));
        let b1 = write(&mut b, "b1");
        let b2 = write(&mut b, "b2");
        take(&mut s.a, "b", &b1);
        let a1 = write(&mut s.a, "a1");
        for (from, body) in [("b", &b1), ("b", &b2), ("a", &a1)] {
            take(&mut t, from, body);
        }
        take(&mut r, "b", &b2);
        take(&mut r, "b", &b2);
        assert_eq!(
            (progress(&r.model).1, admission(&r, M)),
            (1, [0, 0, 0]),
            "{mode:?}: b2, admitted before b1, is not one pending op"
        );
        let revocation = revoke(&mut s.a, "b");
        g_take(&mut r, "a", &revocation);
        g_take(&mut t, "a", &revocation);
        sync(&mut r, &mut s.a);
        let fenced = (strings(&["a1", "b1"]), 0, [1, 1, 0]);
        for resent in 0..2 {
            assert_eq!(
                (keys(&r.model), progress(&r.model).1, admission(&r, M)),
                fenced,
                "{mode:?}: r after the revoke and the catch-up, b2 resent {resent} times"
            );
            take(&mut r, "b", &b2);
        }
        let causes = decided(&r, M, "b", "fenced");
        assert!(
            causes.iter().any(|cause| cause.contains("revoked")),
            "{mode:?}: no fenced decision on b's op names the revocation: {causes:?}"
        );
        let s1 = write(&mut t, "s1");
        take(&mut r, "s", &s1);
        assert_eq!(
            (keys(&r.model), progress(&r.model).1, admission(&r, M)),
            (strings(&["a1", "b1", "b2", "s1"]), 0, [0, 0, 0]),
            "{mode:?}: a survivor's tie did not release the fenced b2"
        );
        assert_eq!(readout(&r), readout(&t), "{mode:?}: r and s read otherwise");
    }
}

/// r, with nothing delivered, holds b2 waiting and restarts M from a's state, which has b1 and a1.
/// Told of the revoke, r fences the resent b2; not told, it delivers b2 once.
#[test]
fn gv19_a_waiting_op_is_judged_again_after_a_state_transfer() {
    for (mode, revoked) in MODES.into_iter().flat_map(|m| [(m, true), (m, false)]) {
        let mut s = Session::new(mode, &["b", "r"]);
        let mut b = s.peer("b");
        let mut r = s.bare("r");
        let b1 = write(&mut b, "b1");
        let b2 = write(&mut b, "b2");
        take(&mut s.a, "b", &b1);
        write(&mut s.a, "a1");
        take(&mut r, "b", &b2);
        if revoked {
            let revocation = revoke(&mut s.a, "b");
            g_take(&mut r, "a", &revocation);
        }
        let (snapshot, log) = served(&mut s.a, &r.id.clone());
        r.model
            .adopt_transfer(&s.a.id, snapshot, log)
            .unwrap_or_else(|e| panic!("set-up: r refused a's state: {e}"));
        take(&mut r, "b", &b2);
        let want = if revoked {
            (strings(&["a1", "b1"]), (3, 0), [1, 1, 0])
        } else {
            (strings(&["a1", "b1", "b2"]), (4, 0), [0, 0, 0])
        };
        let (delivered, pending, _) = progress(&r.model);
        assert_eq!(
            (keys(&r.model), (delivered, pending), admission(&r, M)),
            want,
            "{mode:?}, revoked {revoked}: r after the transfer and the resent b2"
        );
    }
}

// ---- 2. ties that lift nothing ---------------------------------------------------------------

/// The cut of a body's only event.
fn cut(body: &mut Opaque) -> &mut Value {
    fn find(v: &mut Value) -> Option<&mut Value> {
        if v.get("gref").is_some() {
            return Some(v);
        }
        match v {
            Value::Object(map) => map.values_mut().find_map(find),
            Value::Array(items) => items.iter_mut().find_map(find),
            _ => None,
        }
    }
    find(body).expect("set-up: the body carries a cut")
}

/// b's b1, fenced at r; a's tie, the genuine op that names b1, which r lacks; and c's c1 and c2,
/// which do not.
struct Fenced {
    s: Session,
    r: Peer,
    b1: Opaque,
    tie: Opaque,
    c1: Opaque,
    c2: Opaque,
}

fn fenced(mode: Mode) -> Fenced {
    let mut s = Session::new(mode, &["b", "c", "r"]);
    let (mut b, mut c, mut r) = (s.peer("b"), s.peer("c"), s.peer("r"));
    let b1 = write(&mut b, "b1");
    take(&mut s.a, "b", &b1);
    let tie = write(&mut s.a, "a1");
    let c1 = write(&mut c, "c1");
    let c2 = write(&mut c, "c2");
    let revocation = revoke(&mut s.a, "b");
    g_take(&mut r, "a", &revocation);
    take(&mut r, "b", &b1);
    assert_eq!(
        (keys(&r.model), admission(&r, M)),
        (Vec::new(), [1, 1, 0]),
        "{mode:?} set-up: r does not fence b1"
    );
    Fenced {
        s,
        r,
        b1,
        tie,
        c1,
        c2,
    }
}

/// c1 saying it follows what a's genuine tie follows, b1 among it, its signature kept, or removed.
fn forged(f: &Fenced, keep_signature: bool) -> Opaque {
    let mut body = f.c1.clone();
    let named = cut(&mut f.tie.clone())["predecessors"].clone();
    let cut = cut(&mut body);
    assert!(
        named.as_array().map(Vec::len) > cut["predecessors"].as_array().map(Vec::len),
        "set-up: a's tie names no more than c1 does"
    );
    cut["predecessors"] = named;
    if !keep_signature {
        cut.as_object_mut().expect("a cut").remove("signature");
    }
    body
}

/// The shared end: nothing lifted b1, even after a governance op drained the hold; then a's genuine
/// tie does, and c's genuine ops are delivered.
fn still_fenced_until_the_genuine_tie(mut f: Fenced, refused: u64, case: &str) {
    let e = admit(&mut f.s.a, "e");
    for after in ["the forged tie", "a governance op"] {
        assert_eq!(
            (keys(&f.r.model), progress(&f.r.model).1, admission(&f.r, M)),
            (Vec::new(), 0, [1, 1, refused]),
            "{case}: r after {after}"
        );
        g_take(&mut f.r, "a", &e);
    }
    let (tie, c1, c2) = (f.tie, f.c1, f.c2);
    for (from, body) in [("a", &tie), ("c", &c1), ("c", &c2)] {
        take(&mut f.r, from, body);
    }
    assert_eq!(
        (keys(&f.r.model), admission(&f.r, M)),
        (strings(&["a1", "b1", "c1", "c2"]), [0, 0, refused]),
        "{case}: the genuine tie and ops"
    );
}

/// dt12b_c3 and its node form: an op under member c's name that says it follows the fenced b1,
/// unsigned or under the signature of what c wrote, alone or both in one batch.
#[test]
fn gv19_signed_a_forged_or_refuted_tie_lifts_no_fence() {
    for (keep, batched) in [(false, false), (false, true), (true, false), (true, true)] {
        let case = format!("signature kept {keep}, in a batch {batched}");
        let mut f = fenced(Mode::Signed);
        let mut body = forged(&f, keep);
        if batched {
            let log = LogId::parse(M).expect("a log id");
            body = f.r.model.batch_body(&log, &[body, forged(&f, !keep)]);
        }
        let ties = tie_count(&f.r);
        take(&mut f.r, "c", &body);
        assert_eq!(tie_count(&f.r), ties, "{case}: the forged tie is on record");
        assert!(
            decided(&f.r, M, "c", "refused")
                .iter()
                .all(|cause| cause.contains("signature")),
            "{case}: a refusal that does not name the signature"
        );
        still_fenced_until_the_genuine_tie(f, 1, &case);
    }
}

/// dt12b_c10: what a tie is worth by its authorship. Signed, only a proven one is evidence. Lite,
/// where nobody signs, a member's op is taken at its word (lite's stated limit).
#[test]
fn gv19_a_tie_is_evidence_by_its_authorship() {
    for (mode, what, lifts) in [
        (Mode::Signed, "proven", true),
        (Mode::Signed, "refuted", false),
        (Mode::Signed, "unsigned", false),
        (Mode::Lite, "unsigned", true),
    ] {
        let mut f = fenced(mode);
        let ties = tie_count(&f.r);
        let body = match what {
            "proven" => f.tie.clone(),
            "refuted" => forged(&f, true),
            _ => forged(&f, false),
        };
        take(&mut f.r, if what == "proven" { "a" } else { "c" }, &body);
        assert_eq!(
            (
                tie_count(&f.r) > ties,
                keys(&f.r.model).contains(&"b1".to_string())
            ),
            (lifts, lifts),
            "{mode:?}: a {what} tie (on record, b1 delivered)"
        );
        // b1 again, whatever became of it: one answer per op.
        let b1 = f.b1.clone();
        take(&mut f.r, "b", &b1);
        assert_eq!(
            admission(&f.r, M)[1],
            u64::from(!lifts),
            "{mode:?}: fenced after b1's resent copy"
        );
    }
}

/// d delivered b1 and wrote d1 after it, then d was revoked as well: d is no survivor, so its
/// genuine d1 lifts nothing and is fenced itself. a's tie on d1 then lifts both.
#[test]
fn gv19_a_revoked_members_tie_lifts_no_fence() {
    for mode in MODES {
        let mut s = Session::new(mode, &["b", "d", "r"]);
        let (mut b, mut d, mut r) = (s.peer("b"), s.peer("d"), s.peer("r"));
        let b1 = write(&mut b, "b1");
        take(&mut d, "b", &b1);
        let d1 = write(&mut d, "d1");
        for (from, body) in [("b", &b1), ("d", &d1)] {
            take(&mut s.a, from, body);
        }
        for who in ["b", "d"] {
            let revocation = revoke(&mut s.a, who);
            g_take(&mut r, "a", &revocation);
        }
        for (from, body) in [("b", &b1), ("d", &d1)] {
            take(&mut r, from, body);
        }
        assert_eq!(
            (keys(&r.model), admission(&r, M)),
            (Vec::new(), [2, 2, 0]),
            "{mode:?}: a revoked member's tie lifted a fence"
        );
        let a1 = write(&mut s.a, "a1");
        take(&mut r, "a", &a1);
        assert_eq!(
            (keys(&r.model), admission(&r, M)),
            (strings(&["a1", "b1", "d1"]), [0, 0, 0]),
            "{mode:?}: the survivor's tie"
        );
    }
}

/// Lite: x, whom r's fold never admitted, names the fenced b1 under a cut r holds. x is refused and
/// b1 stays fenced.
#[test]
fn gv19_lite_a_strangers_tie_lifts_no_fence() {
    let mut f = fenced(Mode::Lite);
    // x believes itself a member: a twin of a admitted it in a history r never hears.
    let mut twin = peer(Mode::Lite, "a", &f.s.genesis);
    let mut x = f.s.peer("x");
    for body in &f.s.gov {
        g_take(&mut twin, "a", body);
    }
    let admitted = admit(&mut twin, "x");
    g_take(&mut x, "a", &admitted);
    take(&mut x, "b", &f.b1.clone());
    let mut x1 = write(&mut x, "x1");
    let known = cut(&mut f.c1.clone())["gref"].clone();
    cut(&mut x1)["gref"] = known;
    take(&mut f.r, "x", &x1);
    assert_eq!(
        decided(&f.r, M, "x", "refused").len(),
        1,
        "x1 is not refused"
    );
    still_fenced_until_the_genuine_tie(f, 1, "a stranger's tie");
}

// ---- 3. one revocation, two model logs -------------------------------------------------------

/// A replica's second model log, holding a's Install of it when `open` is given.
fn second(p: &mut Peer, open: Option<&Opaque>) -> Port {
    let me = p.id.clone();
    let mut port = p.factory.open(OTHER, &me, std::slice::from_ref(&me));
    if let Some(open) = open {
        let a = id(p.mode, "a");
        port.apply_remote(&a, open.clone())
            .unwrap_or_else(|e| panic!("set-up: {me} refused the second Install: {e}"));
    }
    port
}

fn write_to(port: &mut Port, key: &str) -> Opaque {
    port.submit(json(&put(key, 'x')))
        .unwrap_or_else(|e| panic!("set-up: a write of {key} to the second log: {e}"))
}

/// Both logs at r: what each delivered and [held, fenced, refused].
fn both(r: &Peer, r2: &Port) -> [(Vec<String>, [u64; 3]); 2] {
    [
        (keys(&r.model), admission(r, M)),
        (keys(r2), admission(r, OTHER)),
    ]
}

fn one_revocation(mode: Mode) {
    let mut s = Session::new(mode, &["b", "r"]);
    let (mut b, mut r) = (s.peer("b"), s.peer("r"));
    let mut a2 = second(&mut s.a, None);
    let open2 = a2
        .submit(json(&open_op()))
        .unwrap_or_else(|e| panic!("set-up: the second Install: {e}"));
    let mut b2 = second(&mut b, Some(&open2));
    let mut r2 = second(&mut r, Some(&open2));
    let bid = b.id.clone();
    let in_both = |r: &mut Peer, r2: &mut Port, [x, y]: &[Opaque; 2]| {
        take(r, "b", x);
        r2.apply_remote(&bid, y.clone())
            .unwrap_or_else(|e| panic!("{mode:?}: r answered b's second-log body with: {e}"));
    };
    let mut by_b = |key: &str| [write(&mut b, key), write_to(&mut b2, key)];
    // Delivered in both before the revocation.
    let first = by_b("k1");
    in_both(&mut r, &mut r2, &first);
    let delivered = (strings(&["k1"]), [0, 0, 0]);
    assert_eq!(
        both(&r, &r2),
        [delivered.clone(), delivered.clone()],
        "{mode:?}: before the revocation"
    );
    // k2 to k4 unseen by r as yet: k3 waits in both logs.
    let (k2, k3, k4) = (by_b("k2"), by_b("k3"), by_b("k4"));
    in_both(&mut r, &mut r2, &k3);
    let applied = |r: &Peer| r.gov.progress().delivered;
    let before = applied(&r);
    let revocation = revoke(&mut s.a, "b");
    g_take(&mut r, "a", &revocation);
    assert_eq!(applied(&r), before + 1, "{mode:?}: one governance op, once");
    in_both(&mut r, &mut r2, &k2);
    in_both(&mut r, &mut r2, &k4);
    let want = (strings(&["k1"]), 3);
    for (log, port) in [(M, &r.model), (OTHER, &r2)] {
        let [held, fenced, refused] = admission(&r, log);
        assert_eq!(
            (keys(port), held + progress(port).1),
            want,
            "{mode:?} {log}: b's ops concurrent with the revocation"
        );
        assert!(
            fenced > 0 && refused == 0 && !decided(&r, log, "b", "fenced").is_empty(),
            "{mode:?} {log}: no fence on record: {:?}",
            admission(&r, log)
        );
    }
}

#[test]
fn gv19_lite_one_revocation_fences_two_model_logs() {
    one_revocation(Mode::Lite);
}

#[test]
fn gv19_signed_one_revocation_fences_two_model_logs() {
    one_revocation(Mode::Signed);
}

/// The same for ops that arrived first. In both logs r holds b's k1, written under e, which r lacks;
/// e and the revoke then reach r in one body, and nothing else does: k1 is fenced in both.
#[test]
fn gv19_one_revocation_fences_the_held_ops_of_two_model_logs() {
    for mode in MODES {
        let mut s = Session::new(mode, &["b", "r"]);
        let (mut b, mut r) = (s.peer("b"), s.peer("r"));
        let mut a2 = second(&mut s.a, None);
        let open2 = a2
            .submit(json(&open_op()))
            .unwrap_or_else(|e| panic!("set-up: the second Install: {e}"));
        let mut b2 = second(&mut b, Some(&open2));
        let mut r2 = second(&mut r, Some(&open2));
        let e = admit(&mut s.a, "e");
        g_take(&mut b, "a", &e);
        take(&mut r, "b", &write(&mut b, "k1"));
        r2.apply_remote(&b.id, write_to(&mut b2, "k1"))
            .unwrap_or_else(|e| panic!("{mode:?}: r answered b's second-log body with: {e}"));
        let held = (Vec::new(), [1, 0, 0]);
        assert_eq!(
            both(&r, &r2),
            [held.clone(), held],
            "{mode:?} set-up: k1 awaits e in both logs"
        );
        let revocation = revoke(&mut s.a, "b");
        let op = |body: &Opaque| body["ops"][0].clone();
        g_take(&mut r, "a", &j!({ "ops": [op(&e), op(&revocation)] }));
        let fenced = (Vec::new(), [1, 1, 0]);
        assert_eq!(
            both(&r, &r2),
            [fenced.clone(), fenced],
            "{mode:?}: after the one revocation"
        );
    }
}

// ---- 4. when a withdrawn member leaves the stable minimum ------------------------------------
//
// The rule (vault spec/GV.19 review, Fable.md, R1 to R6): r masks every withdrawn member in one step,
// once the latest op it delivered from every other writer was written under a cut holding every
// revocation r knows. Until then they stay counted. At the mask their waiting and held ops go, with
// one refused decision per member. Retained counts are worked by hand from the matrix rows: an op is
// retained until every counted row covers it.

/// What r shows of M: its keys, its pending ops, and [held, fenced, refused].
fn shown(p: &Peer) -> (Vec<String>, u64, [u64; 3]) {
    (keys(&p.model), progress(&p.model).1, admission(p, M))
}

fn want(keys: &[&str], pending: u64, admission: [u64; 3]) -> (Vec<String>, u64, [u64; 3]) {
    (strings(keys), pending, admission)
}

fn retained(p: &Peer) -> u64 {
    progress(&p.model).2
}

/// No replica refused an op as stale: under the rule no op of a revoked member ever is.
fn assert_never_stale(case: &str, peers: &[&Peer]) {
    for p in peers {
        let view = p.gov.read_state();
        let stale: Vec<&Value> = view["decisions"]
            .as_array()
            .expect("a decisions list")
            .iter()
            .filter(|d| {
                d["decision"] == "refused" && d["cause"].as_str().unwrap_or("").contains("stale")
            })
            .collect();
        assert!(
            stale.is_empty(),
            "{case}: {} refused as stale: {stale:?}",
            p.id
        );
    }
}

/// One refused decision of p about origin's ops, saying why, naming each revoke of origin by its hash,
/// and how many ops went.
fn assert_dropped(case: &str, p: &Peer, origin: &str, ops: usize) {
    let causes = decided(p, M, origin, "refused");
    let plane = p.factory.plane().expect("a governed factory has a plane");
    let plane = plane.read();
    let withdrawn = principal(p.mode, origin);
    let mut names: Vec<String> = plane
        .dag()
        .ordered()
        .into_iter()
        .filter(|op| matches!(op.op(), GovOp::Revoke { principal } if *principal == withdrawn))
        .map(|op| op.hash().to_string())
        .collect();
    assert!(!names.is_empty(), "{case} set-up: no revoke of {origin}");
    names.push("every other writer has shown every revoke known here".to_string());
    names.push(format!(" {ops} op"));
    assert!(
        causes.len() == 1 && names.iter().all(|name| causes[0].contains(name)),
        "{case}: {origin}'s {ops} dropped ops are not one refused decision that says {names:?}: \
         {causes:?}"
    );
}

fn admits_b(p: &Peer) -> bool {
    let plane = p.factory.plane().expect("a governed factory has a plane");
    plane.read().admits_principal(&id(p.mode, "b"))
}

/// The survivals on p's fence record.
fn survivals(p: &Peer) -> usize {
    let plane = p.factory.plane().expect("a governed factory has a plane");
    let plane = plane.read();
    let survived = |entry: &&FenceEntry| matches!(entry, FenceEntry::Survived { .. });
    plane.fence_log().iter().filter(survived).count()
}

/// Admits `who` again after its revoke: another grant, since the same one again is a vote for the one
/// the revoke ended (gv04_a_refusal_is_not_sticky_after_readmission).
fn readmit(p: &mut Peer, who: &str) -> Opaque {
    let op = GovOp::Approve {
        principal: principal(p.mode, who),
        role: Role::Member,
        credential: Credential::Agent {
            accountable_to: principal(p.mode, "a"),
        },
    };
    gov_op(p, op)
}

/// Members b, r and more; r delivered a's a2, which b lacks.
fn behind(mode: Mode, more: &[&str]) -> (Session, Peer, Peer) {
    let mut s = Session::new(mode, &[&["b", "r"], more].concat());
    let (b, mut r) = (s.peer("b"), s.peer("r"));
    let a2 = write(&mut s.a, "a2");
    take(&mut r, "a", &a2);
    (s, b, r)
}

/// Fable (a): b1, written under e, and its tie a3 are held at r; e and the revoke come in one body.
#[test]
fn gv19_mask_ops_held_until_one_governance_body_are_delivered() {
    for mode in MODES {
        let case = format!("{mode:?}");
        let (mut s, mut b, mut r) = behind(mode, &[]);
        let e = admit_as(&mut s.a, "e", Role::Observer);
        g_take(&mut b, "a", &e);
        let b1 = write(&mut b, "b1");
        take(&mut s.a, "b", &b1);
        let a3 = write(&mut s.a, "a3");
        let revocation = revoke(&mut s.a, "b");
        take(&mut r, "b", &b1);
        take(&mut r, "a", &a3);
        assert_eq!(shown(&r), want(&["a2"], 0, [2, 0, 0]), "{case} set-up");
        let op = |body: &Opaque| body["ops"][0].clone();
        g_take(&mut r, "a", &j!({ "ops": [op(&e), op(&revocation)] }));
        assert_eq!(
            (shown(&r), retained(&r)),
            (want(&["a2", "a3", "b1"], 0, [0, 0, 0]), 2),
            "{case}: r after e and the revoke"
        );
        let a4 = write(&mut s.a, "a4");
        take(&mut r, "a", &a4);
        assert_eq!(
            (shown(&r), retained(&r)),
            (want(&["a2", "a3", "a4", "b1"], 0, [0, 0, 0]), 0),
            "{case}: r after a showed the revoke"
        );
        let r1 = write(&mut r, "r1");
        take(&mut s.a, "r", &r1);
        assert_eq!(shown(&s.a), shown(&r), "{case}: a and r");
        assert_eq!(readout(&s.a), readout(&r), "{case}: a and r read otherwise");
        assert_eq!((retained(&s.a), retained(&r)), (0, 1), "{case}: retained");
        assert_never_stale(&case, &[&s.a, &r]);
    }
}

/// Fable (b): b1 and its tie a3 reach r after the revoke, in both orders.
#[test]
fn gv19_mask_an_op_and_its_tie_after_the_revoke_are_delivered() {
    for (mode, tie_first) in MODES.into_iter().flat_map(|m| [(m, false), (m, true)]) {
        let case = format!("{mode:?}, the tie first {tie_first}");
        let (mut s, mut b, mut r) = behind(mode, &[]);
        let b1 = write(&mut b, "b1");
        take(&mut s.a, "b", &b1);
        let revocation = revoke(&mut s.a, "b");
        let a3 = write(&mut s.a, "a3");
        g_take(&mut r, "a", &revocation);
        assert_eq!(
            (shown(&r), retained(&r)),
            (want(&["a2"], 0, [0, 0, 0]), 2),
            "{case}: right after the revoke b is still counted"
        );
        if tie_first {
            take(&mut r, "a", &a3);
            assert_eq!(shown(&r), want(&["a2"], 1, [0, 0, 0]), "{case}: after a3");
            assert!(
                retained(&r) >= 2,
                "{case}: a3, received and not delivered, shows nothing yet, but r retains {}",
                retained(&r)
            );
            take(&mut r, "b", &b1);
        } else {
            take(&mut r, "b", &b1);
            assert_eq!(
                (shown(&r), retained(&r)),
                (want(&["a2"], 0, [1, 1, 0]), 2),
                "{case}: after b1"
            );
            take(&mut r, "a", &a3);
        }
        assert_eq!(
            (shown(&r), retained(&r)),
            (want(&["a2", "a3", "b1"], 0, [0, 0, 0]), 0),
            "{case}: after both"
        );
        assert_eq!(readout(&s.a), readout(&r), "{case}: a and r read otherwise");
        assert_never_stale(&case, &[&s.a, &r]);
    }
}

/// (b) in all six orders of b1, a3 and the revoke, a3 written before the revoke or after it: r always
/// ends with b1 and a3. Retained: 2 while a has not shown the revoke, 0 once it has.
#[test]
fn gv19_mask_every_order_of_an_op_its_tie_and_the_revoke_delivers_both() {
    for (mode, knows) in MODES.into_iter().flat_map(|m| [(m, false), (m, true)]) {
        let mut differ = Vec::new();
        let all = orders(3);
        for order in &all {
            let (mut s, mut b, mut r) = behind(mode, &[]);
            let b1 = write(&mut b, "b1");
            take(&mut s.a, "b", &b1);
            let early = (!knows).then(|| write(&mut s.a, "a3"));
            let revocation = revoke(&mut s.a, "b");
            let a3 = early.unwrap_or_else(|| write(&mut s.a, "a3"));
            for i in order {
                match i {
                    0 => take(&mut r, "b", &b1),
                    1 => take(&mut r, "a", &a3),
                    _ => g_take(&mut r, "a", &revocation),
                }
            }
            let left = if knows { 0 } else { 2 };
            let got = (shown(&r), retained(&r));
            if got != (want(&["a2", "a3", "b1"], 0, [0, 0, 0]), left) {
                differ.push(format!("{mode:?} {order:?} of b1, a3, revoke: {got:?}"));
            }
            let a4 = write(&mut s.a, "a4");
            take(&mut r, "a", &a4);
            let got = (shown(&r), retained(&r));
            if got != (want(&["a2", "a3", "a4", "b1"], 0, [0, 0, 0]), 0) {
                differ.push(format!("{mode:?} {order:?} and a4: {got:?}"));
            }
            assert_never_stale(&format!("{mode:?} {order:?}"), &[&s.a, &r]);
        }
        assert_none_differ(differ, all.len());
    }
}

/// Fable (c): r holds b2, whose predecessor b1 nobody else has, and b is revoked. b2 goes once a
/// showed the revoke, and the frontier moves on. The twin: a delivered both and ties b2, b1 comes late.
#[test]
fn gv19_mask_a_lost_predecessor_does_not_keep_the_member_counted() {
    for (mode, lost) in MODES.into_iter().flat_map(|m| [(m, true), (m, false)]) {
        let case = format!("{mode:?}, b1 lost {lost}");
        let mut s = Session::new(mode, &["b", "r"]);
        let (mut b, mut r) = (s.peer("b"), s.peer("r"));
        let (b1, b2) = (write(&mut b, "b1"), write(&mut b, "b2"));
        if !lost {
            take(&mut s.a, "b", &b1);
            take(&mut s.a, "b", &b2);
        }
        take(&mut r, "b", &b2);
        let revocation = revoke(&mut s.a, "b");
        g_take(&mut r, "a", &revocation);
        assert_eq!(
            shown(&r),
            want(&[], 1, [0, 0, 0]),
            "{case}: b2 still waits right after the revoke"
        );
        let a2 = write(&mut s.a, "a2");
        take(&mut r, "a", &a2);
        let (mut all, mut refused) = (vec!["a2"], [0, 0, 1]);
        if lost {
            assert_eq!(
                (shown(&r), retained(&r)),
                (want(&all, 0, refused), 0),
                "{case}: r after a showed the revoke"
            );
            assert_dropped(&case, &r, "b", 1);
        } else {
            assert_eq!(
                shown(&r),
                want(&[], 2, [0, 0, 0]),
                "{case}: a2 waits for b1"
            );
            take(&mut r, "b", &b1);
            (all, refused) = (vec!["a2", "b1", "b2"], [0, 0, 0]);
            assert_eq!(
                (shown(&r), retained(&r)),
                (want(&all, 0, refused), 0),
                "{case}: r after the resent b1"
            );
        }
        let r1 = write(&mut r, "r1");
        take(&mut s.a, "r", &r1);
        assert_eq!(retained(&s.a), 0, "{case}: a after r1");
        let a3 = write(&mut s.a, "a3");
        take(&mut r, "a", &a3);
        all.extend(["a3", "r1"]);
        assert_eq!(
            (shown(&r), retained(&r), retained(&s.a)),
            (want(&all, 0, refused), 0, 1),
            "{case}: r, and what r and a retain, after a3"
        );
        assert_eq!(readout(&s.a), readout(&r), "{case}: a and r read otherwise");
        assert_never_stale(&case, &[&s.a, &r]);
    }
}

/// Fable (d): b2 ties c1, which ties b1. At a, b2 arrives first, then c1 (c revoked, b still a
/// member), then b's revoke, then b1. Nothing was delivered on b's word before b's revoke, so nothing
/// is after it: a fences b1, as r does, which heard both revokes first.
#[test]
fn gv19_mask_a_survival_of_an_undelivered_op_ends_with_its_witness() {
    for mode in MODES {
        let case = format!("{mode:?}");
        let mut s = Session::new(mode, &["b", "c", "r"]);
        let (mut b, mut c, mut r) = (s.peer("b"), s.peer("c"), s.peer("r"));
        let b1 = write(&mut b, "b1");
        take(&mut c, "b", &b1);
        let c1 = write(&mut c, "c1");
        take(&mut b, "c", &c1);
        let b2 = write(&mut b, "b2");
        let no_c = revoke(&mut s.a, "c");
        take(&mut s.a, "b", &b2);
        take(&mut s.a, "c", &c1);
        assert_eq!(
            (shown(&s.a), survivals(&s.a)),
            (want(&[], 2, [0, 0, 0]), 0),
            "{case}: c1, tied by member b and still waiting (the last number: survivals on record)"
        );
        let no_b = revoke(&mut s.a, "b");
        take(&mut s.a, "b", &b1);
        let (delivered, pending, [held, fenced, refused]) = shown(&s.a);
        assert_eq!(
            (
                delivered,
                pending + held,
                fenced > 0,
                refused,
                survivals(&s.a)
            ),
            (Vec::new(), 3, true, 0, 0),
            "{case}: a after b's revoke and b1"
        );
        g_take(&mut r, "a", &no_c);
        g_take(&mut r, "a", &no_b);
        for (from, body) in [("b", &b1), ("c", &c1), ("b", &b2)] {
            take(&mut r, from, body);
        }
        assert_eq!(
            shown(&r),
            want(&[], 0, [3, 2, 0]),
            "{case}: r holds all three"
        );
        let ax = write(&mut s.a, "ax");
        take(&mut r, "a", &ax);
        let rx = write(&mut r, "rx");
        take(&mut s.a, "r", &rx);
        for p in [&s.a, &r] {
            assert_eq!(
                shown(p),
                want(&["ax", "rx"], 0, [0, 0, 3]),
                "{case}: {} after the exchange",
                p.id
            );
            assert_dropped(&case, p, "b", 2);
            assert_dropped(&case, p, "c", 1);
        }
        assert_eq!(readout(&s.a), readout(&r), "{case}: a and r read otherwise");
        assert_never_stale(&case, &[&s.a, &r]);
    }
}

/// The survival goes on record when the op is delivered, once per op, and not while it waits.
#[test]
fn gv19_mask_the_survival_is_recorded_at_delivery() {
    for mode in MODES {
        let mut s = Session::new(mode, &["b", "r"]);
        let (mut b, mut r) = (s.peer("b"), s.peer("r"));
        let (b1, b2) = (write(&mut b, "b1"), write(&mut b, "b2"));
        take(&mut s.a, "b", &b1);
        take(&mut s.a, "b", &b2);
        let a2 = write(&mut s.a, "a2");
        let revocation = revoke(&mut s.a, "b");
        g_take(&mut r, "a", &revocation);
        take(&mut r, "a", &a2);
        take(&mut r, "b", &b2);
        assert_eq!(
            (shown(&r), survivals(&r)),
            (want(&[], 2, [0, 0, 0]), 0),
            "{mode:?}: the tied b2 waits for b1 and is on record only once delivered"
        );
        for resent in 0..2 {
            take(&mut r, "b", &b1);
            assert_eq!(
                (shown(&r), survivals(&r)),
                (want(&["a2", "b1", "b2"], 0, [0, 0, 0]), 2),
                "{mode:?}: after b1, resent {resent} times"
            );
            take(&mut r, "b", &b2);
        }
    }
}

/// At the mask everything of b that waits or is held goes with one decision that says how many, a
/// survivor's waiting op stays, and a copy that comes later is fenced.
#[test]
fn gv19_mask_drops_the_members_ops_with_one_decision_and_nothing_else() {
    for mode in MODES {
        let case = format!("{mode:?}");
        let mut s = Session::new(mode, &["b", "c", "r"]);
        let (mut b, mut c, mut r) = (s.peer("b"), s.peer("c"), s.peer("r"));
        let [b1, _, b3, b4] = ["b1", "b2", "b3", "b4"].map(|key| write(&mut b, key));
        take(&mut r, "b", &b3);
        let revocation = revoke(&mut s.a, "b");
        g_take(&mut r, "a", &revocation);
        g_take(&mut c, "a", &revocation);
        take(&mut r, "b", &b1);
        take(&mut r, "b", &b4);
        let [c1, c2, c3] = ["c1", "c2", "c3"].map(|key| write(&mut c, key));
        take(&mut r, "c", &c1);
        take(&mut r, "c", &c3);
        assert_eq!(
            shown(&r),
            want(&["c1"], 2, [2, 1, 0]),
            "{case}: b3 and c3 wait, b1 and b4 are held, a has shown nothing"
        );
        let a2 = write(&mut s.a, "a2");
        take(&mut r, "a", &a2);
        assert_eq!(
            shown(&r),
            want(&["a2", "c1"], 1, [0, 0, 3]),
            "{case}: at the mask"
        );
        assert_dropped(&case, &r, "b", 3);
        take(&mut r, "b", &b1);
        assert_eq!(
            shown(&r),
            want(&["a2", "c1"], 1, [1, 1, 3]),
            "{case}: b1 resent after the mask"
        );
        take(&mut r, "c", &c2);
        assert_eq!(
            shown(&r),
            want(&["a2", "c1", "c2", "c3"], 0, [1, 1, 3]),
            "{case}: the survivor's op that waited"
        );
        assert_dropped(&case, &r, "b", 3);
        assert_never_stale(&case, &[&r]);
    }
}

/// Two revokes that cross, b's by a and c's by d, another admin. Both members leave the count in one
/// step, when a and d each showed both: a showed only b's while d showed both, and b stays counted.
#[test]
fn gv19_mask_crossing_revokes_mask_every_withdrawn_member_in_one_step() {
    for mode in MODES {
        let case = format!("{mode:?}");
        let mut s = Session::new(mode, &["b", "c", "r"]);
        let admin = admit_as(&mut s.a, "d", Role::Admin);
        s.gov.push(admin);
        let (mut c, mut d, mut r) = (s.peer("c"), s.peer("d"), s.peer("r"));
        let a2 = write(&mut s.a, "a2");
        for p in [&mut c, &mut d, &mut r] {
            take(p, "a", &a2);
        }
        let c1 = write(&mut c, "c1");
        for p in [&mut s.a, &mut d, &mut r] {
            take(p, "c", &c1);
        }
        let no_b = revoke(&mut s.a, "b");
        let no_c = revoke(&mut d, "c");
        let a3 = write(&mut s.a, "a3");
        let d1 = write(&mut d, "d1");
        g_take(&mut r, "a", &no_b);
        g_take(&mut r, "d", &no_c);
        take(&mut r, "a", &a3);
        take(&mut r, "d", &d1);
        assert_eq!(
            (shown(&r), retained(&r)),
            (want(&["a2", "a3", "c1", "d1"], 0, [0, 0, 0]), 5),
            "{case}: a showed b's revoke and d showed c's"
        );
        g_take(&mut s.a, "d", &no_c);
        g_take(&mut d, "a", &no_b);
        take(&mut d, "a", &a3);
        let d2 = write(&mut d, "d2");
        take(&mut r, "d", &d2);
        assert_eq!(
            (shown(&r), retained(&r)),
            (want(&["a2", "a3", "c1", "d1", "d2"], 0, [0, 0, 0]), 6),
            "{case}: both showed b's revoke, only d c's: neither member is masked"
        );
        take(&mut s.a, "d", &d1);
        take(&mut s.a, "d", &d2);
        let a4 = write(&mut s.a, "a4");
        take(&mut r, "a", &a4);
        assert_eq!(
            (shown(&r), retained(&r)),
            (want(&["a2", "a3", "a4", "c1", "d1", "d2"], 0, [0, 0, 0]), 1),
            "{case}: both showed both"
        );
        assert_never_stale(&case, &[&s.a, &d, &r]);
    }
}

/// Two votes revoke b, a's and d's. a wrote under its own vote alone, with b still a member there, and
/// delivers b1 after that: one vote shows no revoke, whichever of the two r heard last.
#[test]
fn gv19_mask_a_revoke_by_two_votes_is_shown_by_both() {
    for mode in MODES {
        let case = format!("{mode:?}");
        let mut s = Session::quorum_two(mode, &["d"]);
        let (mut b, mut d, mut r) = (s.peer("b"), s.peer("d"), s.peer("r"));
        let a2 = write(&mut s.a, "a2");
        let first = revoke(&mut s.a, "b");
        let a3 = write(&mut s.a, "a3");
        let other = revoke(&mut d, "b");
        g_take(&mut d, "a", &first);
        take(&mut d, "a", &a2);
        take(&mut d, "a", &a3);
        let d1 = write(&mut d, "d1");
        g_take(&mut r, "d", &other);
        g_take(&mut r, "a", &first);
        for (from, body) in [("a", &a2), ("a", &a3), ("d", &d1)] {
            take(&mut r, from, body);
        }
        let admits = [&s.a, &r].map(|p| admits_b(p));
        assert_eq!(admits, [true, false], "{case} set-up");
        assert_eq!(
            (shown(&r), retained(&r)),
            (want(&["a2", "a3", "d1"], 0, [0, 0, 0]), 4),
            "{case}: a showed one vote"
        );
        let b1 = write(&mut b, "b1");
        take(&mut s.a, "b", &b1);
        let a4 = write(&mut s.a, "a4");
        take(&mut r, "b", &b1);
        take(&mut r, "a", &a4);
        assert_eq!(
            (shown(&r), retained(&r)),
            (want(&["a2", "a3", "a4", "b1", "d1"], 0, [0, 0, 0]), 5),
            "{case}: b1 on a4's tie"
        );
        g_take(&mut s.a, "d", &other);
        take(&mut s.a, "d", &d1);
        let a5 = write(&mut s.a, "a5");
        take(&mut r, "a", &a5);
        assert_eq!(retained(&r), 3, "{case}: a and d showed both votes");
        assert_never_stale(&case, &[&s.a, &d, &r]);
    }
}

/// A later revoke, of c, does not put the masked b back into the count.
#[test]
fn gv19_mask_is_kept_when_another_member_is_revoked() {
    for mode in MODES {
        let case = format!("{mode:?}");
        let (mut s, _, mut r) = behind(mode, &["c"]);
        let mut c = s.peer("c");
        sync(&mut c, &mut s.a);
        let c1 = write(&mut c, "c1");
        take(&mut s.a, "c", &c1);
        take(&mut r, "c", &c1);
        let no_b = revoke(&mut s.a, "b");
        g_take(&mut r, "a", &no_b);
        g_take(&mut c, "a", &no_b);
        let a3 = write(&mut s.a, "a3");
        take(&mut r, "a", &a3);
        assert_eq!(retained(&r), 4, "{case}: c has not shown b's revoke");
        take(&mut c, "a", &a3);
        let c2 = write(&mut c, "c2");
        take(&mut s.a, "c", &c2);
        take(&mut r, "c", &c2);
        assert_eq!(retained(&r), 1, "{case}: a and c showed b's revoke");
        let a4 = write(&mut s.a, "a4");
        let no_c = revoke(&mut s.a, "c");
        g_take(&mut r, "a", &no_c);
        take(&mut r, "a", &a4);
        assert_eq!(
            retained(&r),
            1,
            "{case}: b stays masked, c stays counted until a showed c's revoke"
        );
        let a5 = write(&mut s.a, "a5");
        take(&mut r, "a", &a5);
        assert_eq!(
            (shown(&r), retained(&r)),
            (want(&["a2", "a3", "a4", "a5", "c1", "c2"], 0, [0, 0, 0]), 0),
            "{case}: a showed both"
        );
        assert_never_stale(&case, &[&s.a, &r]);
    }
}

/// b, admitted again before a wrote, was never masked: its op on its old view is delivered. A second
/// revoke needs its own showing: a3, written after the first one, shows nothing of it.
#[test]
fn gv19_mask_a_member_readmitted_before_the_mask_goes_on() {
    for mode in MODES {
        let case = format!("{mode:?}");
        let (mut s, mut b, mut r) = behind(mode, &[]);
        let first = revoke(&mut s.a, "b");
        let again = readmit(&mut s.a, "b");
        for p in [&mut r, &mut b] {
            g_take(p, "a", &first);
            g_take(p, "a", &again);
        }
        let b1 = write(&mut b, "b1");
        take(&mut r, "b", &b1);
        assert_eq!(
            shown(&r),
            want(&["a2", "b1"], 0, [0, 0, 0]),
            "{case}: the readmitted b's op on its old view"
        );
        take(&mut s.a, "b", &b1);
        let a3 = write(&mut s.a, "a3");
        take(&mut r, "a", &a3);
        let b2 = write(&mut b, "b2");
        take(&mut s.a, "b", &b2);
        let second = revoke(&mut s.a, "b");
        g_take(&mut r, "a", &second);
        assert_eq!(
            (shown(&r), retained(&r)),
            (want(&["a2", "a3", "b1"], 0, [0, 0, 0]), 2),
            "{case}: a3 does not show the second revoke"
        );
        let a4 = write(&mut s.a, "a4");
        take(&mut r, "b", &b2);
        take(&mut r, "a", &a4);
        assert_eq!(
            (shown(&r), retained(&r)),
            (want(&["a2", "a3", "a4", "b1", "b2"], 0, [0, 0, 0]), 0),
            "{case}: b2 on a4's tie"
        );
        assert_never_stale(&case, &[&s.a, &r]);
    }
}

/// b, admitted again after the mask, is counted again; its op behind the frontier is refused in sight,
/// once, as stale. That net is for a member's op: b is one here.
#[test]
fn gv19_mask_a_member_readmitted_after_the_mask_is_counted_and_its_stale_op_is_shown() {
    for mode in MODES {
        let case = format!("{mode:?}");
        let (mut s, mut b, mut r) = behind(mode, &[]);
        let revocation = revoke(&mut s.a, "b");
        g_take(&mut r, "a", &revocation);
        let a3 = write(&mut s.a, "a3");
        take(&mut r, "a", &a3);
        assert_eq!(retained(&r), 0, "{case}: b is masked");
        let again = readmit(&mut s.a, "b");
        for body in [&revocation, &again] {
            g_take(&mut b, "a", body);
        }
        g_take(&mut r, "a", &again);
        let b1 = write(&mut b, "b1");
        for copy in 1..=2 {
            take(&mut r, "b", &b1);
            assert_eq!(
                shown(&r),
                want(&["a2", "a3"], 0, [0, 0, 1]),
                "{case}: copy {copy} of b's op behind the frontier"
            );
        }
        let causes = decided(&r, M, "b", "refused");
        assert!(
            causes.len() == 1 && causes[0].contains("stale"),
            "{case}: the stale op is not refused in sight: {causes:?}"
        );
        for (key, left) in [("a4", 1), ("a5", 2)] {
            let body = write(&mut s.a, key);
            take(&mut r, "a", &body);
            assert_eq!(retained(&r), left, "{case}: b is counted again after {key}");
        }
    }
}

/// Survivor s delivered b1 and stays away while a and r write on: b stays counted. Its first write
/// after it heard the revoke ties b1, which is then delivered everywhere, and b leaves the count.
#[test]
fn gv19_mask_waits_for_an_offline_survivor_whose_tie_delivers() {
    for mode in MODES {
        let case = format!("{mode:?}");
        let (mut s, mut b, mut r) = behind(mode, &["s"]);
        let mut t = s.peer("s");
        sync(&mut t, &mut s.a);
        let s0 = write(&mut t, "s0");
        take(&mut s.a, "s", &s0);
        take(&mut r, "s", &s0);
        let b1 = write(&mut b, "b1");
        take(&mut t, "b", &b1);
        let revocation = revoke(&mut s.a, "b");
        g_take(&mut r, "a", &revocation);
        for k in 3..=5 {
            let body = write(&mut s.a, &format!("a{k}"));
            take(&mut r, "a", &body);
            let body = write(&mut r, &format!("r{k}"));
            take(&mut s.a, "r", &body);
        }
        for p in [&s.a, &r] {
            assert_eq!(
                (progress(&p.model).0, retained(p)),
                (9, 9),
                "{case}: {} while s is away",
                p.id
            );
        }
        g_take(&mut t, "a", &revocation);
        let s1 = write(&mut t, "s1");
        take(&mut r, "s", &s1);
        assert_eq!(progress(&r.model).1, 1, "{case}: s1 waits for b1 at r");
        take(&mut r, "b", &b1);
        take(&mut s.a, "b", &b1);
        take(&mut s.a, "s", &s1);
        assert_eq!(retained(&r), 8, "{case}: r once s showed the revoke");
        sync(&mut t, &mut s.a);
        for round in 0..2 {
            let body = write(&mut s.a, &format!("ax{round}"));
            take(&mut r, "a", &body);
            take(&mut t, "a", &body);
            let body = write(&mut r, &format!("rx{round}"));
            take(&mut s.a, "r", &body);
            take(&mut t, "r", &body);
            let body = write(&mut t, &format!("sx{round}"));
            take(&mut s.a, "s", &body);
            take(&mut r, "s", &body);
        }
        for p in [&s.a, &r, &t] {
            let (keys, pending, admission) = shown(p);
            assert!(
                keys.contains(&"b1".to_string()) && keys.contains(&"s1".to_string()),
                "{case}: {} lost the tied op: {keys:?}",
                p.id
            );
            assert_eq!((pending, admission), (0, [0, 0, 0]), "{case}: {}", p.id);
            assert!(retained(p) <= 3, "{case}: {} retains {}", p.id, retained(p));
            assert_eq!(readout(p), readout(&r), "{case}: {} reads otherwise", p.id);
        }
        assert_never_stale(&case, &[&s.a, &r, &t]);
    }
}

/// A member that never writes shows nothing: b stays counted until that member is revoked too and a
/// showed both revokes.
#[test]
fn gv19_mask_waits_for_a_writer_that_never_writes_until_it_is_revoked() {
    for mode in MODES {
        let case = format!("{mode:?}");
        let (mut s, _, mut r) = behind(mode, &["q"]);
        let no_b = revoke(&mut s.a, "b");
        g_take(&mut r, "a", &no_b);
        let a3 = write(&mut s.a, "a3");
        take(&mut r, "a", &a3);
        assert_eq!(retained(&r), 3, "{case}: q never wrote");
        let no_q = revoke(&mut s.a, "q");
        g_take(&mut r, "a", &no_q);
        assert_eq!(retained(&r), 3, "{case}: a has not shown q's revoke");
        let a4 = write(&mut s.a, "a4");
        take(&mut r, "a", &a4);
        assert_eq!(
            (shown(&r), retained(&r)),
            (want(&["a2", "a3", "a4"], 0, [0, 0, 0]), 0),
            "{case}: a showed both"
        );
        assert_never_stale(&case, &[&s.a, &r]);
    }
}

/// j adopts r's state. The cuts it carries show no revoke: j counts b, b1 is delivered on a3's tie,
/// and j masks once r wrote too.
#[test]
fn gv19_mask_a_joiner_counts_the_member_until_the_carried_cuts_show_the_revoke() {
    for mode in MODES {
        let case = format!("{mode:?}");
        let (mut s, mut b, mut r) = behind(mode, &[]);
        let r1 = write(&mut r, "r1");
        take(&mut s.a, "r", &r1);
        let b1 = write(&mut b, "b1");
        take(&mut s.a, "b", &b1);
        for body in [revoke(&mut s.a, "b"), admit(&mut s.a, "j")] {
            g_take(&mut r, "a", &body);
            s.gov.push(body);
        }
        let mut joiner = s.bare("j");
        assert_adopted(&mut joiner, &mut r, &case);
        assert_eq!(retained(&joiner), 3, "{case}: j after the transfer");
        take(&mut joiner, "b", &b1);
        assert_eq!(
            shown(&joiner),
            want(&["a2", "r1"], 0, [1, 1, 0]),
            "{case}: b1 at j"
        );
        let a3 = write(&mut s.a, "a3");
        take(&mut joiner, "a", &a3);
        assert_eq!(
            (shown(&joiner), retained(&joiner)),
            (want(&["a2", "a3", "b1", "r1"], 0, [0, 0, 0]), 4),
            "{case}: j after a3, r not shown yet"
        );
        take(&mut r, "b", &b1);
        take(&mut r, "a", &a3);
        let r2 = write(&mut r, "r2");
        take(&mut joiner, "r", &r2);
        assert_eq!(
            (shown(&joiner), retained(&joiner)),
            (want(&["a2", "a3", "b1", "r1", "r2"], 0, [0, 0, 0]), 1),
            "{case}: j after r2"
        );
        assert_eq!(
            readout(&joiner),
            readout(&r),
            "{case}: j reads otherwise than r"
        );
        assert_never_stale(&case, &[&s.a, &r, &joiner]);
    }
}

/// j adopts r's state after the mask: the carried cuts show the revoke, so j masks as it adopts, and
/// b's op of the old view is fenced there, not stale.
#[test]
fn gv19_mask_a_joiner_masks_at_once_when_the_carried_cuts_show_the_revoke() {
    for mode in MODES {
        let case = format!("{mode:?}");
        let (mut s, mut b, mut r) = behind(mode, &[]);
        let b1 = write(&mut b, "b1");
        let revocation = revoke(&mut s.a, "b");
        g_take(&mut r, "a", &revocation);
        let a3 = write(&mut s.a, "a3");
        take(&mut r, "a", &a3);
        let r1 = write(&mut r, "r1");
        take(&mut s.a, "r", &r1);
        let admitted = admit(&mut s.a, "j");
        g_take(&mut r, "a", &admitted);
        s.gov.extend([revocation, admitted]);
        let mut joiner = s.bare("j");
        assert_adopted(&mut joiner, &mut r, &case);
        let a4 = write(&mut s.a, "a4");
        take(&mut joiner, "a", &a4);
        take(&mut joiner, "b", &b1);
        assert_eq!(
            (shown(&joiner), retained(&joiner)),
            (want(&["a2", "a3", "a4", "r1"], 0, [1, 1, 0]), 1),
            "{case}: j after a4 and b1"
        );
        assert_never_stale(&case, &[&s.a, &r, &joiner]);
    }
}

/// One revoke, two logs: a shows it in each log by a write there, and the tied b1 is delivered in each.
#[test]
fn gv19_mask_is_taken_per_log() {
    for mode in MODES {
        let case = format!("{mode:?}");
        let (mut s, mut b, mut r) = behind(mode, &[]);
        let mut a_other = second(&mut s.a, None);
        let open2 = a_other
            .submit(json(&open_op()))
            .unwrap_or_else(|e| panic!("set-up: the second Install: {e}"));
        let mut b_other = second(&mut b, Some(&open2));
        let mut r_other = second(&mut r, Some(&open2));
        let (aid, bid) = (s.a.id.clone(), b.id.clone());
        let into = |port: &mut Port, from: &str, body: &Opaque| {
            port.apply_remote(from, body.clone())
                .unwrap_or_else(|e| panic!("{case}: the second log answered {from}'s body: {e}"))
        };
        into(&mut r_other, &aid, &write_to(&mut a_other, "a2"));
        let b1 = write(&mut b, "b1");
        let b1_other = write_to(&mut b_other, "b1");
        take(&mut s.a, "b", &b1);
        into(&mut a_other, &bid, &b1_other);
        let revocation = revoke(&mut s.a, "b");
        g_take(&mut r, "a", &revocation);
        take(&mut r, "b", &b1);
        into(&mut r_other, &bid, &b1_other);
        let logs = |r: &Peer, other: &Port| {
            [
                (keys(&r.model), progress(&r.model), admission(r, M)),
                (keys(other), progress(other), admission(r, OTHER)),
            ]
        };
        let before = (strings(&["a2"]), (2, 0, 2), [1, 1, 0]);
        let after = (strings(&["a2", "a3", "b1"]), (4, 0, 0), [0, 0, 0]);
        assert_eq!(
            logs(&r, &r_other),
            [before.clone(), before.clone()],
            "{case}: after the revoke and b1"
        );
        let a3 = write(&mut s.a, "a3");
        take(&mut r, "a", &a3);
        assert_eq!(
            logs(&r, &r_other),
            [after.clone(), before],
            "{case}: a wrote in the first log only"
        );
        into(&mut r_other, &aid, &write_to(&mut a_other, "a3"));
        assert_eq!(
            logs(&r, &r_other),
            [after.clone(), after],
            "{case}: a wrote in both"
        );
        assert_never_stale(&case, &[&s.a, &r]);
    }
}

/// What the safety argument assumes: a governance op is applied only after its parents, so no replica
/// acts on what follows a revoke without acting on the revoke.
#[test]
fn gv19_mask_a_governance_op_is_applied_only_after_its_parents() {
    for mode in MODES {
        let mut s = Session::new(mode, &["b", "r"]);
        let (mut b, mut r) = (s.peer("b"), s.peer("r"));
        let applied = |r: &Peer| r.gov.progress().delivered;
        let start = applied(&r);
        let revocation = revoke(&mut s.a, "b");
        let after = admit_as(&mut s.a, "e", Role::Observer);
        let a2 = write(&mut s.a, "a2");
        g_take(&mut r, "a", &after);
        take(&mut r, "a", &a2);
        let b1 = write(&mut b, "b1");
        take(&mut r, "b", &b1);
        assert_eq!(
            (applied(&r), shown(&r)),
            (start, want(&["b1"], 0, [1, 0, 0])),
            "{mode:?}: the op after the revoke, without the revoke"
        );
        g_take(&mut r, "a", &revocation);
        assert_eq!(
            (applied(&r), shown(&r)),
            (start + 2, want(&["a2", "b1"], 0, [0, 0, 0])),
            "{mode:?}: with the revoke"
        );
    }
}

/// [`check_order`] with no silent member, after an a0 that b lacks, so the mask comes: r, a and the
/// other writers in "others" each write once, and a dead subject goes at the mask (refused 1). Then j,
/// admitted only now, adopts r's state, gets every model body again and reads as r does.
fn check_moving_order(
    s: &mut Session,
    items: &[Item],
    order: &[usize],
    (base, subject): (&[&str], &str),
    lives: bool,
    (history, a0): (&[Opaque], &Opaque),
    others: &mut [(&'static str, Peer)],
) -> Option<String> {
    let names: Vec<&str> = order.iter().map(|i| items[*i].name).collect();
    let mode = s.mode;
    let fail = |what: String| Some(format!("{mode:?} {}: {what}", names.join(" ")));
    let mut r = peer(mode, "r", &s.genesis);
    for body in history {
        g_take(&mut r, "a", body);
    }
    take(&mut r, "a", &s.open);
    take(&mut r, "a", a0);
    for i in order {
        let item = &items[*i];
        if item.gov {
            g_take(&mut r, item.from, &item.body);
        } else {
            take(&mut r, item.from, &item.body);
        }
    }
    let with = |extra: &[&str]| {
        let mut all = [base, extra].concat();
        all.push("a0");
        if lives {
            all.push(subject);
        }
        strings(&all)
    };
    let end = |held: [u64; 3]| if lives { [0, 0, 0] } else { held };
    let got = shown(&r);
    if got != (with(&[]), 0, end([1, 1, 0])) {
        return fail(format!("r, lives {lives}, ends {got:?}"));
    }
    let rx = write(&mut r, "rx");
    take(&mut s.a, "r", &rx);
    let ax = write(&mut s.a, "ax");
    take(&mut r, "a", &ax);
    let mut extra = vec!["rx", "ax"];
    for (who, p) in others.iter_mut() {
        for body in &s.gov[history.len()..] {
            g_take(p, "a", body);
        }
        sync(p, &mut s.a);
        let body = write(p, who);
        take(&mut s.a, who, &body);
        take(&mut r, who, &body);
        extra.push(*who);
    }
    let all = with(&extra);
    for p in [&r, &s.a] {
        let got = shown(p);
        if got != (all.clone(), 0, end([0, 0, 1])) {
            return fail(format!(
                "after the writes {} has {got:?}, lives {lives}",
                p.id
            ));
        }
        if !lives {
            assert_dropped(&names.join(" "), p, "b", 1);
        }
    }
    // The last writer's op is the only one another writer has not shown to have.
    if retained(&r) != others.len() as u64 {
        return fail(format!("r retains {}", retained(&r)));
    }
    for p in others.iter().map(|(_, p)| p).chain([&s.a]) {
        if shown(p).0 != all || readout(p) != readout(&r) {
            return fail(format!("{} reads otherwise than r after the writes", p.id));
        }
        assert_never_stale(&names.join(" "), &[p, &r]);
    }
    let admitted = admit(&mut s.a, "j");
    g_take(&mut r, "a", &admitted);
    s.gov.push(admitted);
    let mut joiner = s.bare("j");
    let (snapshot, log) = served(&mut r, &joiner.id.clone());
    if let Err(e) = joiner.model.adopt_transfer(&r.id, snapshot, log) {
        return fail(format!("j refused r's state: {e}"));
    }
    for item in items.iter().filter(|item| !item.gov) {
        take(&mut joiner, item.from, &item.body);
    }
    let got = shown(&joiner);
    if got != (all, 0, end([1, 1, 0])) {
        return fail(format!("j, joined from r, lives {lives}, has {got:?}"));
    }
    if readout(&joiner) != readout(&r) {
        return fail("j reads otherwise than its donor r".to_string());
    }
    assert_never_stale(&names.join(" "), &[&joiner]);
    None
}

/// [`own_predecessor`] with the mask.
#[test]
fn gv19_mask_every_order_of_two_ops_a_tie_and_the_revoke_follows_the_rule() {
    for mode in MODES {
        let mut differ = Vec::new();
        let all = orders(4);
        for order in &all {
            let mut s = Session::new(mode, &["b", "r"]);
            let history = s.gov.clone();
            let mut b = s.peer("b");
            let a0 = write(&mut s.a, "a0");
            let b1 = write(&mut b, "b1");
            take(&mut s.a, "b", &b1);
            let a1 = write(&mut s.a, "a1");
            let b2 = write(&mut b, "b2");
            let revocation = revoke(&mut s.a, "b");
            s.gov.push(revocation.clone());
            take(&mut s.a, "b", &b2);
            let items = [
                model("b1", "b", &b1),
                model("b2", "b", &b2),
                gov("revoke", &revocation),
                model("a1", "a", &a1),
            ];
            let at = |i: usize| order.iter().position(|x| *x == i);
            let lives = at(0) < at(2) && at(1) < at(2);
            differ.extend(check_moving_order(
                &mut s,
                &items,
                order,
                (&["a1", "b1"], "b2"),
                lives,
                (&history, &a0),
                &mut [],
            ));
        }
        assert_none_differ(differ, all.len());
    }
}

/// [`other_predecessor`] with the mask: c writes after the revoke too.
#[test]
fn gv19_mask_every_order_with_another_members_predecessor_follows_the_rule() {
    for mode in MODES {
        let mut differ = Vec::new();
        let all = orders(4);
        for order in &all {
            let mut s = Session::new(mode, &["b", "c", "r"]);
            let history = s.gov.clone();
            let (mut b, mut c) = (s.peer("b"), s.peer("c"));
            let a0 = write(&mut s.a, "a0");
            let c1 = write(&mut c, "c1");
            let c2 = write(&mut c, "c2");
            take(&mut b, "c", &c1);
            let b1 = write(&mut b, "b1");
            let revocation = revoke(&mut s.a, "b");
            s.gov.push(revocation.clone());
            for (from, body) in [("c", &c1), ("c", &c2), ("b", &b1)] {
                take(&mut s.a, from, body);
            }
            let items = [
                model("c1", "c", &c1),
                model("c2", "c", &c2),
                model("b1", "b", &b1),
                gov("revoke", &revocation),
            ];
            let at = |i: usize| order.iter().position(|x| *x == i);
            let lives = at(0) < at(3) && at(2) < at(3);
            differ.extend(check_moving_order(
                &mut s,
                &items,
                order,
                (&["c1", "c2"], "b1"),
                lives,
                (&history, &a0),
                &mut [("c", c)],
            ));
        }
        assert_none_differ(differ, all.len());
    }
}

/// [`held_and_released`] with the mask: e admits an observer, so it adds no writer.
#[test]
fn gv19_mask_every_order_through_a_held_and_released_op_follows_the_rule() {
    for mode in MODES {
        let mut differ = Vec::new();
        let all = orders(5);
        for order in &all {
            let mut s = Session::new(mode, &["b", "r"]);
            let history = s.gov.clone();
            let mut b = s.peer("b");
            let a0 = write(&mut s.a, "a0");
            let b1 = write(&mut b, "b1");
            take(&mut s.a, "b", &b1);
            let a1 = write(&mut s.a, "a1");
            let e = admit_as(&mut s.a, "e", Role::Observer);
            g_take(&mut b, "a", &e);
            let b2 = write(&mut b, "b2");
            let revocation = revoke(&mut s.a, "b");
            s.gov.extend([e.clone(), revocation.clone()]);
            take(&mut s.a, "b", &b2);
            let items = [
                model("b1", "b", &b1),
                model("b2", "b", &b2),
                gov("e", &e),
                gov("revoke", &revocation),
                model("a1", "a", &a1),
            ];
            let at = |i: usize| order.iter().position(|x| *x == i);
            let lives = [0, 1, 2].iter().all(|i| at(*i) < at(3));
            differ.extend(check_moving_order(
                &mut s,
                &items,
                order,
                (&["a1", "b1"], "b2"),
                lives,
                (&history, &a0),
                &mut [],
            ));
        }
        assert_none_differ(differ, all.len());
    }
}

// ---- 5. when an op counts as written after a withdrawal -------------------------------------
//
// An op of a withdrawn member is written after the withdrawal only if its cut holds every op known
// here that withdraws its writer and whose author had the authority. Otherwise it raced one of them:
// it is fenced, and a survivor's tie delivers it.

/// The ops of several governance bodies, as one body.
fn bodies(of: &[&Opaque]) -> Opaque {
    let ops: Vec<&Value> = of.iter().map(|body| &body["ops"][0]).collect();
    j!({ "ops": ops })
}

/// A revoke of b by c, an observer, so without authority, on a's heads: stored, and no revoke.
fn observers_revoke(s: &mut Session) -> Opaque {
    let observer = admit_as(&mut s.a, "c", Role::Observer);
    s.gov.push(observer);
    let plane = s.a.factory.plane().expect("a governed factory has a plane");
    let heads = plane.gref().heads().to_vec();
    let op = GovOp::Revoke {
        principal: principal(s.mode, "b"),
    };
    let signed = match s.mode {
        Mode::Lite => SignedGovOp::from_parts_unsigned(op, heads, principal(s.mode, "c")),
        Mode::Signed => SignedGovOp::sign(op, heads, &key("c")),
    };
    j!({ "ops": [signed] })
}

/// r takes `items` in `order` and must show `first`. Then every one of `others` takes all items too,
/// and r and they each write once, in that order, the others taking it. Every replica must then hold
/// `base` and the writes, show `end`, and have masked b: each op the first writer has not followed
/// is all that is retained (n - 2 at the first writer, n - 1 at the others).
fn check_votes(
    (case, items, order): (&str, &[Item], &[usize]),
    r: &mut Peer,
    others: &mut [(&'static str, &mut Peer)],
    first: (Vec<String>, u64, [u64; 3]),
    (base, end): (&[&str], [u64; 3]),
) -> Option<String> {
    let names: Vec<&str> = order.iter().map(|i| items[*i].name).collect();
    let case = format!("{case}: {}", names.join(" "));
    let give = |to: &mut Peer, item: &Item| {
        if item.gov {
            g_take(to, item.from, &item.body);
        } else {
            take(to, item.from, &item.body);
        }
    };
    for i in order {
        give(r, &items[*i]);
    }
    if shown(r) != first {
        return Some(format!("{case}: r has {:?}, not {first:?}", shown(r)));
    }
    for (_, p) in others.iter_mut() {
        for item in items.iter().filter(|item| item.gov) {
            give(p, item);
        }
        for item in items.iter().filter(|item| !item.gov) {
            give(p, item);
        }
    }
    let mut all: Vec<(&'static str, &mut Peer)> = vec![("r", r)];
    all.extend(others.iter_mut().map(|(who, p)| (*who, &mut **p)));
    let mut keys = strings(base);
    for at in 0..all.len() {
        let who = all[at].0;
        let key = format!("{who}x");
        let body = write(all[at].1, &key);
        keys.push(key);
        for (to, (_, p)) in all.iter_mut().enumerate() {
            if to != at {
                take(p, who, &body);
            }
        }
    }
    keys.sort();
    for (at, (who, p)) in all.iter().enumerate() {
        if admits_b(p) {
            return Some(format!("{case} set-up: {who} still admits b"));
        }
        let left = (all.len() - if at == 0 { 2 } else { 1 }) as u64;
        let (got, want) = ((shown(p), retained(p)), ((keys.clone(), 0, end), left));
        if got != want {
            return Some(format!("{case}: {who} ends {got:?}, not {want:?}"));
        }
        if readout(p) != readout(all[0].1) {
            return Some(format!("{case}: {who} reads otherwise than r"));
        }
        if end[2] > 0 {
            assert_dropped(&case, p, "b", end[2] as usize);
        }
        assert_never_stale(&case, &[&**p]);
    }
    None
}

/// Two votes make the revoke, a's and d's, cast without knowing each other. b, which took one or none
/// of them and is still a member, writes b1; the admin that cast the one b took (a, if none) delivers
/// b1 and ties it. In all 24 orders r delivers both, and all read alike at the end.
#[test]
fn gv19_votes_every_order_of_two_votes_an_op_and_its_tie_delivers_both() {
    for (mode, saw) in MODES
        .into_iter()
        .flat_map(|m| ["none", "a's", "d's"].map(|saw| (m, saw)))
    {
        let mut differ = Vec::new();
        let all = orders(4);
        for order in &all {
            let mut s = Session::quorum_two(mode, &["d"]);
            let (mut b, mut d, mut r) = (s.peer("b"), s.peer("d"), s.peer("r"));
            let a0 = write(&mut s.a, "a0");
            take(&mut d, "a", &a0);
            take(&mut r, "a", &a0);
            let votes = [revoke(&mut s.a, "b"), revoke(&mut d, "b")];
            match saw {
                "a's" => g_take(&mut b, "a", &votes[0]),
                "d's" => g_take(&mut b, "d", &votes[1]),
                _ => {}
            }
            let b1 = write(&mut b, "b1");
            let (by, tying) = match saw {
                "d's" => ("d", &mut d),
                _ => ("a", &mut s.a),
            };
            take(tying, "b", &b1);
            let tie = write(tying, "tie");
            let items = [
                gov("a's", &votes[0]),
                gov("d's", &votes[1]),
                model("b1", "b", &b1),
                model("tie", by, &tie),
            ];
            let keys = ["a0", "b1", "tie"];
            differ.extend(check_votes(
                (&format!("{mode:?}, b took {saw}"), &items, order),
                &mut r,
                &mut [("a", &mut s.a), ("d", &mut d)],
                want(&keys, 0, [0, 0, 0]),
                (&keys, [0, 0, 0]),
            ));
        }
        assert_none_differ(differ, all.len());
    }
}

/// The same with no tie, b having taken a's vote. r delivers b1 exactly when b1 and a's vote both came
/// before d's, and its own write then ties it. Otherwise r fences b1, and it is dropped everywhere.
#[test]
fn gv19_votes_every_order_of_two_votes_and_an_untied_op_is_never_a_refusal() {
    for mode in MODES {
        let mut differ = Vec::new();
        let all = orders(3);
        for order in &all {
            let mut s = Session::quorum_two(mode, &["d"]);
            let (mut b, mut d, mut r) = (s.peer("b"), s.peer("d"), s.peer("r"));
            let a0 = write(&mut s.a, "a0");
            take(&mut d, "a", &a0);
            take(&mut r, "a", &a0);
            let votes = [revoke(&mut s.a, "b"), revoke(&mut d, "b")];
            g_take(&mut b, "a", &votes[0]);
            let b1 = write(&mut b, "b1");
            let items = [
                gov("a's", &votes[0]),
                gov("d's", &votes[1]),
                model("b1", "b", &b1),
            ];
            let (first, end) = if order[2] == 1 {
                (
                    want(&["a0", "b1"], 0, [0, 0, 0]),
                    (vec!["a0", "b1"], [0, 0, 0]),
                )
            } else {
                (want(&["a0"], 0, [1, 1, 0]), (vec!["a0"], [0, 0, 1]))
            };
            differ.extend(check_votes(
                (&format!("{mode:?}"), &items, order),
                &mut r,
                &mut [("a", &mut s.a), ("d", &mut d)],
                first,
                (&end.0, end.1),
            ));
        }
        assert_none_differ(differ, all.len());
    }
}

/// r takes both votes, in both orders, then b1, written under a's vote: fenced, with a decision that
/// names the revoke, and nothing refused. a's tie releases it: one survival on record.
#[test]
fn gv19_votes_an_op_between_two_votes_is_held_and_released_by_a_tie() {
    for (mode, last) in MODES.into_iter().flat_map(|m| [(m, 0), (m, 1)]) {
        let case = format!("{mode:?}, {} vote last", ["a's", "d's"][last]);
        let mut s = Session::quorum_two(mode, &["d"]);
        let (mut b, mut d, mut r) = (s.peer("b"), s.peer("d"), s.peer("r"));
        let votes = [revoke(&mut s.a, "b"), revoke(&mut d, "b")];
        g_take(&mut b, "a", &votes[0]);
        let b1 = write(&mut b, "b1");
        take(&mut s.a, "b", &b1);
        let a4 = write(&mut s.a, "a4");
        for vote in [1 - last, last] {
            g_take(&mut r, "a", &votes[vote]);
        }
        take(&mut r, "b", &b1);
        assert_eq!(shown(&r), want(&[], 0, [1, 1, 0]), "{case}: after b1");
        let causes = decided(&r, M, "b", "fenced");
        assert!(
            causes.len() == 1 && causes[0].contains("revoke"),
            "{case}: no fenced decision that names the revoke: {causes:?}"
        );
        take(&mut r, "a", &a4);
        assert_eq!(
            (shown(&r), survivals(&r)),
            (want(&["a4", "b1"], 0, [0, 0, 0]), 1),
            "{case}: after a's tie"
        );
    }
}

/// One vote is the revoke, a's, and an observer's crosses it. b, which took the observer's and is still
/// a member, writes b1; member s, there too, ties it. In all 24 orders r delivers both.
#[test]
fn gv19_votes_every_order_with_an_unauthorized_revoke_delivers_the_tied_op() {
    for mode in MODES {
        let mut differ = Vec::new();
        let all = orders(4);
        for order in &all {
            let mut s = Session::new(mode, &["b", "r", "s"]);
            let idle = observers_revoke(&mut s);
            let (mut b, mut t, mut r) = (s.peer("b"), s.peer("s"), s.peer("r"));
            let a0 = write(&mut s.a, "a0");
            take(&mut t, "a", &a0);
            take(&mut r, "a", &a0);
            let revocation = revoke(&mut s.a, "b");
            g_take(&mut b, "c", &idle);
            g_take(&mut t, "c", &idle);
            let b1 = write(&mut b, "b1");
            take(&mut t, "b", &b1);
            let tie = write(&mut t, "tie");
            let items = [
                gov("revoke", &revocation),
                gov("observer's", &idle),
                model("b1", "b", &b1),
                model("tie", "s", &tie),
            ];
            let keys = ["a0", "b1", "tie"];
            differ.extend(check_votes(
                (&format!("{mode:?}"), &items, order),
                &mut r,
                &mut [("a", &mut s.a), ("s", &mut t)],
                want(&keys, 0, [0, 0, 0]),
                (&keys, [0, 0, 0]),
            ));
        }
        assert_none_differ(differ, all.len());
    }
}

/// An op whose cut holds every authorized revoke of its writer is refused with its cause, in every
/// order: after two votes, after a revoke an observer's crossed (which keeps nothing alive), and after
/// a revoke that followed a readmission. Lite, whose ops carry no signature: the cut of an op b wrote
/// earlier is rewritten, as GV.04's 6b does.
#[test]
fn gv19_votes_an_op_written_after_every_vote_is_refused_with_its_cause() {
    let mode = Mode::Lite;
    let mut differ = Vec::new();
    for (what, order) in ["two votes", "an observer's revoke", "a readmission"]
        .into_iter()
        .flat_map(|what| orders(3).into_iter().map(move |order| (what, order)))
    {
        let mut s = Session::quorum_two(mode, &["d"]);
        if what != "two votes" {
            s = Session::new(mode, &["b", "r"]);
        }
        let governance = match what {
            "two votes" => {
                let mut d = s.peer("d");
                let votes = [revoke(&mut s.a, "b"), revoke(&mut d, "b")];
                g_take(&mut s.a, "d", &votes[1]);
                votes
            }
            "an observer's revoke" => {
                let idle = observers_revoke(&mut s);
                [idle, revoke(&mut s.a, "b")]
            }
            _ => {
                let (first, again) = (revoke(&mut s.a, "b"), readmit(&mut s.a, "b"));
                [bodies(&[&first, &again]), revoke(&mut s.a, "b")]
            }
        };
        // s.gov is still the governance from before the revokes.
        let (mut b, mut r) = (s.peer("b"), s.peer("r"));
        let mut b1 = write(&mut b, "b1");
        let mut a1 = write(&mut s.a, "a1");
        cut(&mut b1)["gref"] = cut(&mut a1)["gref"].clone();
        for i in &order {
            match i {
                0 | 1 => g_take(&mut r, "a", &governance[*i]),
                _ => take(&mut r, "b", &b1),
            }
        }
        let causes = decided(&r, M, "b", "refused");
        if shown(&r) != want(&[], 0, [0, 0, 1])
            || causes.len() != 1
            || !causes[0].contains("not a member")
        {
            differ.push(format!(
                "{what}, {order:?} of its two bodies and b1: {:?}, refused: {causes:?}",
                shown(&r)
            ));
        }
    }
    assert_none_differ(differ, 18);
}

/// An observer's revoke at r, before or after the real one, has not to be shown: b is masked once a
/// wrote under the real one.
#[test]
fn gv19_votes_an_unauthorized_revoke_does_not_delay_the_mask() {
    for (mode, idle_first) in MODES.into_iter().flat_map(|m| [(m, true), (m, false)]) {
        let case = format!("{mode:?}, the observer's first {idle_first}");
        let (mut s, _, mut r) = behind(mode, &[]);
        let idle = observers_revoke(&mut s);
        g_take(&mut r, "a", s.gov.last().expect("the observer's admission"));
        let revocation = revoke(&mut s.a, "b");
        if idle_first {
            g_take(&mut r, "c", &idle);
            g_take(&mut r, "a", &revocation);
        } else {
            g_take(&mut r, "a", &revocation);
            g_take(&mut r, "c", &idle);
        }
        assert_eq!(retained(&r), 2, "{case}: a has shown nothing");
        let a3 = write(&mut s.a, "a3");
        take(&mut r, "a", &a3);
        assert_eq!(
            (shown(&r), retained(&r)),
            (want(&["a2", "a3"], 0, [0, 0, 0]), 0),
            "{case}: a showed the revoke"
        );
        assert_never_stale(&case, &[&s.a, &r]);
    }
}

/// Three admins. a's and d's votes revoke b, a admits b again, and b writes b1, which a ties. e's vote,
/// cast before all that, is known to none of them; with it b is out again. The votes from before the
/// readmission count with it: b1 does not follow e's, whichever came last, so r delivers b1 in all 24
/// orders of e's vote, the rest of the governance as one body, b1 and the tie.
#[test]
fn gv19_votes_every_order_of_a_late_vote_and_a_readmission_delivers_the_tied_op() {
    for mode in MODES {
        let mut differ = Vec::new();
        let all = orders(4);
        for order in &all {
            let mut s = Session::quorum_two(mode, &["d", "e"]);
            let (mut b, mut d, mut e, mut r) = (s.peer("b"), s.peer("d"), s.peer("e"), s.peer("r"));
            let a0 = write(&mut s.a, "a0");
            for p in [&mut d, &mut e, &mut r] {
                take(p, "a", &a0);
            }
            let votes = [revoke(&mut s.a, "b"), revoke(&mut d, "b")];
            let late = revoke(&mut e, "b");
            g_take(&mut s.a, "d", &votes[1]);
            let again = readmit(&mut s.a, "b");
            let rest = bodies(&[&votes[0], &votes[1], &again]);
            g_take(&mut b, "a", &rest);
            let b1 = write(&mut b, "b1");
            take(&mut s.a, "b", &b1);
            let tie = write(&mut s.a, "tie");
            let items = [
                gov("e's", &late),
                gov("the rest", &rest),
                model("b1", "b", &b1),
                model("tie", "a", &tie),
            ];
            let keys = ["a0", "b1", "tie"];
            differ.extend(check_votes(
                (&format!("{mode:?}"), &items, order),
                &mut r,
                &mut [("a", &mut s.a), ("d", &mut d), ("e", &mut e)],
                want(&keys, 0, [0, 0, 0]),
                (&keys, [0, 0, 0]),
            ));
        }
        assert_none_differ(differ, all.len());
    }
}
