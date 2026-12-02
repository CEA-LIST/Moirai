//! GV.11's shared world (vault spec/items/GV.11.md): replicas of model log M and G, lite or signed,
//! driven in process through the composition model_node uses (governed(factory(), Some(genesis))
//! under lite, signed(factory(), genesis, key) under signed) and the port traits only, as
//! moirai-interp/tests/gv04_admission.rs and gv06_signed.rs drive them. Deterministic test seeds
//! only. Included by gv11_transfer.rs and gv11_rules.rs, each of which declares `common`.
//!
//! The contract the spec registers:
//!   adopt_transfer's Err names the failing check by one token (donor_not_admitted, bad_signature,
//!     wrong_donor, wrong_requester, wrong_log, wrong_session, snapshot_mismatch, log_mismatch,
//!     frontier_mismatch, cut_not_attested, rules_mismatch, unreadable) and the donor's id
//!   admission[M].transfers = {refused: transfers refused since start, last: the latest refusal's
//!     text, naming its token and donor}, on G's read_state (GET /api/governance without "mode")
//!   signed, the snapshot object carries "transfer": {statement, signature}, both lowercase hex: the
//!     Detune line's statement bytes (nonce 32 zeros), the donor's Ed25519 signature over them; its
//!     snapshot hash is of the snapshot object's compact JSON text without "transfer", its log hash
//!     of the log's exact text (a JSON string payload's text, or a value payload's compact text)
#![allow(dead_code)]

use moirai_governance::Signature;
use moirai_governance::policy::{Credential, Role};
use moirai_governance::{GenesisCertificate, GovOp, Policy, Principal, ReplicaKeypair};
use moirai_netstack::{LogId, LogPayload, Opaque, ReplicaFactory, ReplicaPort};
use moirai_netstack_governed::{GovernedFactory, governed, log_id, signed};
use moirai_netstack_interp::{Factory, factory};
use serde_json::{Value, json as j};
use sha2::{Digest, Sha256};

use crate::common::{LOG as M, json, open_op, put};

pub type Port = <GovernedFactory<Factory> as ReplicaFactory>::Replica;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Lite,
    Signed,
}

pub fn key(who: &str) -> ReplicaKeypair {
    ReplicaKeypair::from_phrase(&format!("gv11-{who}"))
}

/// What the replica `who` answers to: its name under lite, its key's display id under signed.
pub fn id(mode: Mode, who: &str) -> String {
    match mode {
        Mode::Lite => who.to_string(),
        Mode::Signed => key(who).public().display_id(),
    }
}

pub fn principal(mode: Mode, who: &str) -> Principal {
    match mode {
        Mode::Lite => Principal::new(who).expect("a principal"),
        Mode::Signed => key(who).public(),
    }
}

pub fn genesis(mode: Mode, label: &str) -> GenesisCertificate {
    match mode {
        Mode::Lite => {
            GenesisCertificate::create_unsigned(principal(mode, "a"), label, Policy::default())
        }
        Mode::Signed => GenesisCertificate::create(&key("a"), label, Policy::default()),
    }
}

/// `who`'s factory, as model_node builds it for the mode.
pub fn factory_for(mode: Mode, who: &str, g: &GenesisCertificate) -> GovernedFactory<Factory> {
    match mode {
        Mode::Lite => governed(factory(), Some(g.clone())),
        Mode::Signed => signed(factory(), g.clone(), key(who)),
    }
}

pub struct Peer {
    pub mode: Mode,
    pub id: String,
    pub glog: String,
    pub factory: GovernedFactory<Factory>,
    pub model: Port,
    pub gov: Port,
}

/// One replica: M opened first, as model_node opens its default log before G.
pub fn peer(mode: Mode, who: &str, g: &GenesisCertificate) -> Peer {
    let me = id(mode, who);
    let glog = log_id(&g.session_id()).as_str().to_string();
    let mut f = factory_for(mode, who, g);
    let members = [me.clone()];
    let model = f.open(M, &me, &members);
    let gov = f.open(&glog, &me, &members);
    Peer {
        mode,
        id: me,
        glog,
        factory: f,
        model,
        gov,
    }
}

pub fn gov_op(p: &mut Peer, op: GovOp) -> Opaque {
    let body = serde_json::to_value(op).expect("a governance op serializes");
    p.gov
        .submit(body)
        .unwrap_or_else(|e| panic!("set-up: {} refused a governance op: {e}", p.id))
}

pub fn admit_as(p: &mut Peer, who: &str, role: Role) -> Opaque {
    let principal = principal(p.mode, who);
    let credential = Credential::Human;
    gov_op(
        p,
        GovOp::Approve {
            principal,
            role,
            credential,
        },
    )
}

pub fn admit(p: &mut Peer, who: &str) -> Opaque {
    admit_as(p, who, Role::Member)
}

pub fn revoke(p: &mut Peer, who: &str) -> Opaque {
    let principal = principal(p.mode, who);
    gov_op(p, GovOp::Revoke { principal })
}

/// Governance ops from `from` reach `to`'s G only.
pub fn g_take(to: &mut Peer, from: &str, body: &Opaque) {
    let from = id(to.mode, from);
    to.gov
        .apply_remote(&from, body.clone())
        .unwrap_or_else(|e| panic!("set-up: {}'s G refused ops from {from}: {e}", to.id));
}

pub fn install(p: &mut Peer) -> Opaque {
    p.model
        .submit(json(&open_op()))
        .unwrap_or_else(|e| panic!("set-up: {} refused the Install: {e}", p.id))
}

pub fn write(p: &mut Peer, key: &str) -> Opaque {
    p.model
        .submit(json(&put(key, 'x')))
        .unwrap_or_else(|e| panic!("set-up: {} refused its write {key}: {e}", p.id))
}

/// What `asker` lacks of M, from `donor`, through the node's sync path (sync_body, frontier_in,
/// ops_since, batch_body), applied at `asker`.
pub fn sync(asker: &mut Peer, donor: &mut Peer) {
    let log = LogId::parse(M).expect("a log id");
    let since = asker.model.sync_body(&log);
    let frontier = donor.model.frontier_in(&since);
    let ops = donor
        .model
        .ops_since(frontier)
        .unwrap_or_else(|e| panic!("set-up: {} did not answer {}: {e}", donor.id, asker.id));
    let batch = donor.model.batch_body(&log, &[ops]);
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

/// The state transfer of M `donor` serves to `requester`.
pub fn served(donor: &mut Peer, requester: &str) -> (Opaque, LogPayload) {
    donor
        .model
        .state_transfer(requester)
        .unwrap_or_else(|| panic!("set-up: {} offers no transfer", donor.id))
        .unwrap_or_else(|e| panic!("set-up: {} refused {requester} a transfer: {e}", donor.id))
}

pub fn keys(p: &Port) -> Vec<String> {
    let mut keys: Vec<String> = match p.read_state() {
        Value::Object(map) => map.keys().cloned().collect(),
        _ => Vec::new(),
    };
    keys.sort();
    keys
}

pub fn progress(p: &Port) -> (u64, u64, u64) {
    let p = p.progress();
    (p.delivered, p.pending, p.retained)
}

/// admission[M].transfers on G's read-out.
pub fn transfers(gov: &Port) -> Value {
    gov.read_state()["admission"][M]["transfers"].clone()
}

/// `joiner` refuses the transfer `parts` sent by `from`, naming `check` and `from`; M stays as it
/// was; G's read-out counts it as the joiner's `nth` refused transfer and names it as the latest.
pub fn assert_refused(
    joiner: &mut Peer,
    from: &str,
    parts: (Opaque, LogPayload),
    check: &str,
    nth: u64,
    case: &str,
) {
    let before = (
        keys(&joiner.model),
        progress(&joiner.model),
        joiner.model.members(),
    );
    let (snapshot, log) = parts;
    let err = match joiner.model.adopt_transfer(from, snapshot, log) {
        Ok(()) => panic!(
            "{case}: {} adopted the transfer from {from}; M now reads keys {:?}",
            joiner.id,
            keys(&joiner.model)
        ),
        Err(e) => e,
    };
    assert!(
        err.contains(check) && err.contains(from),
        "{case}: the refusal names not both the check {check} and the donor {from}: {err}"
    );
    assert_eq!(
        (
            keys(&joiner.model),
            progress(&joiner.model),
            joiner.model.members()
        ),
        before,
        "{case}: the refused transfer changed {}'s M",
        joiner.id
    );
    let t = transfers(&joiner.gov);
    assert_eq!(
        t["refused"].as_u64(),
        Some(nth),
        "{case}: G's read-out does not count {nth} refused transfers: {t}"
    );
    let last = t["last"].as_str().unwrap_or_default();
    assert!(
        last.contains(check) && last.contains(from),
        "{case}: G's read-out's last refusal names not both {check} and {from}: {t}"
    );
}

/// `joiner` adopts `donor`'s honest transfer: M reads as the donor's, with the donor's member order.
pub fn assert_adopted(joiner: &mut Peer, donor: &mut Peer, case: &str) {
    let (snapshot, log) = served(donor, &joiner.id.clone());
    if let Err(e) = joiner.model.adopt_transfer(&donor.id, snapshot, log) {
        panic!(
            "{case}: {} refused {}'s honest transfer: {e}",
            joiner.id, donor.id
        );
    }
    assert_eq!(
        keys(&joiner.model),
        keys(&donor.model),
        "{case}: the adopted M is not the donor's"
    );
    assert_eq!(
        joiner.model.members(),
        donor.model.members(),
        "{case}: the adopted member order is not the donor's"
    );
}

/// a founds the session; b, c, j and k are admitted; x holds every governance op but is never
/// admitted. a opens M and writes a1 and a2; b, c and x take them through the sync path. j and k
/// hold the governance and nothing of M.
pub struct World {
    pub genesis: GenesisCertificate,
    /// a's governance op bodies, in order.
    pub gov_ops: Vec<Opaque>,
    pub a: Peer,
    pub b: Peer,
    pub c: Peer,
    pub j: Peer,
    pub k: Peer,
    pub x: Peer,
}

pub fn world(mode: Mode) -> World {
    world_in(mode, "gv11")
}

/// [`world`] in the session `label` names: the same keys in another session.
pub fn world_in(mode: Mode, label: &str) -> World {
    let g = genesis(mode, label);
    let [mut a, mut b, mut c, mut j, mut k, mut x] =
        ["a", "b", "c", "j", "k", "x"].map(|who| peer(mode, who, &g));
    let mut gov_ops = Vec::new();
    for who in ["b", "c", "j", "k"] {
        let op = admit(&mut a, who);
        for p in [&mut b, &mut c, &mut j, &mut k, &mut x] {
            g_take(p, "a", &op);
        }
        gov_ops.push(op);
    }
    install(&mut a);
    write(&mut a, "a1");
    write(&mut a, "a2");
    for p in [&mut b, &mut c, &mut x] {
        sync(p, &mut a);
        assert_eq!(
            keys(&p.model),
            ["a1", "a2"],
            "set-up: {} did not take a's M",
            p.id
        );
    }
    World {
        genesis: g,
        gov_ops,
        a,
        b,
        c,
        j,
        k,
        x,
    }
}

// ---- the signed statement, by its fixed offsets (Detune note 28 section 3.4) -----------------

pub const TRANSFER_DOMAIN: &[u8] = b"moirai/state-transfer/v1\0";
pub const MODEL_V2_DOMAIN: &[u8] = b"moirai/model/v2\0";
const BOUND: u64 = 1 << 30;

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

pub fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).expect("set-up: hex"))
        .collect()
}

pub fn sha256(bytes: &[u8]) -> Vec<u8> {
    Sha256::digest(bytes).to_vec()
}

pub fn statement(snapshot: &Opaque) -> Vec<u8> {
    unhex(
        snapshot["transfer"]["statement"]
            .as_str()
            .expect("the signed snapshot carries no transfer.statement"),
    )
}

/// The text the statement's snapshot hash covers.
pub fn snapshot_text(snapshot: &Opaque) -> String {
    let mut snapshot = snapshot.clone();
    snapshot
        .as_object_mut()
        .expect("set-up: a snapshot is an object")
        .remove("transfer");
    snapshot.to_string()
}

/// The text the statement's log hash covers.
pub fn log_text(log: &LogPayload) -> String {
    match log.clone().decode_within(BOUND) {
        Some(Value::String(text)) => text,
        Some(value) => value.to_string(),
        None => panic!("set-up: the served log does not decode"),
    }
}

/// `log` saying `text` instead, in the form `log` has.
pub fn with_log_text(log: &LogPayload, text: &str) -> LogPayload {
    let value = match log.clone().decode_within(BOUND) {
        Some(Value::String(_)) => Value::from(text),
        _ => serde_json::from_str(text).expect("set-up: the altered log parses"),
    };
    let raw = serde_json::to_vec(&value).expect("set-up: the altered log serializes");
    LogPayload::encode(value, &raw)
}

/// `snapshot` with its statement's hashes and lengths set to what `snapshot` and `log` now say,
/// then edited, under `who`'s signature: what a member that lies in its own name sends.
pub fn resigned(
    mut snapshot: Opaque,
    log: &LogPayload,
    who: &str,
    edit: impl FnOnce(&mut Vec<u8>),
) -> Opaque {
    let mut bytes = statement(&snapshot);
    bytes.truncate(bytes.len() - 80);
    for text in [snapshot_text(&snapshot), log_text(log)] {
        bytes.extend(sha256(text.as_bytes()));
        bytes.extend((text.len() as u64).to_be_bytes());
    }
    edit(&mut bytes);
    snapshot["transfer"] = j!({
        "statement": hex(&bytes),
        "signature": hex(&key(who).sign(&bytes).to_bytes()),
    });
    snapshot
}

/// Whether `snapshot`'s signature verifies under `who`'s key over its statement as carried.
pub fn verifies(snapshot: &Opaque, who: &str) -> bool {
    let signature: [u8; 64] = unhex(snapshot["transfer"]["signature"].as_str().unwrap_or(""))
        .try_into()
        .expect("set-up: a 64-byte signature");
    key(who)
        .key()
        .verify(&statement(snapshot), &Signature::from_bytes(&signature))
}

/// The carried cut of `origin`'s op `seq`.
pub fn cut_of<'a>(snapshot: &'a mut Opaque, origin: &str, seq: u64) -> &'a mut Value {
    snapshot["cuts"]
        .as_array_mut()
        .expect("set-up: the snapshot carries its cuts")
        .iter_mut()
        .find(|cut| cut[0] == origin && cut[1] == seq)
        .unwrap_or_else(|| panic!("set-up: no carried cut of {origin} {seq}"))
}
