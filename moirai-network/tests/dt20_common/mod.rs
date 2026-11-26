//! DT.20 oracle harness: bootstrap snapshot trust on the Detune JSON CRDT
//! component (vault `spec/items/DT.20.md`; note 28 section 3, revision 3,
//! S1 to S20; note 30 section 7 for S20).
//!
//! Oracle code, written by the validator before any implementation. The node
//! under test is `GenericNode` itself, as in DT.13: every node of a scenario is
//! a `GenericNode<NRec, LineTransport>` (DT.13's harness, included unchanged
//! but for its registered DT.20 amendment), governed through
//! `subscribe_to_plane`, and every frame between two nodes is the line its
//! transport wrote, handed to `GenericNode::handle_transport_message` with the
//! sender's peer id.
//!
//! What this harness adds:
//!
//! - The statement of note 28 section 3.4, encoded and decoded by the oracle's
//!   own writer (`Statement`), written field by field from the note and held to
//!   the bytes `dt28_vectors.py` computes (`dt20_vector.rs`). The
//!   implementation's statement is read off the wire and compared with it; it
//!   is never asked to build one, except in the vector test.
//! - Responses as text (`Response`): what a joiner is handed is always a line,
//!   either the one a donor's node wrote or that line edited the way a relay or
//!   a dishonest donor edits it (a byte of the snapshot, the log, the envelope's
//!   log id, the signature), re-signed with the donor's key where the case says
//!   "dt-alice validly signs".
//! - The application's half of step 9 (`nrec_header`): the header hook an
//!   application installs beside its import function. It reports what the
//!   imported log says (its document id, its header's rules digest, the digest
//!   recomputed from the descriptor it retains, whether the table rebuilt from
//!   that descriptor is the one it carries); the node compares.
//! - The joiner's own request (`poll`, `ask_from`): a joiner adopts only an
//!   answer to a request its node issued, so every scenario starts from the
//!   request line the joiner's node wrote.
//!
//! The seams the oracle needs are registered in the spec (section 4). A setup
//! step that fails is a harness error (`DT.20 HARNESS ERROR`, or an included
//! harness's), never a counted check.

#![allow(dead_code)]

#[path = "../dt13_common/mod.rs"]
mod dt13_common;
pub use dt13_common::*;

use std::{
    collections::BTreeMap,
    fmt::Display,
    io::{Read as _, Write as _},
    time::Duration,
};

use base64::Engine as _;
use moirai_governance::{
    key::{ReplicaKeypair, Signature},
    policy::{Credential, Policy, Role},
    GenesisCertificate, GovOp, SharedPlane, SignedGovOp,
};
use moirai_network::state_transfer::TransferHeader;
// DT.164a5b, S1: the log id is the harness's text id (`LogId`, through
// `dt13_common`), turned into the network's (`.net()`) where the node takes it.
use moirai_protocol::governance::hash::Hash;
use serde_json::{json, Value};
use sha2::{Digest as _, Sha256};

/// Just past `STATE_TRANSFER_RETRY` (2 s, note 28 section 3.3): long enough
/// for the retry timer to have run out.
pub const RETRY_WAIT: Duration = Duration::from_millis(2_150);

/// Field 0 of the statement (note 28 section 3.4): 25 bytes.
pub const TRANSFER_DOMAIN: &[u8] = b"moirai/state-transfer/v1\0";

/// The v2 model domain (note 28 section 2.2): 16 bytes.
pub const MODEL_V2_DOMAIN: &[u8] = b"moirai/model/v2\0";

/// The refusal codes of note 28 section 3.6, as `transfer_refused` names them.
pub const CODES: [&str; 17] = [
    "unsolicited",
    "stale_nonce",
    "wrong_donor",
    "wrong_requester",
    "wrong_log",
    "wrong_session",
    "donor_not_admitted",
    "bad_signature",
    "snapshot_mismatch",
    "log_mismatch",
    "unreadable",
    "wrong_header_id",
    "rules_mismatch",
    "table_mismatch",
    "frontier_mismatch",
    "mask_disagrees",
    "suffix_signature",
];

// -----------------------------------------------------------------------------
// Harness errors and checks, with DT.20's prefix
// -----------------------------------------------------------------------------

/// Stop the test: the scenario did not set up what it says it sets up. Never a
/// counted check.
pub fn stop(context: &str, detail: impl Display) -> ! {
    panic!("DT.20 HARNESS ERROR {context}: {detail}")
}

/// The checks of one case. Every check prints one line
/// `DT.20 CHECK <case> <id> PASS|FAIL <detail>`; `finish` prints the case
/// verdict and fails the test if any check failed.
pub struct Case {
    name: String,
    failed: Vec<String>,
    passed: usize,
}

impl Case {
    pub fn new(name: &str) -> Self {
        println!("DT.20 CASE {name}: begin");
        Self {
            name: name.to_owned(),
            failed: Vec::new(),
            passed: 0,
        }
    }

    pub fn check(&mut self, id: &str, ok: bool, detail: impl Display) -> bool {
        if ok {
            self.passed += 1;
            println!("DT.20 CHECK {} {id} PASS {detail}", self.name);
        } else {
            self.failed.push(id.to_owned());
            println!("DT.20 CHECK {} {id} FAIL {detail}", self.name);
        }
        ok
    }

    /// A line for the record that is not a pass or fail criterion.
    pub fn report(&self, id: &str, detail: impl Display) {
        println!("DT.20 REPORT {} {id} {detail}", self.name);
    }

    pub fn finish(self) {
        if self.failed.is_empty() {
            println!("DT.20 CASE {}: PASS ({} checks)", self.name, self.passed);
        } else {
            println!(
                "DT.20 CASE {}: FAIL ({} of {} checks failed: {})",
                self.name,
                self.failed.len(),
                self.failed.len() + self.passed,
                self.failed.join(" ")
            );
            panic!("DT.20 case {} failed: {}", self.name, self.failed.join(" "));
        }
    }
}

// -----------------------------------------------------------------------------
// Bytes
// -----------------------------------------------------------------------------

pub fn sha256(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

pub fn arr32(bytes: &[u8], what: &str) -> [u8; 32] {
    bytes
        .try_into()
        .unwrap_or_else(|_| stop("bytes", format!("{what}: {} bytes, not 32", bytes.len())))
}

/// A principal's 32 key bytes.
pub fn key_bytes(phrase: &str) -> [u8; 32] {
    *principal(phrase).as_bytes()
}

/// The 32 bytes a 64-hex replica id names.
pub fn id_bytes(id: &str) -> [u8; 32] {
    arr32(
        &unhex(id).unwrap_or_else(|| stop("bytes", format!("{id} is not hex"))),
        "an id",
    )
}

/// zlib, then standard base64: what `LogPayload::Deflate` carries.
pub fn deflate_b64(bytes: &[u8]) -> String {
    let mut encoder = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    encoder
        .write_all(bytes)
        .unwrap_or_else(|e| stop("deflate", e));
    let deflated = encoder.finish().unwrap_or_else(|e| stop("deflate", e));
    base64::engine::general_purpose::STANDARD.encode(deflated)
}

pub fn inflate_b64(text: &str) -> Vec<u8> {
    let deflated = base64::engine::general_purpose::STANDARD
        .decode(text)
        .unwrap_or_else(|e| stop("inflate", format!("base64: {e}")));
    let mut raw = Vec::new();
    flate2::read::ZlibDecoder::new(&deflated[..])
        .read_to_end(&mut raw)
        .unwrap_or_else(|e| stop("inflate", e));
    raw
}

pub fn utf8(bytes: &[u8], what: &str) -> String {
    String::from_utf8(bytes.to_vec()).unwrap_or_else(|e| stop("utf8", format!("{what}: {e}")))
}

// -----------------------------------------------------------------------------
// The statement, by the oracle's own writer (note 28 section 3.4)
// -----------------------------------------------------------------------------

/// The twelve fields of the donor's statement. `encode` writes them exactly as
/// note 28 section 3.4 lays them out, with the governance writer's
/// conventions: big-endian integers, `u32` length prefixes and counts, fixed
/// 32-byte keys and hashes; the heads ascending without duplicates, the
/// frontier ascending by key with zero entries omitted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Statement {
    pub requester: [u8; 32],
    pub donor: [u8; 32],
    pub nonce: [u8; 32],
    pub log_id: String,
    pub rules: [u8; 32],
    pub session: [u8; 32],
    pub heads: Vec<[u8; 32]>,
    pub frontier: Vec<([u8; 32], u64)>,
    pub snapshot_sha: [u8; 32],
    pub snapshot_len: u64,
    pub log_sha: [u8; 32],
    pub log_len: u64,
}

impl Statement {
    pub fn encode(&self) -> Vec<u8> {
        let mut heads = self.heads.clone();
        heads.sort_unstable();
        heads.dedup();
        let mut frontier: Vec<([u8; 32], u64)> = self
            .frontier
            .iter()
            .copied()
            .filter(|(_, n)| *n != 0)
            .collect();
        frontier.sort_unstable();
        let mut out = Vec::new();
        out.extend_from_slice(TRANSFER_DOMAIN);
        out.push(1);
        out.extend_from_slice(&self.requester);
        out.extend_from_slice(&self.donor);
        out.extend_from_slice(&self.nonce);
        out.extend_from_slice(&(self.log_id.len() as u32).to_be_bytes());
        out.extend_from_slice(self.log_id.as_bytes());
        out.extend_from_slice(&self.rules);
        out.extend_from_slice(&self.session);
        out.extend_from_slice(&(heads.len() as u32).to_be_bytes());
        for head in &heads {
            out.extend_from_slice(head);
        }
        out.extend_from_slice(&(frontier.len() as u32).to_be_bytes());
        for (key, n) in &frontier {
            out.extend_from_slice(key);
            out.extend_from_slice(&n.to_be_bytes());
        }
        out.extend_from_slice(&self.snapshot_sha);
        out.extend_from_slice(&self.snapshot_len.to_be_bytes());
        out.extend_from_slice(&self.log_sha);
        out.extend_from_slice(&self.log_len.to_be_bytes());
        out
    }

    /// Read a statement back; `Err` names the first field that does not read.
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        struct R<'a>(&'a [u8], usize);
        impl R<'_> {
            fn take(&mut self, n: usize, what: &str) -> Result<&[u8], String> {
                let end = self.1 + n;
                if end > self.0.len() {
                    return Err(format!("truncated at {what}"));
                }
                let out = &self.0[self.1..end];
                self.1 = end;
                Ok(out)
            }
            fn b32(&mut self, what: &str) -> Result<[u8; 32], String> {
                Ok(self.take(32, what)?.try_into().unwrap_or([0; 32]))
            }
            fn u32(&mut self, what: &str) -> Result<u32, String> {
                let b = self.take(4, what)?;
                Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
            }
            fn u64(&mut self, what: &str) -> Result<u64, String> {
                let b = self.take(8, what)?;
                let mut a = [0u8; 8];
                a.copy_from_slice(b);
                Ok(u64::from_be_bytes(a))
            }
        }
        let mut r = R(bytes, 0);
        if r.take(TRANSFER_DOMAIN.len(), "domain")? != TRANSFER_DOMAIN {
            return Err("domain".into());
        }
        if r.take(1, "version")? != [1] {
            return Err("encoding version".into());
        }
        let requester = r.b32("requester")?;
        let donor = r.b32("donor")?;
        let nonce = r.b32("nonce")?;
        let n = r.u32("log id length")? as usize;
        let log_id = String::from_utf8(r.take(n, "log id")?.to_vec())
            .map_err(|_| "log id utf8".to_owned())?;
        let rules = r.b32("rules digest")?;
        let session = r.b32("session")?;
        let count = r.u32("head count")?;
        let mut heads = Vec::new();
        for _ in 0..count {
            heads.push(r.b32("head")?);
        }
        let count = r.u32("frontier count")?;
        let mut frontier = Vec::new();
        for _ in 0..count {
            let key = r.b32("frontier key")?;
            frontier.push((key, r.u64("frontier count")?));
        }
        let snapshot_sha = r.b32("snapshot hash")?;
        let snapshot_len = r.u64("snapshot length")?;
        let log_sha = r.b32("log hash")?;
        let log_len = r.u64("log length")?;
        if r.1 != bytes.len() {
            return Err("trailing bytes".into());
        }
        Ok(Self {
            requester,
            donor,
            nonce,
            log_id,
            rules,
            session,
            heads,
            frontier,
            snapshot_sha,
            snapshot_len,
            log_sha,
            log_len,
        })
    }

    /// Fields 10 and 11 for these exact bytes.
    pub fn bind(&mut self, snapshot: &[u8], log: &[u8]) {
        self.snapshot_sha = sha256(snapshot);
        self.snapshot_len = snapshot.len() as u64;
        self.log_sha = sha256(log);
        self.log_len = log.len() as u64;
    }

    pub fn frontier_map(&self) -> BTreeMap<[u8; 32], u64> {
        self.frontier.iter().copied().collect()
    }
}

/// `signer`'s Ed25519 signature over `bytes`, with the phrase key.
pub fn sign_bytes(signer: &str, bytes: &[u8]) -> [u8; 64] {
    key(signer).sign(bytes).to_bytes()
}

/// Whether `signature` verifies over `bytes` under `signer`'s key.
pub fn verifies(signer: &str, bytes: &[u8], signature: &[u8; 64]) -> bool {
    principal(signer).verify(bytes, &Signature::from_bytes(signature))
}

/// The vector's keys: Ed25519 from the seed SHA-256("cea-crdt/detune-test-seed/" + name)
/// (`dt28_vectors.py`, `test_key`).
pub fn vector_key(name: &str) -> ReplicaKeypair {
    let mut seed_input = b"cea-crdt/detune-test-seed/".to_vec();
    seed_input.extend_from_slice(name.as_bytes());
    ReplicaKeypair::from_seed(&sha256(&seed_input))
}

// -----------------------------------------------------------------------------
// Responses as text
// -----------------------------------------------------------------------------

/// One `StateResponse` line, read and edited as JSON text, in the frame form
/// note 28 sections 3.4 and 3.5 give it: `statement` (lowercase hex of the
/// statement bytes, or null), `signature` (128 lowercase hex, or null),
/// `snapshot_bytes` (the exact snapshot text), `log` (`{"encoding":"Plain",
/// "log":<the exact log text>}` or `{"encoding":"Deflate","log":<base64>}`),
/// `log_id`.
#[derive(Clone, Debug)]
pub struct Response {
    pub frame: Value,
}

impl Response {
    pub fn parse(line: &str) -> Self {
        let frame: Value = serde_json::from_str(line.trim_end())
            .unwrap_or_else(|e| stop("response", format!("a response line is JSON: {e}")));
        if frame.get("type").and_then(Value::as_str) != Some("StateResponse") {
            stop(
                "response",
                format!(
                    "not a StateResponse: {}",
                    frame.get("type").unwrap_or(&Value::Null)
                ),
            );
        }
        Self { frame }
    }

    pub fn line(&self) -> String {
        line_from(&self.frame)
    }

    pub fn statement_bytes(&self) -> Option<Vec<u8>> {
        let text = self.frame.get("statement")?.as_str()?;
        Some(unhex(text).unwrap_or_else(|| stop("response", "the statement is hex")))
    }

    /// The statement, decoded by the oracle's reader; a harness error when the
    /// donor's bytes do not read as note 28 section 3.4 lays them out.
    pub fn statement(&self) -> Statement {
        let bytes = self
            .statement_bytes()
            .unwrap_or_else(|| stop("response", "the response carries a statement"));
        Statement::decode(&bytes)
            .unwrap_or_else(|e| stop("response", format!("the statement reads: {e}")))
    }

    pub fn signature(&self) -> Option<[u8; 64]> {
        let text = self.frame.get("signature")?.as_str()?;
        let bytes = unhex(text).unwrap_or_else(|| stop("response", "the signature is hex"));
        Some(
            bytes
                .try_into()
                .unwrap_or_else(|_| stop("response", "the signature is 64 bytes")),
        )
    }

    pub fn snapshot_text(&self) -> String {
        self.frame
            .get("snapshot_bytes")
            .and_then(Value::as_str)
            .unwrap_or_else(|| stop("response", "snapshot_bytes is a string"))
            .to_owned()
    }

    pub fn snapshot_json(&self) -> Value {
        serde_json::from_str(&self.snapshot_text())
            .unwrap_or_else(|e| stop("response", format!("the snapshot is JSON: {e}")))
    }

    pub fn encoding(&self) -> String {
        self.frame
            .pointer("/log/encoding")
            .and_then(Value::as_str)
            .unwrap_or_else(|| stop("response", "the log payload names its encoding"))
            .to_owned()
    }

    /// The uncompressed log bytes the payload carries.
    pub fn log_bytes(&self) -> Vec<u8> {
        let carried = self
            .frame
            .pointer("/log/log")
            .and_then(Value::as_str)
            .unwrap_or_else(|| stop("response", "the log payload carries a string"));
        match self.encoding().as_str() {
            "Plain" => carried.as_bytes().to_vec(),
            "Deflate" => inflate_b64(carried),
            other => stop("response", format!("unknown encoding {other}")),
        }
    }

    pub fn log_json(&self) -> Value {
        serde_json::from_slice(&self.log_bytes())
            .unwrap_or_else(|e| stop("response", format!("the log is JSON: {e}")))
    }

    pub fn log_id(&self) -> String {
        self.frame
            .get("log_id")
            .and_then(Value::as_str)
            .unwrap_or_else(|| stop("response", "the frame names a log"))
            .to_owned()
    }

    pub fn nonce(&self) -> [u8; 32] {
        self.statement().nonce
    }

    pub fn with_snapshot_text(mut self, text: &str) -> Self {
        self.frame["snapshot_bytes"] = Value::String(text.to_owned());
        self
    }

    /// The log payload replaced by `bytes`, carried as `encoding`.
    pub fn with_log_bytes(mut self, bytes: &[u8], encoding: &str) -> Self {
        let carried = match encoding {
            "Plain" => utf8(bytes, "a Plain log"),
            "Deflate" => deflate_b64(bytes),
            other => stop("response", format!("unknown encoding {other}")),
        };
        self.frame["log"] = json!({ "encoding": encoding, "log": carried });
        self
    }

    pub fn with_statement(mut self, statement: &[u8], signature: &[u8; 64]) -> Self {
        self.frame["statement"] = Value::String(hex(statement));
        self.frame["signature"] = Value::String(hex(signature));
        self
    }

    pub fn with_log_id(mut self, log: &LogId) -> Self {
        self.frame["log_id"] = Value::String(log.as_str().to_owned());
        self
    }

    /// Statement and signature removed, as an unsigned donor answers.
    pub fn unsigned(mut self) -> Self {
        self.frame["statement"] = Value::Null;
        self.frame["signature"] = Value::Null;
        self
    }

    /// The statement rebuilt from this response's own, its hashes bound to the
    /// bytes it now carries, `edit` applied, and signed by `signer`: "dt-alice
    /// validly signs" a response whose content the case changed.
    pub fn resigned(self, signer: &str, edit: impl FnOnce(&mut Statement)) -> Self {
        let mut statement = self.statement();
        statement.bind(self.snapshot_text().as_bytes(), &self.log_bytes());
        edit(&mut statement);
        let bytes = statement.encode();
        let signature = sign_bytes(signer, &bytes);
        self.with_statement(&bytes, &signature)
    }

    /// The snapshot's `admitted` mask, expanded to the snapshot's member list
    /// with a missing entry read as counted (note 28 section 3.6 step 11).
    pub fn effective_mask(&self) -> Vec<(String, bool)> {
        let snapshot = self.snapshot_json();
        let resolver = resolver_ids(&snapshot);
        let mask: Vec<bool> = snapshot
            .get("admitted")
            .and_then(Value::as_array)
            .map(|a| a.iter().map(|v| v.as_bool().unwrap_or(true)).collect())
            .unwrap_or_default();
        resolver
            .into_iter()
            .enumerate()
            .map(|(i, id)| (id, mask.get(i).copied().unwrap_or(true)))
            .collect()
    }

    /// Whether the snapshot carries an `admitted` array at all.
    pub fn carries_mask(&self) -> bool {
        self.snapshot_json()
            .get("admitted")
            .is_some_and(Value::is_array)
    }
}

/// The ids of a snapshot's resolver, in index order.
///
/// DT.164a5b, T-D3 (H15 as Cam ruled): model-store's snapshot has no hoisted
/// resolver; its member list is the delivered version's (`StateSnapshot::resolver`),
/// against which `admitted` is positional. 388715b's top-level `resolver` is
/// still read when present.
pub fn resolver_ids(snapshot: &Value) -> Vec<String> {
    let resolver = snapshot
        .get("resolver")
        .or_else(|| snapshot.pointer("/delivered/resolver"))
        .unwrap_or_else(|| stop("snapshot", "a snapshot has a resolver"));
    let list = resolver
        .as_array()
        .or_else(|| resolver.get("ids").and_then(Value::as_array))
        .unwrap_or_else(|| stop("snapshot", format!("a resolver is a list: {resolver}")));
    list.iter()
        .map(|v| {
            v.as_str()
                .unwrap_or_else(|| stop("snapshot", "a resolver entry is a string"))
                .to_owned()
        })
        .collect()
}

/// A snapshot text with its `admitted` array set to `mask` (positionally).
pub fn with_mask(snapshot_text: &str, mask: &[bool]) -> String {
    let mut snapshot: Value = serde_json::from_str(snapshot_text)
        .unwrap_or_else(|e| stop("snapshot", format!("a snapshot is JSON: {e}")));
    snapshot["admitted"] = json!(mask);
    serde_json::to_string(&snapshot).unwrap_or_else(|e| stop("snapshot", e))
}

// -----------------------------------------------------------------------------
// The application's half of step 9: the header hook
// -----------------------------------------------------------------------------

/// What the imported log says about itself, as an application reads it out
/// of its own log type: the header's document id and rules digest, the rules
/// digest recomputed from the descriptor the log retains (the rule of
/// `moirai-semantics/src/digest.rs`), and whether the table rebuilt from that
/// descriptor is the table the log carries. The node compares; this only
/// reads.
pub fn nrec_header(log: &NRec) -> TransferHeader {
    match &log.1 {
        None => TransferHeader {
            document_id: None,
            header_rules_digest: None,
            retained_rules_digest: None,
            table_matches: false,
        },
        Some(header) => TransferHeader {
            document_id: Some(header.document_id.clone()),
            header_rules_digest: unhex(&header.rules_digest)
                .and_then(|b| <[u8; 32]>::try_from(b.as_slice()).ok()),
            retained_rules_digest: rules_digest_hex(&header.descriptor)
                .and_then(|h| unhex(&h))
                .and_then(|b| <[u8; 32]>::try_from(b.as_slice()).ok()),
            table_matches: table_of(&header.descriptor).as_ref() == Some(&header.table),
        },
    }
}

/// The rules digest of the fixture descriptor, as 32 bytes.
pub fn fixture_rules() -> [u8; 32] {
    id_bytes(
        &rules_digest_hex(DESCRIPTOR).unwrap_or_else(|| stop("fixture", "the descriptor parses")),
    )
}

// -----------------------------------------------------------------------------
// Governance fixtures beyond DT.12a's
// -----------------------------------------------------------------------------

fn member_approve(phrase: &str) -> GovOp {
    GovOp::Approve {
        principal: principal(phrase),
        role: Role::Member,
        credential: Credential::Human,
    }
}

/// `Approve(phrase)` by the operator key, straight after the roster, with no
/// invitation (as the roster's own approvals are).
pub fn approve_after_roster(gov: &Gov, phrase: &str) -> SignedGovOp {
    admin_op(member_approve(phrase), &gov.roster_heads)
}

/// A second session with the same operator key and roster, under another
/// genesis: dt-alice's key reused in it (S12).
pub fn second_session(members: &[&str]) -> Gov {
    let admin = key(ADMIN);
    let cert = GenesisCertificate::create(&admin, "detune-f1-second-session", Policy::default());
    let reference = SharedPlane::from_genesis(cert.clone());
    let mut roster = Vec::new();
    for member in members {
        let op = SignedGovOp::sign(
            member_approve(member),
            reference.gref().heads().to_vec(),
            &admin,
        );
        reference
            .apply(op.clone())
            .unwrap_or_else(|e| stop("second session", format!("a roster approval: {e:?}")));
        roster.push(op);
    }
    let roster_heads = reference.gref().heads().to_vec();
    let invite = |phrase: &str| GovOp::Invite {
        invitee: principal(phrase),
        role: Role::Member,
        credential: Credential::Human,
    };
    let invite_jo = SignedGovOp::sign(invite(JO), roster_heads.clone(), &admin);
    let invite_carol = SignedGovOp::sign(invite(CAROL), roster_heads.clone(), &admin);
    let approve_jo = SignedGovOp::sign(member_approve(JO), roster_heads.clone(), &admin);
    let revoke_jo_by_bob = SignedGovOp::sign(
        GovOp::Revoke {
            principal: principal(JO),
        },
        roster_heads.clone(),
        &key(BOB),
    );
    Gov {
        cert,
        roster,
        roster_heads,
        invite_jo,
        approve_jo,
        revoke_jo_by_bob,
        invite_carol,
    }
}

/// A plane's session id, as 32 bytes.
pub fn session_bytes(plane: &SharedPlane) -> [u8; 32] {
    *plane.read().session_id().as_hash().as_bytes()
}

/// A plane's heads, as 32-byte hashes, ascending.
pub fn heads_bytes(plane: &SharedPlane) -> Vec<[u8; 32]> {
    let mut heads: Vec<[u8; 32]> = plane
        .gref()
        .heads()
        .iter()
        .map(|h: &Hash| *h.as_bytes())
        .collect();
    heads.sort_unstable();
    heads
}

// -----------------------------------------------------------------------------
// Nodes
// -----------------------------------------------------------------------------

/// A governed node of `gov`'s session (the roster applied and pinned, its key
/// handed over), hosting `logs` (the first its default), with the header hook
/// installed beside its import function, linked to `links`.
pub fn node(phrase: &'static str, gov: &Gov, logs: &[LogId], links: &[&str]) -> Peer {
    let mut peer = bare_node(phrase, gov, logs, links);
    peer.node.enable_transfer_header(nrec_header);
    peer
}

/// The same node without the header hook.
pub fn bare_node(phrase: &'static str, gov: &Gov, logs: &[LogId], links: &[&str]) -> Peer {
    let (first, rest) = logs
        .split_first()
        .unwrap_or_else(|| stop("node", "a node hosts at least one log"));
    let mut peer = Peer::governed(phrase, gov, first, &[]);
    for log in rest {
        peer.host(log);
    }
    peer.connect(links);
    peer
}

/// An ungoverned node: no plane, no key, no hook.
pub fn ungoverned_node(phrase: &'static str, logs: &[LogId], links: &[&str]) -> Peer {
    let (first, rest) = logs
        .split_first()
        .unwrap_or_else(|| stop("node", "a node hosts at least one log"));
    let mut peer = Peer::ungoverned(phrase, first, &[]);
    for log in rest {
        peer.host(log);
    }
    peer.connect(links);
    peer
}

/// Issue `values` on `log`, one batch each, or stop.
pub fn write_all(peer: &mut Peer, log: &LogId, values: &[i64]) {
    for v in values {
        let result = peer.write(log, &[*v]);
        if !applied(&result) {
            stop(
                "write",
                format!("{} on {}: {}", peer.phrase, lname(log), describe(&result)),
            );
        }
    }
}

/// Open `log` at `peer`: its install operation, which writes the header.
pub fn open_document(peer: &mut Peer, log: &LogId) {
    write_all(peer, log, &[install_value(log)]);
    if peer.log(log).log().1.is_none() {
        stop(
            "open",
            format!("{}'s {} has no header", peer.phrase, lname(log)),
        );
    }
}

/// Hand everything `from` wrote since the last take to each of `to`.
pub fn flood(from: &mut Peer, to: &mut [&mut Peer]) {
    let frames = from.take();
    for peer in to.iter_mut() {
        peer.hand(&from.id.clone(), &frames);
    }
}

/// dt-alice and dt-bob, members of `gov` (whose roster must hold both), each
/// hosting `logs` with the header hook. dt-alice opens every log; then `rounds`
/// rounds in every log: dt-alice writes, dt-bob delivers, dt-bob writes,
/// dt-alice delivers. Values: 100 * (document index + 1) + 10 * round + 1 for
/// dt-alice, + 2 for dt-bob.
pub struct Donors {
    pub alice: Peer,
    pub bob: Peer,
}

pub fn donors(gov: &Gov, logs: &[LogId], rounds: usize) -> Donors {
    let mut alice = node(ALICE, gov, logs, &[]);
    let mut bob = node(BOB, gov, logs, &[]);
    for log in logs {
        open_document(&mut alice, log);
    }
    flood(&mut alice, &mut [&mut bob]);
    for round in 0..rounds {
        for log in logs {
            write_all(&mut alice, log, &[round_value(log, round, 1)]);
        }
        flood(&mut alice, &mut [&mut bob]);
        for log in logs {
            write_all(&mut bob, log, &[round_value(log, round, 2)]);
        }
        flood(&mut bob, &mut [&mut alice]);
    }
    for log in logs {
        if alice.value(log) != bob.value(log) || alice.value(log).is_empty() {
            stop(
                "donors",
                format!(
                    "dt-alice and dt-bob must agree on {}: {:?} and {:?}",
                    lname(log),
                    alice.value(log),
                    bob.value(log)
                ),
            );
        }
    }
    Donors { alice, bob }
}

pub fn round_value(log: &LogId, round: usize, who: i64) -> i64 {
    let doc = documents().iter().position(|d| d == log).unwrap_or(0) as i64;
    100 * (doc + 1) + 10 * round as i64 + who
}

// -----------------------------------------------------------------------------
// Requests and answers
// -----------------------------------------------------------------------------

/// One state request a node wrote.
#[derive(Clone, Debug)]
pub struct Ask {
    pub to: Option<String>,
    pub requester: String,
    pub log: LogId,
    pub nonce: [u8; 32],
    pub line: String,
}

/// The state requests among `sent`, read as text: `id`, `log_id` and a nonce
/// of 64 hex characters (32 bytes); a request without one is a harness error.
pub fn asks_in(sent: &[Sent]) -> Vec<Ask> {
    frames_of(sent, "StateRequest")
        .into_iter()
        .map(|s| {
            let v = s.json();
            let nonce_text = v
                .get("nonce")
                .and_then(Value::as_str)
                .unwrap_or_else(|| stop("ask", format!("a state request without a nonce: {v}")));
            let nonce = unhex(nonce_text)
                .filter(|b| b.len() == 32 && nonce_text.len() == 64)
                .unwrap_or_else(|| {
                    stop("ask", format!("a nonce of 32 bytes in hex: {nonce_text}"))
                });
            Ask {
                to: s.to.clone(),
                requester: v.get("id").and_then(Value::as_str).unwrap_or("").to_owned(),
                log: LogId::parse(v.get("log_id").and_then(Value::as_str).unwrap_or_default())
                    .unwrap_or_else(|e| stop("ask", format!("a request names a log: {e}"))),
                nonce: arr32(&nonce, "a nonce"),
                line: s.line.clone(),
            }
        })
        .collect()
}

/// One pass of the joiner's state-transfer step (the registered seam), and the
/// requests it wrote.
pub fn poll(joiner: &mut Peer) -> Vec<Ask> {
    joiner.take();
    joiner.node.poll_state_transfer();
    asks_in(&joiner.take())
}

/// The single request one poll writes for `log`, or stop.
pub fn poll_one(joiner: &mut Peer, log: &LogId) -> Ask {
    let asks: Vec<Ask> = poll(joiner).into_iter().filter(|a| a.log == *log).collect();
    if asks.len() != 1 {
        stop(
            "poll",
            format!(
                "{} must write exactly one request for {}, wrote {}",
                joiner.phrase,
                lname(log),
                asks.len()
            ),
        );
    }
    asks.into_iter()
        .next()
        .unwrap_or_else(|| stop("poll", "one request"))
}

/// The request the harness makes `joiner` send to `donor` for `log` (the
/// registered seam `request_state_from`).
pub fn ask_from(joiner: &mut Peer, log: &LogId, donor: &str) -> Ask {
    joiner.take();
    joiner.node.request_state_from(&log.net(), &donor.to_owned());
    let asks = asks_in(&joiner.take());
    if asks.len() != 1 {
        stop(
            "ask_from",
            format!("one request to {}, wrote {}", short(donor), asks.len()),
        );
    }
    asks.into_iter()
        .next()
        .unwrap_or_else(|| stop("ask_from", "one request"))
}

/// `donor`'s answer to a state request from `requester` for `log` carrying
/// `nonce`, written as text and handed to the donor's node from `requester`.
pub fn answer(donor: &mut Peer, requester: &str, log: &LogId, nonce: &[u8; 32]) -> Response {
    donor.take();
    donor
        .offer(requester, &nonce_request_line(requester, log, nonce))
        .unwrap_or_else(|e| stop("answer", format!("a state request line decodes: {e}")));
    let sent = donor.take();
    let responses = frames_of(&sent, "StateResponse");
    if responses.len() != 1 {
        stop(
            "answer",
            format!(
                "{} must answer with one StateResponse, wrote {:?}",
                donor.phrase,
                sent.iter().map(Sent::kind).collect::<Vec<_>>()
            ),
        );
    }
    Response::parse(&responses[0].line)
}

/// `donor`'s answer to the request `ask` names.
pub fn answer_ask(donor: &mut Peer, ask: &Ask) -> Response {
    answer(donor, &ask.requester, &ask.log, &ask.nonce)
}

/// The registered seam: the asked donor and the nonce of the request
/// outstanding for `log`.
pub fn outstanding(peer: &Peer, log: &LogId) -> Option<(String, [u8; 32])> {
    peer.node.outstanding_state_request(&log.net())
}

/// The registered seam: refused transfers for `log`, by reason.
pub fn refusals(peer: &Peer, log: &LogId) -> BTreeMap<String, u64> {
    peer.node.transfer_refusals(&log.net())
}

pub fn show_outstanding(o: &Option<(String, [u8; 32])>) -> String {
    match o {
        None => "none".to_owned(),
        Some((donor, nonce)) => format!("{} {}…", short(donor), &hex(nonce)[..12]),
    }
}

// -----------------------------------------------------------------------------
// What a node holds
// -----------------------------------------------------------------------------

pub fn export_text(peer: &Peer, log: &LogId) -> String {
    serde_json::to_string(peer.log(log).log()).unwrap_or_else(|e| stop("export", e))
}

pub fn snapshot_text_of(peer: &Peer, log: &LogId) -> String {
    serde_json::to_string(&peer.log(log).snapshot()).unwrap_or_else(|e| stop("snapshot", e))
}

/// Everything a refused transfer must leave as it was in one log (note 28
/// section 3.3 and 3.7): what the log delivered and its value, its exported
/// log and its snapshot (resolver, clock, stable version, suffix, mask), its
/// stability report's counts, the node-wide member table, and the readiness
/// witness.
pub fn state(peer: &Peer, log: &LogId) -> String {
    let r = peer.log(log);
    let s = r.stability();
    let delivered: Vec<(i64, String, usize)> = peer
        .deliveries(log)
        .iter()
        .map(|d| (d.value, short(&d.origin), d.seq))
        .collect();
    format!(
        "delivered {delivered:?}; value {:?}; export {}; snapshot {}; stability [delivered {}, pending {}, held {}, retained {}, stable_prefix {}]; table {:?}; witness {:?}",
        peer.value(log),
        export_text(peer, log),
        snapshot_text_of(peer, log),
        s.delivered,
        s.pending,
        s.held,
        s.retained,
        s.stable_prefix,
        peer.table(log).iter().map(|id| short(id)).collect::<Vec<_>>(),
        r.issue_witness()
    )
}

/// The delivered frontier of `peer`'s `log` by principal key, zero entries
/// omitted: the highest sequence each origin has delivered there, read from
/// the log's own recording.
pub fn delivered_frontier(peer: &Peer, log: &LogId) -> Vec<([u8; 32], u64)> {
    let mut highest: BTreeMap<[u8; 32], u64> = BTreeMap::new();
    for d in peer.deliveries(log) {
        let entry = highest.entry(id_bytes(&d.origin)).or_insert(0);
        *entry = (*entry).max(d.seq as u64);
    }
    highest.into_iter().filter(|(_, n)| *n != 0).collect()
}

// -----------------------------------------------------------------------------
// Judging one frame at a joiner
// -----------------------------------------------------------------------------

fn added(before: &BTreeMap<String, u64>, after: &BTreeMap<String, u64>) -> BTreeMap<String, u64> {
    after
        .iter()
        .filter_map(|(k, v)| {
            let was = before.get(k).copied().unwrap_or(0);
            (*v != was).then(|| (k.clone(), v.saturating_sub(was)))
        })
        .collect()
}

/// Hand `line` to `joiner` from `from` and judge it a refusal (note 28
/// section 3.6 and 3.7): `<id>-code`, exactly one refusal counted, under
/// `code` (reported, not judged, when `code` is `None`); `<id>-unchanged`,
/// the log as it was; `<id>-outstanding`, the outstanding request as it was;
/// `<id>-waits`, no frame written in that call other than a governance fetch:
/// the retry timer, not the refusal, sends the next request, and a refusal
/// does not fall back to a delta sync (note 28 section 3.6; whether a joiner
/// fetches governance after `donor_not_admitted` or `mask_disagrees` is left
/// open by section 3.9, so a `GovernanceRequest` is allowed, and listed).
pub fn expect_refusal(
    c: &mut Case,
    id: &str,
    joiner: &mut Peer,
    log: &LogId,
    from: &str,
    line: &str,
    code: Option<&str>,
) {
    let before = state(joiner, log);
    let counts_before = refusals(joiner, log);
    let outstanding_before = outstanding(joiner, log);
    joiner.take();
    joiner
        .offer(from, line)
        .unwrap_or_else(|e| stop(id, format!("the response line decodes as a frame: {e}")));
    let sent = joiner.take();
    let counts_after = refusals(joiner, log);
    let delta = added(&counts_before, &counts_after);
    match code {
        Some(code) => {
            let want: BTreeMap<String, u64> = BTreeMap::from([(code.to_owned(), 1)]);
            c.check(
                &format!("{id}-code"),
                delta == want,
                format!("refusals counted by this frame: {delta:?} (want {{{code}: 1}})"),
            );
        }
        None => {
            c.check(
                &format!("{id}-code"),
                delta.values().sum::<u64>() == 1,
                format!("refusals counted by this frame: {delta:?} (one, reason reported)"),
            );
        }
    }
    let after = state(joiner, log);
    c.check(
        &format!("{id}-unchanged"),
        after == before,
        if after == before {
            "the log, its snapshot, the member table and the witness are as before".to_owned()
        } else {
            format!("before: {before}\n    after: {after}")
        },
    );
    let outstanding_after = outstanding(joiner, log);
    c.check(
        &format!("{id}-outstanding"),
        outstanding_after == outstanding_before,
        format!(
            "outstanding request {} before, {} after",
            show_outstanding(&outstanding_before),
            show_outstanding(&outstanding_after)
        ),
    );
    c.check(
        &format!("{id}-waits"),
        sent.iter().all(|s| s.kind() == "GovernanceRequest"),
        format!(
            "frames written in that call: {:?}",
            sent.iter().map(Sent::kind).collect::<Vec<_>>()
        ),
    );
}

/// Hand `line` to `joiner` from `from` and judge it adopted:
/// `<id>-adopted`, the joiner's log reads what `donor`'s reads and carries
/// the header the frame carried (the exported log's tags embed the member
/// list as it stood at export, so the exported text itself is not compared);
/// `<id>-consumed`, on a governed joiner, no request outstanding;
/// `<id>-clean`, no refusal counted. Returns the frames the joiner wrote in
/// that call.
pub fn expect_adoption(
    c: &mut Case,
    id: &str,
    joiner: &mut Peer,
    log: &LogId,
    from: &str,
    line: &str,
    donor: &Peer,
) -> Vec<Sent> {
    let carried = Response::parse(line).log_json()["header"].clone();
    let counts_before = refusals(joiner, log);
    joiner.take();
    joiner
        .offer(from, line)
        .unwrap_or_else(|e| stop(id, format!("the response line decodes as a frame: {e}")));
    let sent = joiner.take();
    let (mine, theirs) = (joiner.value(log), donor.value(log));
    let header = serde_json::to_value(&joiner.log(log).log().1).unwrap_or(Value::Null);
    c.check(
        &format!("{id}-adopted"),
        !mine.is_empty() && mine == theirs && header == carried,
        format!(
            "{}'s {} {mine:?} against {}'s {theirs:?}; the header the frame carried: {}",
            joiner.phrase,
            lname(log),
            donor.phrase,
            if header == carried {
                "installed".to_owned()
            } else {
                format!("not installed (carried {carried}, installed {header})")
            }
        ),
    );
    if joiner.plane.is_some() {
        let o = outstanding(joiner, log);
        c.check(
            &format!("{id}-consumed"),
            o.is_none(),
            format!(
                "outstanding request after adoption: {}",
                show_outstanding(&o)
            ),
        );
    }
    let delta = added(&counts_before, &refusals(joiner, log));
    c.check(
        &format!("{id}-clean"),
        delta.is_empty(),
        format!("refusals counted by this frame: {delta:?}"),
    );
    sent
}

/// The sync requests `sent` addresses to `to` for `log`.
pub fn syncs_to(sent: &[Sent], to: &str, log: &LogId) -> usize {
    frames_of(sent, "SyncRequest")
        .into_iter()
        .filter(|s| {
            s.to.as_deref() == Some(to)
                && s.json().pointer("/since/log_id").and_then(Value::as_str) == Some(log.as_str())
        })
        .count()
}

/// Stop unless `response` carries a statement that reads and a signature by
/// `signer` that verifies over it: the case needs a validly signed response.
pub fn signed_by(response: &Response, signer: &str, ctx: &str) -> Statement {
    let bytes = response
        .statement_bytes()
        .unwrap_or_else(|| stop(ctx, format!("{signer}'s response carries a statement")));
    let signature = response
        .signature()
        .unwrap_or_else(|| stop(ctx, format!("{signer}'s response carries a signature")));
    if !verifies(signer, &bytes, &signature) {
        stop(
            ctx,
            format!("{signer}'s signature verifies over the statement"),
        );
    }
    Statement::decode(&bytes).unwrap_or_else(|e| stop(ctx, format!("the statement reads: {e}")))
}

/// The exported log with its newest register value changed: dt-alice's last
/// write (the largest value) becomes 999. A change to the model, not to the
/// bytes alone.
pub fn changed_log(a: &Response) -> Vec<u8> {
    let mut log = a.log_json();
    let newest = largest(&log["log"]).unwrap_or_else(|| stop("forge", "the log holds a value"));
    let n = replace_number(&mut log["log"], newest, 999);
    if n == 0 {
        stop("forge", "the newest value is replaced");
    }
    serde_json::to_vec(&log).unwrap_or_else(|e| stop("forge", e))
}

pub fn largest(v: &Value) -> Option<i64> {
    match v {
        Value::Number(n) => n.as_i64().filter(|x| *x > 100),
        Value::Array(items) => items.iter().filter_map(largest).max(),
        Value::Object(o) => o.values().filter_map(largest).max(),
        _ => None,
    }
}

pub fn replace_number(v: &mut Value, from: i64, to: i64) -> usize {
    match v {
        Value::Number(n) if n.as_i64() == Some(from) => {
            *v = Value::from(to);
            1
        }
        Value::Array(items) => items.iter_mut().map(|i| replace_number(i, from, to)).sum(),
        Value::Object(o) => o.values_mut().map(|i| replace_number(i, from, to)).sum(),
        _ => 0,
    }
}

// -----------------------------------------------------------------------------
// For DT.13's amended transfer clauses (P-DT20)
// -----------------------------------------------------------------------------

/// `peer` with the header hook installed beside its import function.
pub fn hooked(mut peer: Peer) -> Peer {
    peer.node.enable_transfer_header(nrec_header);
    peer
}

/// `donor`'s answer to `joiner`'s own request for `log`: the request
/// outstanding at the joiner, or the one a poll then writes, which must be
/// addressed to `donor`. A transfer a governed joiner adopts answers a
/// request it issued (note 28 section 3.3).
pub fn join_line(joiner: &mut Peer, donor: &mut Peer, log: &LogId) -> Option<String> {
    if outstanding(joiner, log).is_none() {
        poll(joiner);
    }
    let (to, nonce) = outstanding(joiner, log).unwrap_or_else(|| {
        stop(
            "join",
            format!(
                "{} has a request outstanding for {}",
                joiner.phrase,
                lname(log)
            ),
        )
    });
    if to != donor.id {
        stop(
            "join",
            format!(
                "{}'s request for {} is addressed to {}",
                joiner.phrase,
                lname(log),
                short(&to)
            ),
        );
    }
    let requester = joiner.id.clone();
    Some(answer(donor, &requester, log, &nonce).line())
}
