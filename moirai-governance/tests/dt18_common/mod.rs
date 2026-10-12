//! DT.18 oracle harness: destination-bound model signatures on the Detune JSON
//! CRDT component (vault `spec/items/DT.18.md`; note 28 section 2, revision 3).
//!
//! Oracle code, written by the validator before any implementation. It reuses
//! DT.12a's harness unchanged (`tests/dt12a_common/mod.rs`, included by path):
//! a node is one `PlaneHost` plus one node-wide `SharedInterner`, every hosted
//! log is a `Replica<Rec, Tcsb<Reg>>` bootstrapped with the node's own id
//! alone, with the plane's oracle and a `ModelSigner`, and the reference value
//! is computed from the issued ledger with no stabilization.
//!
//! What this file adds is the oracle's own ground truth for the signing
//! domain, independent of `moirai-governance/src/model.rs`: an encoder of the
//! v2 and v1 model preimages written from note 28 section 2.2 field by field
//! (the same self-delimiting form `dt18_vector.py` computes in Python), SHA-256
//! over it, and Ed25519 verification of a writer's signature over it. The only
//! thing it takes from the implementation is the curve arithmetic
//! (`PublicKey::verify`, `ReplicaKeypair::sign`), which is not under test.
//!
//! A setup step that fails is a harness error (`DT.18 HARNESS ERROR`, or
//! `DT.12a HARNESS ERROR` from the included harness), never a counted check.

#![allow(dead_code)]

#[path = "../dt12a_common/mod.rs"]
mod base;
pub use base::*;

use std::{collections::BTreeMap, fmt::Display};

use moirai_governance::{
    ModelSigner, PublicKey,
    key::{ReplicaKeypair, Signature},
};
use moirai_protocol::{
    broadcast::message::EventMessage,
    event::Event,
    governance::{
        hash::Hash,
        signature::{Attestation, Authorship, EventAuthenticator, EventSignature},
    },
    log_id::LogId,
};
use serde::Serialize;
use sha2::{Digest as _, Sha256};

// -----------------------------------------------------------------------------
// Harness errors and checks, with DT.18's prefix
// -----------------------------------------------------------------------------

/// Stop the test: the scenario did not set up what it says it sets up. Never a
/// counted check.
pub fn harness_error(context: &str, detail: impl Display) -> ! {
    panic!("DT.18 HARNESS ERROR {context}: {detail}")
}

/// The checks of one case. Every check prints one line
/// `DT.18 CHECK <case> <id> PASS|FAIL <detail>`; `finish` prints the case
/// verdict and fails the test if any check failed.
pub struct Checks {
    case: String,
    failed: Vec<String>,
    passed: usize,
}

impl Checks {
    pub fn new(case: &str) -> Self {
        println!("DT.18 CASE {case}: begin");
        Self {
            case: case.to_owned(),
            failed: Vec::new(),
            passed: 0,
        }
    }

    pub fn check(&mut self, id: &str, ok: bool, detail: impl Display) -> bool {
        if ok {
            self.passed += 1;
            println!("DT.18 CHECK {} {id} PASS {detail}", self.case);
        } else {
            self.failed.push(id.to_owned());
            println!("DT.18 CHECK {} {id} FAIL {detail}", self.case);
        }
        ok
    }

    /// A line for the record that is not a pass or fail criterion.
    pub fn report(&self, id: &str, detail: impl Display) {
        println!("DT.18 REPORT {} {id} {detail}", self.case);
    }

    pub fn verdict(&self) -> bool {
        if self.failed.is_empty() {
            println!("DT.18 CASE {}: PASS ({} checks)", self.case, self.passed);
            true
        } else {
            println!(
                "DT.18 CASE {}: FAIL ({} of {} checks failed: {})",
                self.case,
                self.failed.len(),
                self.failed.len() + self.passed,
                self.failed.join(" ")
            );
            false
        }
    }

    pub fn finish(self) {
        if !self.verdict() {
            panic!("DT.18 case {} failed: {}", self.case, self.failed.join(" "));
        }
    }
}

// -----------------------------------------------------------------------------
// The oracle's own preimage encoder (note 28 section 2.2)
// -----------------------------------------------------------------------------

/// Field 0 of the destination-bound preimage: sixteen raw bytes.
pub const MODEL_V2_DOMAIN: &[u8; 16] = b"moirai/model/v2\0";
/// The old model domain, which no replica on the component branch may accept.
pub const MODEL_V1_DOMAIN: &[u8; 16] = b"moirai/model/v1\0";
/// Field 1: the encoding byte, `1` in both builds.
pub const MODEL_V2_ENCODING: u8 = 1;
/// The encoding byte the crypto build wrote after the v1 domain
/// (`ENCODING_VERSION` at `eab1c73`, crypto).
pub const MODEL_V1_ENCODING_CRYPTO: u8 = 1;
/// DT.20's transfer-statement domain (note 28 section 3.4,
/// `dt28_vectors.py`): a signed object that is not a model operation.
pub const TRANSFER_DOMAIN: &[u8] = b"moirai/state-transfer/v1\0";

/// A self-delimiting writer: big-endian integers, u32 length prefixes, fixed
/// 32-byte hashes (`moirai-governance/src/encoding.rs` as note 28 section 2.2
/// describes it).
struct Pre(Vec<u8>);

impl Pre {
    fn new(domain: &[u8], encoding: u8) -> Self {
        let mut out = domain.to_vec();
        out.push(encoding);
        Self(out)
    }

    fn u32(&mut self, n: usize) {
        let n = u32::try_from(n).unwrap_or_else(|_| harness_error("encoder", "a length over u32"));
        self.0.extend_from_slice(&n.to_be_bytes());
    }

    fn u64(&mut self, n: u64) {
        self.0.extend_from_slice(&n.to_be_bytes());
    }

    fn bytes(&mut self, b: &[u8]) {
        self.u32(b.len());
        self.0.extend_from_slice(b);
    }

    fn str(&mut self, s: &str) {
        self.bytes(s.as_bytes());
    }

    fn hashes(&mut self, hashes: &[[u8; 32]]) {
        self.u32(hashes.len());
        for h in hashes {
            self.0.extend_from_slice(h);
        }
    }
}

/// Fields 3 to 9 of a model preimage, read off an event by the oracle.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fields {
    pub origin: String,
    pub seq: u64,
    pub lamport: u64,
    /// By principal id, zero entries omitted (a `BTreeMap` iterates sorted).
    pub version: BTreeMap<String, u64>,
    /// Gref heads, sorted ascending.
    pub gref: Vec<[u8; 32]>,
    /// Predecessors, sorted and deduplicated.
    pub predecessors: Vec<[u8; 32]>,
    /// `serde_json::to_vec` of the operation.
    pub op: Vec<u8>,
}

fn canonical_hashes(hashes: &[Hash]) -> Vec<[u8; 32]> {
    let mut out: Vec<[u8; 32]> = hashes.iter().map(|h| *h.as_bytes()).collect();
    out.sort_unstable();
    out.dedup();
    out
}

/// The fields of `event` as its own resolver names them.
pub fn fields_of<O: Serialize>(event: &Event<O>) -> Fields {
    let origin = event
        .id()
        .resolver()
        .resolve(event.id().idx())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| harness_error("encoder", "an event whose origin does not resolve"));
    let op = serde_json::to_vec(event.op())
        .unwrap_or_else(|e| harness_error("encoder", format!("an operation encodes: {e}")));
    Fields {
        origin,
        seq: event.id().seq() as u64,
        lamport: event.lamport().val() as u64,
        version: by_ids(event.version())
            .into_iter()
            .map(|(id, seq)| (id, seq as u64))
            .collect(),
        gref: canonical_hashes(event.gref().heads()),
        predecessors: canonical_hashes(event.predecessors()),
        op,
    }
}

fn write_fields(out: &mut Pre, f: &Fields) {
    out.str(&f.origin);
    out.u64(f.seq);
    out.u64(f.lamport);
    let entries: Vec<(&String, &u64)> = f.version.iter().filter(|(_, s)| **s > 0).collect();
    out.u32(entries.len());
    for (id, seq) in entries {
        out.str(id);
        out.u64(*seq);
    }
    out.hashes(&f.gref);
    out.hashes(&f.predecessors);
    out.bytes(&f.op);
}

/// The destination-bound preimage of note 28 section 2.2, with `log` as
/// field 2.
pub fn v2_preimage(log: &str, f: &Fields) -> Vec<u8> {
    let mut out = Pre::new(MODEL_V2_DOMAIN, MODEL_V2_ENCODING);
    out.str(log);
    write_fields(&mut out, f);
    out.0
}

/// The old preimage: `moirai/model/v1\0`, the crypto build's encoding byte,
/// no log id.
pub fn v1_preimage(f: &Fields) -> Vec<u8> {
    let mut out = Pre::new(MODEL_V1_DOMAIN, MODEL_V1_ENCODING_CRYPTO);
    write_fields(&mut out, f);
    out.0
}

pub fn sha256(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

/// The oracle's name for `event` as an operation of the log `log`.
pub fn v2_name<O: Serialize>(log: &LogId, event: &Event<O>) -> Hash {
    Hash::from_bytes(sha256(&v2_preimage(log.as_str(), &fields_of(event))))
}

/// Whether `event`'s signature, by the key it names, verifies over the
/// oracle's v2 preimage with `log` as field 2, and that key spells the origin.
pub fn v2_verifies<O: Serialize>(log: &LogId, event: &Event<O>) -> bool {
    let Some(signature) = event.signature() else {
        return false;
    };
    let Ok(author) = PublicKey::from_bytes(signature.author(), "DT.18 oracle") else {
        return false;
    };
    let f = fields_of(event);
    author.display_id() == f.origin
        && author.verify(
            &v2_preimage(log.as_str(), &f),
            &Signature::from_bytes(signature.bytes()),
        )
}

/// `phrase`'s signature over `bytes`, as an event signature envelope.
pub fn envelope(phrase: &str, bytes: &[u8]) -> EventSignature {
    let key: ReplicaKeypair = key(phrase);
    EventSignature::from_parts(*key.public().as_bytes(), key.sign(bytes).to_bytes())
}

/// `phrase`'s signature over `event`'s v1 preimage: the old domain.
pub fn v1_envelope<O: Serialize>(phrase: &str, event: &Event<O>) -> EventSignature {
    envelope(phrase, &v1_preimage(&fields_of(event)))
}

/// An event signature envelope as the wire spells it (a JSON value).
pub fn envelope_json(signature: &EventSignature) -> serde_json::Value {
    serde_json::to_value(signature)
        .unwrap_or_else(|e| harness_error("wire", format!("a signature encodes: {e}")))
}

/// What the implementation's verifier establishes about `message`'s event as
/// an operation of `log`: the receiver's own computation, asked directly.
pub fn attest_as(log: &LogId, message: &EventMessage<Reg>) -> Attestation {
    EventAuthenticator::<Reg>::attest_for(&ModelSigner::verifier(), log, message.event())
}

pub fn authorship_as(log: &LogId, message: &EventMessage<Reg>) -> Authorship {
    attest_as(log, message).authorship
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

pub fn unhex(text: &str) -> Vec<u8> {
    if text.len() % 2 != 0 {
        harness_error("hex", "an odd number of hex digits");
    }
    (0..text.len())
        .step_by(2)
        .map(|i| {
            u8::from_str_radix(&text[i..i + 2], 16)
                .unwrap_or_else(|e| harness_error("hex", format!("not hex: {e}")))
        })
        .collect()
}

pub fn short_hash(h: &Hash) -> String {
    hex(&h.as_bytes()[..6])
}
