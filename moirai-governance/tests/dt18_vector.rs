//! DT.18 oracle, P1's exact-bytes vector (vault `spec/items/DT.18.md`; note 28
//! section 2.2, revision 3). Crypto build only.
//!
//! The vector is note 28's: seed phrase `dt18-vector`, log id
//! `11111111111111111111111111111111_f1`, sequence 1, Lamport 1, version
//! {origin: 1}, empty gref, no predecessors, one F1 `Enable` operation (dt-bob's
//! explicit Enable at `/records/q2/approved`, as the JSON editor addresses it
//! and `model_node` carries it). The pinned bytes below were computed by
//! `dt18_vector.py` (vault `results/validation/DT.18/inputs/`), in Python,
//! independently of this workspace's encoder; the operation bytes were
//! checked equal to `serde_json::to_vec` of the `moirai-interp` `ModelOp` the
//! same path builds. This file first checks that the oracle's own Rust encoder
//! (`dt18_common`) reproduces the Python bytes (a premise: a mismatch is a
//! harness error), then asks the implementation for the same three answers.
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-governance --test dt18_vector -- --test-threads=1 --show-output
//! ```

#![cfg(feature = "crypto")]

#[path = "dt18_common/mod.rs"]
mod dt18_common;

use std::convert::Infallible;

use dt18_common::*;
use moirai_governance::{ModelSigner, Namer};
use moirai_protocol::broadcast::tcsb::Tcsb;
use moirai_protocol::{
    broadcast::internalizer::Interner,
    clock::version_vector::Version,
    crdt::replicated_data_type::{ReplicatedDataType, UsesUnstableService},
    event::{Event, id::EventId, lamport::Lamport},
    governance::{
        gref::Gref,
        hash::Hash,
        signature::{Authorship, EventAuthenticator, EventSignature},
    },
    log_id::LogId,
    replica::{IsReplica, Replica},
    state::{po_log::VecLog, unstable_state::IsUnstableCore},
};
use serde::{Deserialize, Serialize};

const PHRASE: &str = "dt18-vector";
const LOG: &str = "11111111111111111111111111111111_f1";
const OTHER_LOGS: [(&str, &str); 2] = [
    (
        "11111111111111111111111111111111_f2",
        "cad5b87295e3625541dc4e59831efaee7cbb21e2bade1605afe14d3a184fc67e",
    ),
    (
        "11111111111111111111111111111111",
        "ca000643dd62812683ea9b98462a257340a42d6cd34637c7863850ea1118375a",
    ),
];
const OP_BYTES: &str = concat!(
    r#"{"Instance":{"Variant":[5,{"Field":[0,{"Map":{"Update":{"key":{"Str":"records"},"#,
    r#""op":{"Variant":[5,{"Field":[0,{"Map":{"Update":{"key":{"Str":"q2"},"#,
    r#""op":{"Variant":[5,{"Field":[0,{"Map":{"Update":{"key":{"Str":"approved"},"#,
    r#""op":{"Variant":[1,{"Field":[0,{"Leaf":"Enable"}]}]}}}}]}]}}}}]}]}}}}]}]}}"#
);
const PUBLIC_KEY: &str = "40a4ed60ffd154bbf3ef7ba075161df417715d836f122dc8816ba51080d278ba";
const V2_PREIMAGE: &str = concat!(
    "6d6f697261692f6d6f64656c2f7632000100000023313131313131313131313131313131",
    "31313131313131313131313131313131315f663100000040343061346564363066666431",
    "353462626633656637626130373531363164663431373731356438333666313232646338",
    "383136626135313038306432373862610000000000000001000000000000000100000001",
    "000000403430613465643630666664313534626266336566376261303735313631646634",
    "313737313564383336663132326463383831366261353130383064323738626100000000",
    "000000010000000000000000000001287b22496e7374616e6365223a7b2256617269616e",
    "74223a5b352c7b224669656c64223a5b302c7b224d6170223a7b22557064617465223a7b",
    "226b6579223a7b22537472223a227265636f726473227d2c226f70223a7b225661726961",
    "6e74223a5b352c7b224669656c64223a5b302c7b224d6170223a7b22557064617465223a",
    "7b226b6579223a7b22537472223a227132227d2c226f70223a7b2256617269616e74223a",
    "5b352c7b224669656c64223a5b302c7b224d6170223a7b22557064617465223a7b226b65",
    "79223a7b22537472223a22617070726f766564227d2c226f70223a7b2256617269616e74",
    "223a5b312c7b224669656c64223a5b302c7b224c656166223a22456e61626c65227d5d7d",
    "5d7d7d7d7d5d7d5d7d7d7d7d5d7d5d7d7d7d7d5d7d5d7d7d",
);
const V2_DIGEST: &str = "be3318a49a912ab1bf5a9ed2eedc6b42c2151d46146e8a469112af5a55bf0a65";
const V2_SIGNATURE: &str = concat!(
    "74226a4bf8c35edbaef1903539eea11e2bd16f503de8b4710e592fd88ae6fd37",
    "6c128471a60a09d5aeba623ed8983d7e9dc604e1945969c625beb713c7425905"
);
const V1_DIGEST: &str = "4c6641874e4f44d5bc409f845a43be29a356a090212828eddadd026d4d8b7450";
const V1_SIGNATURE: &str = concat!(
    "51bf195918cfb7c890d320e0429daef4cc02d8d31774695d1e394b4501ce0506",
    "6c0bf160d282eb9dd4eaea265492c173f30d648348a8e0fab00223a3105ab40a"
);

/// The operation, carried as the exact JSON a `model_node` op serializes to:
/// transparent, so `serde_json::to_vec` writes `OP_BYTES` back verbatim (a
/// premise, checked).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
struct Raw(serde_json::Value);

impl ReplicatedDataType for Raw {
    type StableState = Vec<Raw>;
    type Rejection = Infallible;
}

impl<U> UsesUnstableService<U> for Raw where U: IsUnstableCore<Self> {}

fn op() -> Raw {
    let value: serde_json::Value = serde_json::from_str(OP_BYTES)
        .unwrap_or_else(|e| harness_error("vector", format!("the operation is JSON: {e}")));
    let raw = Raw(value);
    let back = serde_json::to_vec(&raw)
        .unwrap_or_else(|e| harness_error("vector", format!("the operation encodes: {e}")));
    if back != OP_BYTES.as_bytes() {
        harness_error(
            "vector",
            "the operation must serialize back to exactly the vector's bytes",
        );
    }
    raw
}

fn log() -> LogId {
    LogId::parse(LOG).unwrap_or_else(|e| harness_error("vector", format!("the log id: {e:?}")))
}

/// The vector's event, unsigned: origin the phrase key's display id, sequence
/// 1, Lamport 1, version {origin: 1}, empty gref, no predecessors.
fn vector_event() -> Event<Raw> {
    let origin = key(PHRASE).public().display_id();
    let mut interner = Interner::new();
    let (idx, _) = interner.intern(&origin);
    let resolver = interner.resolver().clone();
    let mut version = Version::new(idx, resolver.clone());
    version.set_by_idx(idx, 1);
    Event::governed(
        EventId::new(idx, 1, resolver),
        Lamport::new(1),
        op(),
        version,
        Gref::empty(),
        Vec::new(),
    )
}

fn signature_hex(signature: &Option<EventSignature>) -> String {
    signature.map_or_else(|| "none".to_owned(), |s| hex(s.bytes()))
}

fn digest_hex(digest: &Option<Hash>) -> String {
    digest.map_or_else(|| "none".to_owned(), |d| hex(d.as_bytes()))
}

#[test]
fn dt18_p1_exact_bytes_vector() {
    let mut c = Checks::new("p1-vector");
    let event = vector_event();
    let keypair = key(PHRASE);

    // Premises: the oracle's own encoder and the phrase key reproduce the
    // Python vector byte for byte.
    if hex(keypair.public().as_bytes()) != PUBLIC_KEY {
        harness_error(
            "vector",
            "the phrase key's public half differs from the vector's",
        );
    }
    let fields = fields_of(&event);
    let pre = v2_preimage(LOG, &fields);
    if hex(&pre) != V2_PREIMAGE {
        harness_error(
            "vector",
            format!(
                "the oracle's v2 encoder differs from dt18_vector.py: {}",
                hex(&pre)
            ),
        );
    }
    if hex(&sha256(&pre)) != V2_DIGEST || hex(&keypair.sign(&pre).to_bytes()) != V2_SIGNATURE {
        harness_error(
            "vector",
            "the oracle's digest or signature differs from dt18_vector.py",
        );
    }
    let pre1 = v1_preimage(&fields);
    if hex(&sha256(&pre1)) != V1_DIGEST || hex(&keypair.sign(&pre1).to_bytes()) != V1_SIGNATURE {
        harness_error("vector", "the oracle's v1 bytes differ from dt18_vector.py");
    }
    for (other, digest) in OTHER_LOGS {
        if hex(&sha256(&v2_preimage(other, &fields))) != digest {
            harness_error("vector", format!("the digest under {other} differs"));
        }
    }
    c.report(
        "VEC-premise",
        format!(
            "the oracle's encoder reproduces dt18_vector.py: preimage {} bytes, digest {V2_DIGEST}",
            pre.len()
        ),
    );

    let signer = ModelSigner::new(keypair.clone());
    let log = log();

    // VEC-1: the implementation signs the vector's bytes.
    let signature = EventAuthenticator::<Raw>::sign_for(&signer, &log, &event);
    c.check(
        "VEC-1-sign",
        signature.is_some_and(|s| hex(s.author()) == PUBLIC_KEY && hex(s.bytes()) == V2_SIGNATURE),
        format!("sign_for: {}", signature_hex(&signature)),
    );

    // VEC-2: the implementation names the operation by the vector's digest.
    let digest = EventAuthenticator::<Raw>::digest_for(&signer, &log, &event);
    c.check(
        "VEC-2-digest",
        digest.is_some_and(|d| hex(d.as_bytes()) == V2_DIGEST),
        format!("digest_for: {}", digest_hex(&digest)),
    );

    // VEC-3: a verifier with no key proves the vector's signature for this log
    // and names it by the vector's digest.
    let pinned = EventSignature::from_parts(
        unhex(PUBLIC_KEY)
            .try_into()
            .unwrap_or_else(|_| harness_error("vector", "key width")),
        unhex(V2_SIGNATURE)
            .try_into()
            .unwrap_or_else(|_| harness_error("vector", "signature width")),
    );
    let signed = event.clone().with_signature(Some(pinned));
    let verifier = ModelSigner::verifier();
    let at_log = EventAuthenticator::<Raw>::attest_for(&verifier, &log, &signed);
    c.check(
        "VEC-3-attest",
        at_log.authorship == Authorship::Proven
            && at_log
                .digest
                .is_some_and(|d| hex(d.as_bytes()) == V2_DIGEST),
        format!(
            "attest_for under {LOG}: {:?}, digest {}",
            at_log.authorship,
            digest_hex(&at_log.digest)
        ),
    );

    // VEC-4: the same signed event as an operation of another log is refuted,
    // and is named differently there.
    for (other, digest) in OTHER_LOGS {
        let other_log = LogId::parse(other)
            .unwrap_or_else(|e| harness_error("vector", format!("a log id: {e:?}")));
        let there = EventAuthenticator::<Raw>::attest_for(&verifier, &other_log, &signed);
        c.check(
            &format!(
                "VEC-4-other-log-{}",
                if other.contains('_') { "named" } else { "bare" }
            ),
            there.authorship == Authorship::Refuted
                && there.digest.is_some_and(|d| hex(d.as_bytes()) == digest),
            format!(
                "attest_for under {other}: {:?}, digest {} (expected {digest})",
                there.authorship,
                digest_hex(&there.digest)
            ),
        );
    }

    // VEC-5: the same operation signed by the same key under the old domain
    // is refuted for this log (no downgrade).
    let old = event
        .clone()
        .with_signature(Some(EventSignature::from_parts(
            *keypair.public().as_bytes(),
            unhex(V1_SIGNATURE)
                .try_into()
                .unwrap_or_else(|_| harness_error("vector", "signature width")),
        )));
    let v1_at_log = EventAuthenticator::<Raw>::attest_for(&verifier, &log, &old);
    let v1_batch = EventAuthenticator::<Raw>::attest_batch_for(
        &verifier,
        &log,
        &[old.clone(), signed.clone()],
    );
    c.check(
        "VEC-5-v1",
        v1_at_log.authorship == Authorship::Refuted
            && v1_batch.iter().map(|a| a.authorship).collect::<Vec<_>>()
                == [Authorship::Refuted, Authorship::Proven],
        format!(
            "the v1-signed copy under {LOG}: {:?}; in a frame beside the v2 copy: {:?}",
            v1_at_log.authorship,
            v1_batch.iter().map(|a| a.authorship).collect::<Vec<_>>()
        ),
    );

    // VEC-6: a replica hosting the vector's log, holding the phrase key,
    // issues the vector's event and signs and names it with the vector's
    // bytes: the local-issue row of note 28 section 2.3.
    let origin = keypair.public().display_id();
    let mut replica =
        <Replica<VecLog<Raw>, Tcsb<Raw>> as IsReplica<VecLog<Raw>>>::bootstrap_with_log_id(
            origin.clone(),
            &[origin.as_str()],
            log.clone(),
        );
    replica.set_authenticator(Box::new(ModelSigner::new(keypair.clone())));
    match replica.send_in_context(op(), Gref::empty(), Vec::new()) {
        Ok(message) => {
            let issued = message.event();
            let same_fields = fields_of(issued) == fields;
            c.check(
                "VEC-6-issue",
                same_fields
                    && issued
                        .signature()
                        .is_some_and(|s| hex(s.bytes()) == V2_SIGNATURE)
                    && issued
                        .digest()
                        .is_some_and(|d| hex(d.as_bytes()) == V2_DIGEST),
                format!(
                    "issued fields equal the vector's: {same_fields}; signature {}; digest {}",
                    signature_hex(&issued.signature().copied()),
                    digest_hex(&issued.digest())
                ),
            );
        }
        Err(e) => {
            c.check(
                "VEC-6-issue",
                false,
                format!("the issue was refused: {e:?}"),
            );
        }
    }

    // Printed, not judged: what the lite `Namer` names the vector's event
    // (note 28 section 2.7 leaves the lite domain open).
    let lite = EventAuthenticator::<Raw>::digest_for(&Namer, &log, &event);
    c.report(
        "VEC-lite-namer",
        format!("Namer digest_for: {}", digest_hex(&lite)),
    );
    c.finish();
}
