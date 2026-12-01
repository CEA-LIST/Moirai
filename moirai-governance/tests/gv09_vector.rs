//! GV.09 vector check (vault spec/items/GV.09.md, decision 4 of the DT.167 review): a model
//! operation is signed and named over the log-bound v2 preimage of the Detune line (D 3699283, note
//! 28 section 2.2), byte for byte. The constants are DT.18's (D moirai-governance/tests/dt18_vector.rs
//! at d300ea1, computed by dt18_vector.py in Python, independently of either workspace): seed phrase
//! `dt18-vector`, log `11111111111111111111111111111111_f1`, sequence 1, Lamport 1, version
//! {origin: 1}, empty gref, no predecessors, one F1 `Enable` operation.
//!
//! The entry points the spec fixes: `EventAuthenticator::{sign_for, digest_for, attest_for}`, each
//! taking the receiving log's id as `&str`, on `ModelSigner` (signed) and `Namer` (lite names).
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-governance --test gv09_vector -- --test-threads=1 --nocapture
//! ```
//!
//! Built only with the crate's `signing` feature (its default): the `--no-default-features` lite
//! library has no signer, and GV.08's governance_lib check builds that one.
#![cfg(feature = "signing")]

use moirai_governance::seam::{
    gref::Gref,
    hash::Hash,
    signature::{Authorship, Envelope, EventAuthenticator, EventSignature},
};
use moirai_governance::{ModelSigner, Namer, ReplicaKeypair};
use moirai_protocol::{
    broadcast::internalizer::Interner,
    clock::version_vector::Version,
    event::{id::EventId, lamport::Lamport},
    replica::ReplicaId,
};
use serde_json::Value;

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
const V2_DIGEST: &str = "be3318a49a912ab1bf5a9ed2eedc6b42c2151d46146e8a469112af5a55bf0a65";
const V2_SIGNATURE: &str = concat!(
    "74226a4bf8c35edbaef1903539eea11e2bd16f503de8b4710e592fd88ae6fd37",
    "6c128471a60a09d5aeba623ed8983d7e9dc604e1945969c625beb713c7425905"
);
const V1_SIGNATURE: &str = concat!(
    "51bf195918cfb7c890d320e0429daef4cc02d8d31774695d1e394b4501ce0506",
    "6c0bf160d282eb9dd4eaea265492c173f30d648348a8e0fab00223a3105ab40a"
);

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).expect("a hex constant"))
        .collect()
}

fn digest_hex(d: Option<Hash>) -> String {
    d.map_or_else(|| "none".into(), |d| hex(d.as_bytes()))
}

/// The vector's event, unsigned, its operation the exact JSON of the vector (a premise, checked).
fn event(origin: &str) -> Envelope<Value> {
    let op: Value = serde_json::from_str(OP_BYTES).expect("the vector's operation is JSON");
    assert_eq!(
        serde_json::to_vec(&op).expect("it encodes"),
        OP_BYTES.as_bytes(),
        "GV09 HARNESS: the operation must serialize back to the vector's bytes"
    );
    let mut interner = Interner::new();
    let (idx, _) = interner.intern(&ReplicaId(origin.to_string()));
    let resolver = interner.resolver();
    let mut version = Version::new(idx, resolver.clone());
    version.set_by_idx(idx, 1);
    Envelope::new(
        EventId::new(idx, 1, resolver),
        Lamport::new(1),
        op,
        version,
        Gref::empty(),
        Vec::new(),
    )
}

fn signature(author: &str, bytes: &str) -> EventSignature {
    EventSignature::from_parts(
        unhex(author).try_into().expect("key width"),
        unhex(bytes).try_into().expect("signature width"),
    )
}

#[test]
fn gv09_model_ops_are_signed_and_named_over_the_log_bound_v2_preimage() {
    let keypair = ReplicaKeypair::from_phrase(PHRASE);
    assert_eq!(
        hex(keypair.key().as_bytes()),
        PUBLIC_KEY,
        "GV09 HARNESS: the phrase key differs from the vector's"
    );
    let origin = keypair.key().display_id();
    let event = event(&origin);
    let signer = ModelSigner::new(keypair);
    let verifier = ModelSigner::verifier();
    let mut failed = Vec::new();
    let mut check = |name: &str, ok: bool, detail: String| {
        println!(
            "GV09 vector {name} {} {detail}",
            if ok { "PASS" } else { "FAIL" }
        );
        if !ok {
            failed.push(name.to_string());
        }
    };

    let signed = EventAuthenticator::<Value>::sign_for(&signer, LOG, &event);
    check(
        "sign",
        signed.is_some_and(|s| hex(s.author()) == PUBLIC_KEY && hex(s.bytes()) == V2_SIGNATURE),
        format!("sign_for {LOG}: {:?}", signed.map(|s| hex(s.bytes()))),
    );
    let name = EventAuthenticator::<Value>::digest_for(&signer, LOG, &event);
    check(
        "digest",
        name.is_some_and(|d| hex(d.as_bytes()) == V2_DIGEST),
        format!("ModelSigner digest_for {LOG}: {}", digest_hex(name)),
    );
    let lite = EventAuthenticator::<Value>::digest_for(&Namer, LOG, &event);
    check(
        "lite_digest",
        lite.is_some_and(|d| hex(d.as_bytes()) == V2_DIGEST),
        format!("Namer digest_for {LOG}: {}", digest_hex(lite)),
    );

    let pinned = event
        .clone()
        .with_signature(Some(signature(PUBLIC_KEY, V2_SIGNATURE)));
    let here = EventAuthenticator::<Value>::attest_for(&verifier, LOG, &pinned);
    check(
        "attest",
        here.authorship == Authorship::Proven
            && here.digest.is_some_and(|d| hex(d.as_bytes()) == V2_DIGEST),
        format!(
            "attest_for {LOG}: {:?}, {}",
            here.authorship,
            digest_hex(here.digest)
        ),
    );
    for (other, digest) in OTHER_LOGS {
        let there = EventAuthenticator::<Value>::attest_for(&verifier, other, &pinned);
        let named = EventAuthenticator::<Value>::digest_for(&Namer, other, &event);
        check(
            &format!("other_log {other}"),
            there.authorship == Authorship::Refuted
                && there.digest.is_some_and(|d| hex(d.as_bytes()) == digest)
                && named.is_some_and(|d| hex(d.as_bytes()) == digest),
            format!(
                "attest_for {other}: {:?}, {}; Namer {} (expected {digest})",
                there.authorship,
                digest_hex(there.digest),
                digest_hex(named)
            ),
        );
    }

    // The same operation signed by the same key over the log-less v1 preimage: no downgrade.
    let old = event
        .clone()
        .with_signature(Some(signature(PUBLIC_KEY, V1_SIGNATURE)));
    let v1 = EventAuthenticator::<Value>::attest_for(&verifier, LOG, &old);
    check(
        "v1_refused",
        v1.authorship == Authorship::Refuted
            && v1.digest.is_some_and(|d| hex(d.as_bytes()) == V2_DIGEST),
        format!(
            "the v1-signed copy under {LOG}: {:?}, {}",
            v1.authorship,
            digest_hex(v1.digest)
        ),
    );

    assert!(failed.is_empty(), "GV09 vector FAILED: {failed:?}");
}
