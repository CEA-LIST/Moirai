//! DT.16 oracle, target P: the node's producer reproduces note 27's v1
//! vectors byte for byte from the same inputs (vault `spec/items/DT.16.md`,
//! sections 2 and 3, P).
//!
//! Oracle code, written by the validator before any implementation. It calls
//! the registered library interface `moirai_network::version` (spec section
//! 2, item 2): `payload_v1`, `version_digest` and `attestation`, the functions
//! the node's capture uses. The expected bytes are the committed corpus
//! (`tests/dt16/corpus`, generated from note 27's reference script): V2 to V4
//! as `payload.json`, A1 and A2 as attestation files. The inputs are the
//! script's, in the script's order: the frontier as the producer inserted its
//! entries (V4: dt-carol, dt-bob, dt-alice) and the heads unsorted (A1: head 1,
//! then head 2), so that sorting is the producer's job. Test keys are note
//! 27's: the 32-byte seed SHA-256("cea-crdt/detune-test-seed/<name>").
//!
//! ```bash
//! nice -n 10 cargo test -j 2 --locked -p moirai-interp --features network \
//!     --test dt16_producer -- --test-threads=1 --nocapture
//! ```
#![cfg(feature = "crypto")]

// DT.164a5c: moved from moirai-interp to the crate whose API it tests; mint and scratch
// are the same functions in dt21_common here (DT.21 wrote both).
mod dt16_common;
mod dt21_common;
use dt21_common as dt14_common;

use std::fs;

use dt16_common::{Checks, attestation_name, corpus_intact, corpus_root, hex, ids};
use moirai_network::governance::ReplicaKeypair;
use moirai_network::version;
use sha2::{Digest as _, Sha256};

const IDS: &[&str] = &[
    "CORPUS-INTACT",
    "KEYS",
    "P-V2",
    "P-V3",
    "P-V4",
    "D-V1",
    "D-V2",
    "D-V3",
    "D-V4",
    "P-A1",
    "P-A2",
    "R-N10",
    "R-N12",
    "R-HEADS-EMPTY",
];

const MODEL_F1: &str = "0f1e2d3c4b5a69788796a5b4c3d2e1f0_json";
const RULES: &str = "b3ee4308f9789314083f42e4798718e2f5d9c0961acf290c39317798eeafa5c7";
const MAX: u64 = (1 << 53) - 1;

fn seed(name: &str) -> [u8; 32] {
    Sha256::digest(format!("cea-crdt/detune-test-seed/{name}").as_bytes()).into()
}

fn sha(text: &str) -> String {
    hex(&Sha256::digest(text.as_bytes()))
}

fn read(case: &str, file: &str) -> Vec<u8> {
    fs::read(corpus_root().join("cases").join(case).join(file))
        .unwrap_or_else(|e| dt16_common::harness_error("corpus", format!("{case}/{file}: {e}")))
}

fn shown(r: &Result<Vec<u8>, String>) -> String {
    match r {
        Ok(b) => format!("Ok(`{}`)", dt16_common::show(b)),
        Err(e) => format!("Err({e})"),
    }
}

#[test]
fn dt16_producer_reproduces_note27() {
    let mut c = Checks::new("PRODUCER", &ids(IDS));
    let intact = corpus_intact();
    c.check("CORPUS-INTACT", intact.is_ok(), format!("{intact:?}"));

    let alice_key = ReplicaKeypair::from_seed(&seed("dt-alice"));
    let bob_key = ReplicaKeypair::from_seed(&seed("dt-bob"));
    let alice = alice_key.public().display_id();
    let bob = bob_key.public().display_id();
    let carol = ReplicaKeypair::from_seed(&seed("dt-carol"))
        .public()
        .display_id();
    let session = sha("cea-crdt/detune-test-genesis");
    let head1 = sha("cea-crdt/detune-test-head/1");
    let head2 = sha("cea-crdt/detune-test-head/2");
    c.check(
        "KEYS",
        alice == "fcdaf72d142c59255e95b7e7a13cf0641aa92cd606ded2b9f0385409c13c54af"
            && bob == "8e3f068fe07470ef3130c734fbaa0378dbc749de1d64614724987e4ce95e63d5"
            && carol == "fb65aeef681c4277896e3f65bf8262717a1800c291e212e5e7fa53c054285668"
            && session == "5a4cd1f461071cce1030032b1a29b79d56feb664d00c496813823122e2c7234b",
        format!("alice {alice}, bob {bob}, carol {carol}, session {session} (note 27 section 11)"),
    );

    let ex = |case: &str| read(case, "export.json");
    let produce =
        |model: &str, export: &[u8], frontier: &[(String, u64)]| -> Result<Vec<u8>, String> {
            version::payload_v1(model, RULES, export, frontier, &session)
                .map_err(|e| format!("{e:?}"))
        };
    let vectors: Vec<(&str, &str, Vec<(String, u64)>, &str)> = vec![
        (
            "V2",
            MODEL_F1,
            vec![(alice.clone(), 9), (bob.clone(), 5)],
            "9d94d4a42ee36865d7cea332b478abadac888a5eeb4a74fcc11a409b807c6606",
        ),
        (
            "V3",
            "00112233445566778899aabbccddeeff_json",
            vec![],
            "4aeb37241f27d1ec689cd2c13f467f3fca3d3ac17b6277c5751e89c8a074f16c",
        ),
        (
            "V4",
            "ffeeddccbbaa99887766554433221100",
            vec![(carol.clone(), 3), (bob.clone(), 1), (alice.clone(), MAX)],
            "f4166ab20a19b0699a2fb96c15204af06ce504ad5f58e4967b8cc97ade91dee7",
        ),
    ];
    for (name, model, frontier, digest) in &vectors {
        let want = read(name, "payload.json");
        let got = produce(model, &ex(name), frontier);
        c.check(
            &format!("P-{name}"),
            got.as_ref().is_ok_and(|g| *g == want),
            format!(
                "payload_v1 gave {}; note 27's {name} is `{}` ({} bytes)",
                shown(&got),
                dt16_common::show(&want),
                want.len()
            ),
        );
        let d = version::version_digest(&want);
        c.check(
            &format!("D-{name}"),
            d == *digest,
            format!("version_digest of {name}'s payload bytes is {d}; note 27: {digest}"),
        );
    }
    let v1 = read("V1", "payload.json");
    let d1 = version::version_digest(&v1);
    c.check(
        "D-V1",
        d1 == "976a6a76997dbb8d63167d61935e938e710a1cc631ad8b7aaba46de0f38c1ec5",
        format!("version_digest of V1's (v0) payload bytes is {d1}; note 27: 976a6a76..."),
    );

    let v2_digest = "9d94d4a42ee36865d7cea332b478abadac888a5eeb4a74fcc11a409b807c6606";
    for (id, key, signer, heads, file_case) in [
        (
            "P-A1",
            &alice_key,
            &alice,
            vec![head1.clone(), head2.clone()],
            "V2-A1",
        ),
        ("P-A2", &bob_key, &bob, vec![head1.clone()], "V2-A2"),
    ] {
        let want = read(file_case, &attestation_name(signer));
        let got =
            version::attestation(key, v2_digest, &session, &heads).map_err(|e| format!("{e:?}"));
        c.check(
            id,
            got.as_ref().is_ok_and(|g| *g == want),
            format!(
                "attestation (heads given as {heads:?}) gave {}; note 27's is `{}` ({} bytes)",
                shown(&got),
                dt16_common::show(&want),
                want.len()
            ),
        );
    }

    // Refusals by the producer (note 27 section 5: refused by the producer
    // and by the verifier, never rounded; section 4: v1 accepts only the
    // 64-hex principal form; a head set is not empty).
    let n10 = produce(
        "ffeeddccbbaa99887766554433221100",
        &ex("V4"),
        &[
            (carol.clone(), 3),
            (bob.clone(), 1),
            (alice.clone(), MAX + 1),
        ],
    );
    c.check(
        "R-N10",
        n10.is_err(),
        format!("dt-alice's count 2^53: {}", shown(&n10)),
    );
    let n12 = produce(
        MODEL_F1,
        &ex("V2"),
        &[("dt-alice".to_string(), 9), (bob.clone(), 5)],
    );
    c.check(
        "R-N12",
        n12.is_err(),
        format!("the frontier key dt-alice: {}", shown(&n12)),
    );
    let empty =
        version::attestation(&alice_key, v2_digest, &session, &[]).map_err(|e| format!("{e:?}"));
    c.check(
        "R-HEADS-EMPTY",
        empty.is_err(),
        format!("no head: {}", shown(&empty)),
    );
    c.finish(None);
}