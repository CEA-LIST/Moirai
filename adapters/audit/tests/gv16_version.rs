//! GV.16 (vault spec/items/GV.16.md): the v1 version module on the model store gives the Detune line's
//! bytes and verdicts. DT.16's dt16_producer and dt16_verifier (moirai-detune
//! archive/detune-integration-d300ea1), re-pointed to `moirai_audit::version`; the verifier is called in
//! process, since the model store has no user for the verify-version binary.
//!
//! The corpus is tests/gv16/corpus, byte for byte the Detune line's tests/dt16/corpus (tests/gv16/gate.sh
//! pins its 272 files). gv16_live is run by the gate, with --ignored, on the version directories
//! tests/gv16/capture.py wrote from running nodes: GV16_LIVE holds a cases.json in the corpus's form.

use std::fs;
use std::path::{Path, PathBuf};

use moirai_audit::version::{
    Bundle, Outcome, Trust, attestation, payload_v1, verify, version_digest,
};
use moirai_governance::ReplicaKeypair;
use serde_json::Value;

const RULES: &str = "b3ee4308f9789314083f42e4798718e2f5d9c0961acf290c39317798eeafa5c7";
const MODEL: &str = "0f1e2d3c4b5a69788796a5b4c3d2e1f0_json";
const SESSION: &str = "5a4cd1f461071cce1030032b1a29b79d56feb664d00c496813823122e2c7234b";
const HEAD_1: &str = "cea-crdt/detune-test-head/1";
const HEAD_2: &str = "cea-crdt/detune-test-head/2";
const ALICE: &str = "fcdaf72d142c59255e95b7e7a13cf0641aa92cd606ded2b9f0385409c13c54af";
const BOB: &str = "8e3f068fe07470ef3130c734fbaa0378dbc749de1d64614724987e4ce95e63d5";
const CAROL: &str = "fb65aeef681c4277896e3f65bf8262717a1800c291e212e5e7fa53c054285668";
const V1: &str = "976a6a76997dbb8d63167d61935e938e710a1cc631ad8b7aaba46de0f38c1ec5";
const V2: &str = "9d94d4a42ee36865d7cea332b478abadac888a5eeb4a74fcc11a409b807c6606";
const MAX: u64 = (1 << 53) - 1;

fn tests() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests")
}

fn corpus() -> PathBuf {
    tests().join("gv16/corpus")
}

fn read(case: &str, file: &str) -> Vec<u8> {
    let path = corpus().join("cases").join(case).join(file);
    fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

fn json(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap_or_else(|e| panic!("{}: {e}", path.display())))
        .unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

fn text(v: &Value) -> Option<&str> {
    v.as_str()
}

/// A version directory as verify-version read it.
fn bundle(dir: &Path) -> Bundle {
    let need = |name: &str| {
        fs::read(dir.join(name)).unwrap_or_else(|e| panic!("{}/{name}: {e}", dir.display()))
    };
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.starts_with("attestation-") && n.ends_with(".json"))
        .collect();
    names.sort();
    Bundle {
        export: need("export.json"),
        payload: need("payload.json"),
        descriptor: fs::read(dir.join("descriptor.json")).ok(),
        attestations: names
            .into_iter()
            .map(|n| {
                let bytes = fs::read(dir.join(&n)).ok();
                (n, bytes)
            })
            .collect(),
    }
}

fn trust(root: &Path, named: &Value) -> Trust {
    let Some(name) = text(named) else {
        return Trust::Nothing;
    };
    let file = json(&root.join(name));
    if let Some(pinned) = file["pinned_keys"].as_array() {
        return Trust::Pinned(
            pinned
                .iter()
                .map(|k| k.as_str().unwrap().to_owned())
                .collect(),
        );
    }
    Trust::Governance {
        genesis: file["genesis"].clone(),
        operations: file["operations"].as_array().unwrap().clone(),
    }
}

/// What differs between an outcome and the registered one, if anything.
fn differs(
    got: &Outcome,
    result: &str,
    digest: Option<&str>,
    signers: &[String],
) -> Option<String> {
    let same = match got {
        Outcome::Accept {
            digest: d,
            signers: s,
            ..
        } => {
            let (mut s, mut want) = (s.clone(), signers.to_vec());
            s.sort();
            want.sort();
            result == "accept"
                && Some(d.as_str()) == digest
                && s == want
                && got.authenticated() != want.is_empty()
        }
        Outcome::Reject { code, .. } => *code == result && !got.authenticated(),
    };
    (!same).then(|| format!("expected {result} {digest:?} {signers:?}, got {got:?}"))
}

/// Every case of root/cases.json; panics naming each one that differs.
fn judge(root: &Path, count: Option<usize>) {
    let cases = json(&root.join("cases.json"));
    let cases = cases.as_array().unwrap();
    assert!(
        !cases.is_empty() && count.is_none_or(|n| n == cases.len()),
        "GV16: {} cases",
        cases.len()
    );
    let mut bad = Vec::new();
    for case in cases {
        let id = text(&case["id"]).unwrap();
        let signers: Vec<String> = case["signers"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s.as_str().unwrap().to_owned())
            .collect();
        let got = verify(
            &bundle(&root.join(text(&case["dir"]).unwrap())),
            text(&case["expect_digest"]),
            &trust(root, &case["trust"]),
        );
        let why = differs(
            &got,
            text(&case["result"]).unwrap(),
            text(&case["version_digest"]),
            &signers,
        );
        println!(
            "GV16 case {id} {}",
            if why.is_none() { "PASS" } else { "FAIL" }
        );
        bad.extend(why.map(|w| format!("{id}: {w}")));
    }
    assert!(
        bad.is_empty(),
        "GV16: {} cases differ:\n{}",
        bad.len(),
        bad.join("\n")
    );
}

#[test]
fn gv16_corpus_gives_the_detune_lines_verdicts() {
    judge(&corpus(), Some(76));
}

#[test]
#[ignore = "run by tests/gv16/gate.sh on the bundles running nodes gave (GV16_LIVE)"]
fn gv16_live() {
    judge(
        Path::new(&std::env::var("GV16_LIVE").expect("GV16_LIVE")),
        None,
    );
}

fn sha(phrase: &str) -> [u8; 32] {
    use sha2::{Digest as _, Sha256};
    Sha256::digest(phrase.as_bytes()).into()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[test]
fn gv16_producer_reproduces_the_vectors() {
    let key =
        |name: &str| ReplicaKeypair::from_seed(&sha(&format!("cea-crdt/detune-test-seed/{name}")));
    let (alice, bob) = (key("dt-alice"), key("dt-bob"));
    assert_eq!(
        (alice.key().display_id(), bob.key().display_id()),
        (ALICE.to_owned(), BOB.to_owned())
    );
    let frontier = |entries: &[(&str, u64)]| -> Vec<(String, u64)> {
        entries.iter().map(|(k, n)| (k.to_string(), *n)).collect()
    };
    let payload = |model: &str, case: &str, entries: &[(&str, u64)]| {
        payload_v1(
            model,
            RULES,
            &read(case, "export.json"),
            &frontier(entries),
            SESSION,
        )
    };
    const V4_MODEL: &str = "ffeeddccbbaa99887766554433221100";
    for (case, model, entries, digest) in [
        // A zero count is left out.
        ("V2", MODEL, vec![(BOB, 5), (CAROL, 0), (ALICE, 9)], V2),
        (
            "V3",
            "00112233445566778899aabbccddeeff_json",
            vec![],
            "4aeb37241f27d1ec689cd2c13f467f3fca3d3ac17b6277c5751e89c8a074f16c",
        ),
        (
            "V4",
            V4_MODEL,
            vec![(CAROL, 3), (BOB, 1), (ALICE, MAX)],
            "f4166ab20a19b0699a2fb96c15204af06ce504ad5f58e4967b8cc97ade91dee7",
        ),
    ] {
        let want = read(case, "payload.json");
        assert_eq!(
            payload(model, case, &entries).expect(case),
            want,
            "GV16: {case}'s payload"
        );
        assert_eq!(version_digest(&want), digest, "GV16: {case}'s digest");
    }
    assert_eq!(
        version_digest(&read("V1", "payload.json")),
        V1,
        "GV16: V1's digest"
    );

    let (h1, h2) = (hex(&sha(HEAD_1)), hex(&sha(HEAD_2)));
    for (case, key, signer, heads) in [
        ("V2-A1", &alice, ALICE, vec![h2.clone(), h1.clone(), h2]),
        ("V2-A2", &bob, BOB, vec![h1]),
    ] {
        assert_eq!(
            attestation(key, V2, SESSION, &heads).expect(case),
            read(case, &format!("attestation-{signer}.json")),
            "GV16: {case}'s attestation, heads given unsorted and repeated"
        );
    }

    assert!(
        payload(V4_MODEL, "V4", &[(ALICE, MAX + 1)]).is_err(),
        "GV16: a count of 2^53"
    );
    assert!(
        payload(MODEL, "V2", &[("dt-alice", 9)]).is_err(),
        "GV16: a frontier key that is a name"
    );
    assert!(
        payload(MODEL, "V2", &[(BOB, 1), (BOB, 2)]).is_err(),
        "GV16: a frontier key twice"
    );
    assert!(
        payload("no-model", "V2", &[]).is_err(),
        "GV16: a model id outside the grammar"
    );
    assert!(
        attestation(&alice, V2, SESSION, &[]).is_err(),
        "GV16: no head"
    );
}

/// DT.16's G1 to G7, on GV.14's operations (minted by the Detune line's gov-mint): a founds, approves b
/// (O1), c and d; e is only invited (P1), f approved (P2) and revoked (P4), g an observer (P3), h approved
/// at X1; z is nobody. F is another genesis.
#[test]
fn gv16_governance_trust_takes_a_member_at_the_named_heads_only() {
    let doc = json(&tests().join("gv14/ops.json"));
    let row = |name: &str| {
        doc["ops"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["name"] == name)
            .unwrap()
    };
    let hash = |name: &str| row(name)["hash"].as_str().unwrap().to_owned();
    let id = |who: &str| doc["ids"][who].as_str().unwrap().to_owned();
    let session = hash("G");
    let export = read("V2", "export.json");
    let payload = payload_v1(
        MODEL,
        RULES,
        &export,
        &[(id("b"), 5), (id("a"), 9)],
        &session,
    )
    .expect("payload");
    let digest = version_digest(&payload);
    let signed = |who: &str, heads: &[&str]| {
        let key = ReplicaKeypair::from_phrase(who);
        assert_eq!(key.key().display_id(), id(who));
        let heads: Vec<String> = heads.iter().map(|h| hash(h)).collect();
        let bytes = attestation(&key, &digest, &session, &heads).expect("attestation");
        (format!("attestation-{}.json", id(who)), Some(bytes))
    };
    // Listed children first: the order of the operations must not matter.
    let all = ["X2", "X1", "P4", "P3", "P2", "P1", "O3", "O2", "O1"];
    let ops =
        |names: &[&str]| -> Vec<Value> { names.iter().map(|n| row(n)["op"].clone()).collect() };
    let mut tampered = ops(&all);
    let signature = tampered[8]["signature"].as_str().unwrap().to_owned();
    let first = if signature.starts_with('A') { "B" } else { "A" };
    tampered[8]["signature"] = Value::String(format!("{first}{}", &signature[1..]));

    let tip: &[&str] = &["X2"];
    let mut bad = Vec::new();
    for (case, by, genesis, operations, result) in [
        (
            "member at the tip",
            vec![("b", tip)],
            "G",
            ops(&all),
            "accept",
        ),
        (
            "member at the cut that approves it",
            vec![("b", &["O1"][..])],
            "G",
            ops(&all),
            "accept",
        ),
        (
            "member at three concurrent heads",
            vec![("f", &["P3", "P1", "P2"][..])],
            "G",
            ops(&all),
            "accept",
        ),
        (
            "two members",
            vec![("b", tip), ("h", &["X1"][..])],
            "G",
            ops(&all),
            "accept",
        ),
        (
            "another genesis",
            vec![("b", tip)],
            "F",
            ops(&all),
            "genesis-mismatch",
        ),
        (
            "one operation's signature changed",
            vec![("b", tip)],
            "G",
            tampered,
            "dag-invalid",
        ),
        (
            "a head that is not retained",
            vec![("b", tip)],
            "G",
            ops(&all[1..]),
            "head-unknown",
        ),
        (
            "only invited",
            vec![("e", &["P1"][..])],
            "G",
            ops(&all),
            "signer-not-admitted",
        ),
        (
            "before its approval",
            vec![("h", &["P4"][..])],
            "G",
            ops(&all),
            "signer-not-admitted",
        ),
        (
            "after its revocation",
            vec![("f", &["P4"][..])],
            "G",
            ops(&all),
            "signer-not-admitted",
        ),
        (
            "observer",
            vec![("g", tip)],
            "G",
            ops(&all),
            "signer-not-admitted",
        ),
        (
            "never admitted",
            vec![("z", tip)],
            "G",
            ops(&all),
            "signer-not-admitted",
        ),
        (
            "a member beside one never admitted",
            vec![("b", tip), ("z", tip)],
            "G",
            ops(&all),
            "signer-not-admitted",
        ),
    ] {
        let bundle = Bundle {
            export: export.clone(),
            payload: payload.clone(),
            descriptor: Some(read("V2", "descriptor.json")),
            attestations: by.iter().map(|(who, heads)| signed(who, heads)).collect(),
        };
        let trust = Trust::Governance {
            genesis: row(genesis)["op"].clone(),
            operations,
        };
        let signers: Vec<String> = by.iter().map(|(who, _)| id(who)).collect();
        let got = verify(&bundle, Some(&digest), &trust);
        bad.extend(differs(&got, result, Some(&digest), &signers).map(|w| format!("{case}: {w}")));
    }
    assert!(
        bad.is_empty(),
        "GV16: {} cases differ:\n{}",
        bad.len(),
        bad.join("\n")
    );
}
