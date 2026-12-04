//! GV.17 oracle, the files of note 28 format 1 (vault spec/items/GV.17.md): DT.35's two writer tests
//! (archive/detune-integration-d300ea1, moirai-network/tests/dt35_history_writer.rs), re-pointed to
//! `moirai_audit::history`, and the rule that no checkpoint covers a record that is not written.
//! Expected bytes: tests/gv17/vectors.json, printed by note 28's script, and the digests in the note.

use std::{
    fs,
    path::{Path, PathBuf},
};

use moirai_audit::history::{
    Admission, CheckpointContext, Entry, HistoryWriter, Issue, chain_start, checkpoint_bytes, line,
    record_bytes,
};
use moirai_governance::ReplicaKeypair;
use sha2::{Digest, Sha256};

const F1: &str = "0f1e2d3c4b5a69788796a5b4c3d2e1f0_json";
const RULES: &str = "b3ee4308f9789314083f42e4798718e2f5d9c0961acf290c39317798eeafa5c7";
const VECTORS: &str = include_str!("../../../tests/gv17/vectors.json");

// Printed in note 28 section 5.8.
const ALICE: &str = "fcdaf72d142c59255e95b7e7a13cf0641aa92cd606ded2b9f0385409c13c54af";
const LINK0: &str = "c1b1259a86fd54de44e2aeebdf164c61a5acf2594ecb14746027d9907f4fa97e";
const RECORDS_SHA: &str = "70692454654671cd556f9e791c743832d214bda71fd52af0127e85275681a7e4";
const CHECKPOINT_SHA: &str = "44ef5dbbdeab555bba6a6bcb6ca753b97c8b6a384c73b68861cb5cc0dc7effba";
const SIGNATURE: &str = "434b7c399c6a078225fdb6a62f4e44ad7c3e3561cb99b9cc187798deef1d348dd68ff7e382cac8b3471fbec8d86f35c436c67ccdf8c686c97f98f00e1bb8020e";

fn sha(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len()).step_by(2).map(|i| u8::from_str_radix(&text[i..i + 2], 16).expect("hex")).collect()
}

fn vectors() -> serde_json::Value {
    serde_json::from_str(VECTORS).expect("vectors.json")
}

/// An empty directory's path under the test binary's own temporary directory.
fn scratch(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("gv17-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("scratch");
    dir.join(F1)
}

fn names(dir: &Path) -> Vec<String> {
    let mut all: Vec<String> =
        fs::read_dir(dir).expect("the log's directory").map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
    all.sort();
    all
}

fn key(name: &str) -> ReplicaKeypair {
    ReplicaKeypair::from_seed(&sha(format!("cea-crdt/detune-test-seed/{name}").as_bytes()))
}

fn public(key: &ReplicaKeypair) -> [u8; 32] {
    *key.key().as_bytes()
}

fn bytes(out: &mut Vec<u8>, value: &[u8]) {
    out.extend_from_slice(&u32::try_from(value.len()).unwrap().to_be_bytes());
    out.extend_from_slice(value);
}

fn hashes(out: &mut Vec<u8>, set: &[[u8; 32]]) {
    out.extend_from_slice(&u32::try_from(set.len()).unwrap().to_be_bytes());
    out.extend(set.iter().flatten());
}

/// A v2 preimage laid out as note 28 section 2.2, by `origin`, its first operation; `seen` is
/// every key whose first operation it follows, itself included.
fn preimage(origin: &[u8; 32], lamport: u64, seen: &[[u8; 32]], gref: &[[u8; 32]], preds: &[[u8; 32]], op: &[u8]) -> Vec<u8> {
    let mut out = b"moirai/model/v2\0\x01".to_vec();
    bytes(&mut out, F1.as_bytes());
    bytes(&mut out, hex(origin).as_bytes());
    out.extend_from_slice(&1u64.to_be_bytes());
    out.extend_from_slice(&lamport.to_be_bytes());
    let mut seen: Vec<String> = seen.iter().map(|k| hex(k)).collect();
    seen.sort();
    out.extend_from_slice(&u32::try_from(seen.len()).unwrap().to_be_bytes());
    for id in seen {
        bytes(&mut out, id.as_bytes());
        out.extend_from_slice(&1u64.to_be_bytes());
    }
    hashes(&mut out, gref);
    hashes(&mut out, preds);
    bytes(&mut out, op);
    out
}

/// Section 5.8's two records: dt-alice's own, and dt-bob's.
fn entries() -> (Entry, Entry) {
    let (alice, bob) = (key("dt-alice"), key("dt-bob"));
    let (h1, h2) = (sha(b"cea-crdt/detune-test-head/1"), sha(b"cea-crdt/detune-test-head/2"));
    let (a, b) = (public(&alice), public(&bob));
    let one = preimage(&a, 1, &[a], &[h1], &[], br#"{"synthetic":"dt34 vector, record 1"}"#);
    let two = preimage(&b, 2, &[a, b], &[h1], &[sha(&one)], br#"{"synthetic":"dt34 vector, record 2"}"#);
    (
        Entry {
            issue: Issue::Local,
            admission: Admission::LocalUngated,
            author: a,
            signature: alice.sign(&one).to_bytes(),
            preimage: one,
            receiver_heads: vec![h1],
        },
        Entry {
            issue: Issue::Remote,
            admission: Admission::GateAdmit,
            author: b,
            signature: bob.sign(&two).to_bytes(),
            preimage: two,
            receiver_heads: vec![h2],
        },
    )
}

/// The checkpoint over the first `last` records, whose chain ends in `head`, and its signature.
fn checkpoint(last: u64, head: &[u8; 32]) -> (Vec<u8>, [u8; 64]) {
    let alice = key("dt-alice");
    let context = CheckpointContext {
        // Not in order: the bytes are.
        frontier: vec![(public(&key("dt-bob")), 1), (public(&alice), 1)],
        version_digest: sha(b"cea-crdt/detune-test-version-digest"),
        rules_digest: unhex(RULES).try_into().unwrap(),
        session: sha(b"cea-crdt/detune-test-genesis"),
        gov_heads: vec![sha(b"cea-crdt/detune-test-head/2")],
    };
    let bytes = checkpoint_bytes(F1, &public(&alice), last, head, &context).expect("checkpoint bytes");
    let signature = alice.sign(&bytes).to_bytes();
    (bytes, signature)
}

fn writer(dir: &Path) -> HistoryWriter {
    HistoryWriter::create(dir, F1, &public(&key("dt-alice"))).expect("create")
}

#[test]
fn gv17_vectors() {
    let x = vectors();
    let (one, two) = entries();
    let alice = public(&key("dt-alice"));
    assert_eq!(hex(&alice), ALICE);
    let got = [record_bytes(F1, 1, &one).expect("record 1"), record_bytes(F1, 2, &two).expect("record 2")];
    for (i, (got, len)) in got.iter().zip([554, 662]).enumerate() {
        assert_eq!((hex(got).as_str(), got.len()), (x["record_bytes_hex"][i].as_str().unwrap(), len), "R({})", i + 1);
    }
    let start = chain_start(F1, &alice);
    assert_eq!(hex(&start), LINK0);
    let (first, link1) = line(F1, 1, &start, &one).expect("line 1");
    let (second, link2) = line(F1, 2, &link1, &two).expect("line 2");
    assert_eq!([hex(&start), hex(&link1), hex(&link2)].as_slice(), x["links_hex"].as_array().unwrap().as_slice());
    let want = x["records_jsonl"].as_str().unwrap().as_bytes();
    assert_eq!([first, second].concat(), want);
    assert_eq!((want.len(), hex(&sha(want)).as_str()), (2104, RECORDS_SHA));

    let dir = scratch("vectors");
    let mut writer = writer(&dir);
    assert_eq!(writer.capture(&one).expect("capture 1"), Some(1));
    assert_eq!(writer.capture(&two).expect("capture 2"), Some(2));
    let (bin, sig) = checkpoint(2, &link2);
    assert_eq!((bin.len(), hex(&sha(&bin)).as_str()), (365, CHECKPOINT_SHA));
    assert_eq!(hex(&bin), x["checkpoint_hex"].as_str().unwrap());
    assert_eq!(hex(&sig), SIGNATURE);
    assert_eq!(writer.checkpoint(2, &bin, &sig).expect("checkpoint"), Some(2));
    assert!(!writer.is_broken());
    assert_eq!(names(&dir), ["checkpoint-2.bin", "checkpoint-2.sig", "records.jsonl"]);
    assert_eq!(fs::read(dir.join("records.jsonl")).unwrap(), want);
    assert_eq!(fs::read(dir.join("checkpoint-2.bin")).unwrap(), bin);
    assert_eq!(fs::read(dir.join("checkpoint-2.sig")).unwrap(), sig);
}

/// Format 1 can say that a fence was lifted: its admission byte is 3.
#[test]
fn gv17_a_survivor_is_fence_admit() {
    let (_, mut two) = entries();
    let gate = record_bytes(F1, 2, &two).expect("record 2");
    two.admission = Admission::FenceAdmit;
    let fence = record_bytes(F1, 2, &two).expect("record 2");
    let at = 31 + 1 + 4 + F1.len() + 8 + 1;
    assert_eq!((gate[at], fence[at]), (1, 3));
    assert_eq!((&gate[..at], &gate[at + 1..]), (&fence[..at], &fence[at + 1..]));
    let (text, _) = line(F1, 2, &[7; 32], &two).expect("line 2");
    assert!(String::from_utf8(text).unwrap().contains("\"admission\":\"fence-admit\""));
}

#[test]
fn gv17_capture_mismatch() {
    let (one, two) = entries();
    let first = vectors()["records_jsonl"].as_str().unwrap().split_inclusive('\n').next().unwrap().to_owned();
    let dir = scratch("mismatch");
    let mut writer = writer(&dir);
    assert_eq!(writer.capture(&one).expect("capture 1"), Some(1));

    // One operation byte is another than the one that was signed.
    let mut other = two.clone();
    let at = other.preimage.len() - 3;
    other.preimage[at] ^= 1;
    assert_eq!(writer.capture(&other).expect("capture 2"), None);
    assert!(writer.is_broken());
    assert_eq!(fs::read(dir.join("capture-mismatch-2.bin")).unwrap(), other.preimage);
    assert_eq!(fs::read_to_string(dir.join("records.jsonl")).unwrap(), first);

    // It stays stopped, also for what was signed, and no checkpoint covers it again.
    assert_eq!(writer.capture(&two).expect("capture 3"), None);
    let head = line(F1, 1, &chain_start(F1, &public(&key("dt-alice"))), &one).expect("line 1").1;
    let (bin, sig) = checkpoint(1, &head);
    assert_eq!(writer.checkpoint(1, &bin, &sig).expect("checkpoint"), None);
    assert_eq!(names(&dir), ["capture-mismatch-2.bin", "records.jsonl"]);
    assert_eq!(fs::read_to_string(dir.join("records.jsonl")).unwrap(), first);
}

#[test]
fn gv17_no_checkpoint_covers_a_record_that_is_not_written() {
    let (one, two) = entries();
    let dir = scratch("ahead");
    let mut writer = writer(&dir);
    writer.capture(&one).expect("capture 1");
    let start = chain_start(F1, &public(&key("dt-alice")));
    let link1 = line(F1, 1, &start, &one).expect("line 1").1;
    let link2 = line(F1, 2, &link1, &two).expect("line 2").1;
    let (bin, sig) = checkpoint(2, &link2);
    assert!(!matches!(writer.checkpoint(2, &bin, &sig), Ok(Some(_))), "it covers record 2");
    assert_eq!(names(&dir), ["records.jsonl"]);
}
