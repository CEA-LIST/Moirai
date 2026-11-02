//! DT.35 oracle, part 1 (L1): the history writer of note 28 revision 3,
//! sections 5.2 to 5.4 and 5.8 (vault `spec/items/DT.35.md`, sections 2
//! and 3).
//!
//! - `dt35_vectors` (VEC): from note 28 section 5.8's inputs, rebuilt here
//!   as `dt28_vectors.py` builds them, the registered writer
//!   (`moirai_network::history`) reproduces R(1) (554 bytes), R(2) (662
//!   bytes), link(0), `records.jsonl` (2104 bytes, its links 1 and 2
//!   included), `checkpoint-2.bin` and dt-alice's `checkpoint-2.sig` byte for
//!   byte. The expected bytes are the script's `--json` output
//!   (`tests/dt35/expected/vectors.json`) and, independently, the digests
//!   printed in the note. The files are left in `DT35_VECTOR_OUT` for the
//!   script's own verifier (`tests/dt35/verify_history.py vectors`).
//! - `dt35_capture_mismatch` (MIS): section 5.2's mismatch rule at the
//!   writer. A capture whose preimage at deliver differs from the attested
//!   one writes no record, keeps the attested bytes in
//!   `capture-mismatch-<index>.bin`, stops capture for the log at the
//!   previous index, reports the break, and no later checkpoint is written.
//!
//! Every check prints `DT.35 CHECK <case> <id> PASS|FAIL <detail>`; a fault
//! of the harness is a `DT.35 HARNESS ERROR` panic, never a counted check.
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-network --test dt35_history_writer -- --test-threads=1 --show-output
//! ```
#![cfg(feature = "crypto")]

use std::{
    fs,
    path::{Path, PathBuf},
};

use moirai_network::governance::ReplicaKeypair;
use moirai_network::history::{Admission, CheckpointContext, Entry, HistoryWriter, Issue};
use sha2::{Digest, Sha256};

const F1: &str = "0f1e2d3c4b5a69788796a5b4c3d2e1f0_json";
const RULES: &str = "b3ee4308f9789314083f42e4798718e2f5d9c0961acf290c39317798eeafa5c7";
const VECTORS: &str = include_str!("../../tests/dt35/expected/vectors.json");

// Published in note 28 section 5.8, independently of the script's output.
const NOTE_ALICE: &str = "fcdaf72d142c59255e95b7e7a13cf0641aa92cd606ded2b9f0385409c13c54af";
const NOTE_LINK0: &str = "c1b1259a86fd54de44e2aeebdf164c61a5acf2594ecb14746027d9907f4fa97e";
const NOTE_RECORDS_SHA: &str = "70692454654671cd556f9e791c743832d214bda71fd52af0127e85275681a7e4";
const NOTE_CHECKPOINT_SHA: &str =
    "44ef5dbbdeab555bba6a6bcb6ca753b97c8b6a384c73b68861cb5cc0dc7effba";
const NOTE_SIG: &str = "434b7c399c6a078225fdb6a62f4e44ad7c3e3561cb99b9cc187798deef1d348dd68ff7e382cac8b3471fbec8d86f35c436c67ccdf8c686c97f98f00e1bb8020e";

// -----------------------------------------------------------------------------
// Harness
// -----------------------------------------------------------------------------

fn harness_error(context: &str, detail: impl std::fmt::Display) -> ! {
    println!("DT.35 HARNESS ERROR {context}: {detail}");
    panic!("DT.35 harness error in {context}: {detail}");
}

struct Checks {
    case: &'static str,
    failed: Vec<String>,
    passed: usize,
}

impl Checks {
    fn new(case: &'static str) -> Self {
        Self {
            case,
            failed: Vec::new(),
            passed: 0,
        }
    }

    fn check(&mut self, id: &str, ok: bool, detail: impl std::fmt::Display) -> bool {
        let detail = detail.to_string();
        let detail: String = detail.chars().take(400).collect();
        println!(
            "DT.35 CHECK {} {id} {} {detail}",
            self.case,
            if ok { "PASS" } else { "FAIL" }
        );
        if ok {
            self.passed += 1;
        } else {
            self.failed.push(id.to_owned());
        }
        ok
    }

    fn finish(self) {
        let verdict = if self.failed.is_empty() {
            "PASS"
        } else {
            "FAIL"
        };
        println!(
            "DT.35 CASE {}: {verdict} ({} passed, failed: {:?})",
            self.case, self.passed, self.failed
        );
        assert!(
            self.failed.is_empty(),
            "DT.35 {}: {:?}",
            self.case,
            self.failed
        );
    }
}

fn sha(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(text: &str) -> Vec<u8> {
    if text.len() % 2 != 0 {
        harness_error("unhex", text);
    }
    (0..text.len())
        .step_by(2)
        .map(|i| {
            u8::from_str_radix(&text[i..i + 2], 16).unwrap_or_else(|e| harness_error("unhex", e))
        })
        .collect()
}

fn h32(text: &str) -> [u8; 32] {
    unhex(text)
        .try_into()
        .unwrap_or_else(|_| harness_error("h32", text))
}

fn scratch(name: &str) -> PathBuf {
    let base = std::env::var("DT35_SCRATCH")
        .map(PathBuf::from)
        .unwrap_or_else(|_| std::env::temp_dir().join("dt35-scratch"));
    let dir = base.join(format!("{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap_or_else(|e| harness_error("scratch", e));
    dir
}

/// The script's `--json` output, read as JSON.
fn expected() -> serde_json::Value {
    serde_json::from_str(VECTORS).unwrap_or_else(|e| harness_error("vectors.json", e))
}

// -----------------------------------------------------------------------------
// Note 28 section 5.8's inputs, built as dt28_vectors.py builds them
// -----------------------------------------------------------------------------

fn test_key(name: &str) -> ReplicaKeypair {
    let mut seed_input = b"cea-crdt/detune-test-seed/".to_vec();
    seed_input.extend_from_slice(name.as_bytes());
    ReplicaKeypair::from_seed(&sha(&seed_input))
}

fn public(key: &ReplicaKeypair) -> [u8; 32] {
    *key.public().as_bytes()
}

fn u32be(n: usize) -> [u8; 4] {
    u32::try_from(n)
        .unwrap_or_else(|_| harness_error("u32", n))
        .to_be_bytes()
}

fn bstr(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&u32be(bytes.len()));
    out.extend_from_slice(bytes);
}

fn hashes(out: &mut Vec<u8>, set: &[[u8; 32]]) {
    let mut set = set.to_vec();
    set.sort_unstable();
    out.extend_from_slice(&u32be(set.len()));
    for h in set {
        out.extend_from_slice(&h);
    }
}

/// A v2 model preimage laid out as note 28 section 2.2 (synthetic operation
/// bytes), the script's `model_preimage`.
#[allow(clippy::too_many_arguments)]
fn model_preimage(
    log_id: &str,
    origin: &[u8; 32],
    seq: u64,
    lamport: u64,
    version: &[([u8; 32], u64)],
    gref: &[[u8; 32]],
    preds: &[[u8; 32]],
    op: &[u8],
) -> Vec<u8> {
    let mut out = b"moirai/model/v2\0".to_vec();
    out.push(1);
    bstr(&mut out, log_id.as_bytes());
    bstr(&mut out, hex(origin).as_bytes());
    out.extend_from_slice(&seq.to_be_bytes());
    out.extend_from_slice(&lamport.to_be_bytes());
    let mut entries: Vec<(String, u64)> = version
        .iter()
        .filter(|(_, n)| *n > 0)
        .map(|(k, n)| (hex(k), *n))
        .collect();
    entries.sort();
    out.extend_from_slice(&u32be(entries.len()));
    for (k, n) in entries {
        bstr(&mut out, k.as_bytes());
        out.extend_from_slice(&n.to_be_bytes());
    }
    hashes(&mut out, gref);
    hashes(&mut out, preds);
    bstr(&mut out, op);
    out
}

struct Fixture {
    alice: [u8; 32],
    bob: [u8; 32],
    pre1: Vec<u8>,
    pre2: Vec<u8>,
    sig1: [u8; 64],
    sig2: [u8; 64],
    h1: [u8; 32],
    h2: [u8; 32],
    session: [u8; 32],
}

fn fixture() -> Fixture {
    let alice_key = test_key("dt-alice");
    let bob_key = test_key("dt-bob");
    let (alice, bob) = (public(&alice_key), public(&bob_key));
    let h1 = sha(b"cea-crdt/detune-test-head/1");
    let h2 = sha(b"cea-crdt/detune-test-head/2");
    let pre1 = model_preimage(
        F1,
        &alice,
        1,
        1,
        &[(alice, 1)],
        &[h1],
        &[],
        br#"{"synthetic":"dt34 vector, record 1"}"#,
    );
    let pre2 = model_preimage(
        F1,
        &bob,
        1,
        2,
        &[(alice, 1), (bob, 1)],
        &[h1],
        &[sha(&pre1)],
        br#"{"synthetic":"dt34 vector, record 2"}"#,
    );
    let sig1 = alice_key.sign(&pre1).to_bytes();
    let sig2 = bob_key.sign(&pre2).to_bytes();
    Fixture {
        alice,
        bob,
        pre1,
        pre2,
        sig1,
        sig2,
        h1,
        h2,
        session: sha(b"cea-crdt/detune-test-genesis"),
    }
}

/// Record 1: local by dt-alice, receiver heads {head 1}.
fn entry1(f: &Fixture) -> Entry {
    Entry {
        issue: Issue::Local,
        admission: Admission::LocalUngated,
        author: f.alice,
        signature: f.sig1,
        preimage: f.pre1.clone(),
        receiver_heads: vec![f.h1],
    }
}

/// Record 2: remote by dt-bob, receiver heads {head 2}.
fn entry2(f: &Fixture) -> Entry {
    Entry {
        issue: Issue::Remote,
        admission: Admission::GateAdmit,
        author: f.bob,
        signature: f.sig2,
        preimage: f.pre2.clone(),
        receiver_heads: vec![f.h2],
    }
}

fn context(f: &Fixture) -> CheckpointContext {
    CheckpointContext {
        frontier: vec![(f.alice, 1), (f.bob, 1)],
        version_digest: sha(b"cea-crdt/detune-test-version-digest"),
        rules_digest: h32(RULES),
        session: f.session,
        gov_heads: vec![f.h2],
    }
}

fn read(path: &Path) -> Option<Vec<u8>> {
    fs::read(path).ok()
}

fn checkpoint_files(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .map(|it| {
            it.filter_map(Result::ok)
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .filter(|n| n.starts_with("checkpoint-"))
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    names
}

// -----------------------------------------------------------------------------
// VEC: the exact bytes of section 5.8
// -----------------------------------------------------------------------------

#[test]
fn dt35_vectors() {
    let mut c = Checks::new("VEC");
    let x = expected();
    let f = fixture();
    let alice_key = test_key("dt-alice");

    c.check(
        "VEC-KEY",
        hex(&f.alice) == NOTE_ALICE,
        format!("dt-alice's test key {}", hex(&f.alice)),
    );

    let r1 = unhex(x["record_bytes_hex"][0].as_str().unwrap_or_default());
    let r2 = unhex(x["record_bytes_hex"][1].as_str().unwrap_or_default());
    let got1 = moirai_network::history::record_bytes(F1, 1, &entry1(&f)).expect("record 1");
    c.check(
        "VEC-R1",
        got1 == r1 && got1.len() == 554,
        format!("{} bytes, expected 554, equal: {}", got1.len(), got1 == r1),
    );
    let got2 = moirai_network::history::record_bytes(F1, 2, &entry2(&f)).expect("record 2");
    c.check(
        "VEC-R2",
        got2 == r2 && got2.len() == 662,
        format!("{} bytes, expected 662, equal: {}", got2.len(), got2 == r2),
    );
    let link0 = moirai_network::history::chain_start(F1, &f.alice);
    c.check(
        "VEC-LINK0",
        hex(&link0) == NOTE_LINK0 && hex(&link0) == x["links_hex"][0].as_str().unwrap_or_default(),
        format!("link(0) {}", hex(&link0)),
    );

    let dir = match std::env::var("DT35_VECTOR_OUT") {
        Ok(raw) if !raw.is_empty() => {
            let dir = PathBuf::from(raw);
            let _ = fs::remove_dir_all(&dir);
            dir
        }
        _ => scratch("vectors").join("f1"),
    };
    let mut writer = HistoryWriter::create(&dir, F1, alice_key)
        .unwrap_or_else(|e| harness_error("create", format!("{e:?}")));
    let i1 = writer.capture(entry1(&f), &f.pre1);
    let i2 = writer.capture(entry2(&f), &f.pre2);
    let cp = writer.checkpoint(&context(&f));
    let wrote = matches!(i1, Ok(Some(1))) && matches!(i2, Ok(Some(2))) && matches!(cp, Ok(Some(2)));
    c.check(
        "VEC-WRITE",
        wrote,
        format!("capture 1 {i1:?}, capture 2 {i2:?}, checkpoint {cp:?}"),
    );

    let records = read(&dir.join("records.jsonl")).unwrap_or_default();
    let want = x["records_jsonl"].as_str().unwrap_or_default().as_bytes();
    c.check(
        "VEC-RECORDS",
        records == want && records.len() == 2104 && hex(&sha(&records)) == NOTE_RECORDS_SHA,
        format!(
            "{} bytes, sha256 {}, equal to the script's: {}",
            records.len(),
            hex(&sha(&records)),
            records == want
        ),
    );
    let checkpoint = read(&dir.join("checkpoint-2.bin")).unwrap_or_default();
    let want = unhex(x["checkpoint_hex"].as_str().unwrap_or_default());
    c.check(
        "VEC-CKPT",
        checkpoint == want
            && checkpoint.len() == 365
            && hex(&sha(&checkpoint)) == NOTE_CHECKPOINT_SHA,
        format!(
            "{} bytes, digest {}, equal to the script's: {}",
            checkpoint.len(),
            hex(&sha(&checkpoint)),
            checkpoint == want
        ),
    );
    let sig = read(&dir.join("checkpoint-2.sig")).unwrap_or_default();
    c.check(
        "VEC-SIG",
        hex(&sig) == NOTE_SIG && hex(&sig) == x["checkpoint_sig"].as_str().unwrap_or_default(),
        format!("{} bytes: {}", sig.len(), hex(&sig)),
    );
    println!("DT.35 VECTOR FILES {}", dir.display());
    c.finish();
}

// -----------------------------------------------------------------------------
// MIS: a preimage at deliver that differs from the attested one
// -----------------------------------------------------------------------------

#[test]
fn dt35_capture_mismatch() {
    let mut c = Checks::new("MIS");
    let x = expected();
    let f = fixture();
    let dir = scratch("mismatch").join("f1");
    let mut writer = HistoryWriter::create(&dir, F1, test_key("dt-alice"))
        .unwrap_or_else(|e| harness_error("create", format!("{e:?}")));

    let first = writer.capture(entry1(&f), &f.pre1);
    c.check(
        "MIS-HEALTHY",
        matches!(first, Ok(Some(1))) && !writer.is_broken(),
        format!("equal preimages: {first:?}, broken {}", writer.is_broken()),
    );

    // The preimage recomputed at deliver differs from the attested one in
    // one operation byte (the byte the script's H1 flips).
    let mut at_deliver = f.pre2.clone();
    let k = at_deliver.len() - 3;
    at_deliver[k] ^= 0x01;
    let second = writer.capture(entry2(&f), &at_deliver);
    let records = read(&dir.join("records.jsonl")).unwrap_or_default();
    let line1 = x["records_jsonl"]
        .as_str()
        .unwrap_or_default()
        .split_inclusive('\n')
        .next()
        .unwrap_or_default()
        .as_bytes()
        .to_vec();
    c.check(
        "MIS-NORECORD",
        matches!(second, Ok(None)) && records == line1,
        format!(
            "capture answered {second:?}; records.jsonl {} bytes, equal to record 1's line alone: {}",
            records.len(),
            records == line1
        ),
    );
    let kept = read(&dir.join("capture-mismatch-2.bin"));
    c.check(
        "MIS-ATTESTED",
        kept.as_deref() == Some(f.pre2.as_slice()),
        match &kept {
            Some(bytes) => format!(
                "capture-mismatch-2.bin {} bytes, the attested preimage: {}, the one at deliver: {}",
                bytes.len(),
                bytes == &f.pre2,
                bytes == &at_deliver
            ),
            None => "no capture-mismatch-2.bin".to_owned(),
        },
    );
    c.check(
        "MIS-BROKEN",
        writer.is_broken(),
        format!("is_broken {}", writer.is_broken()),
    );

    // Capture for the log stays stopped at index 1, even for equal bytes.
    let third = writer.capture(entry2(&f), &f.pre2);
    let after = read(&dir.join("records.jsonl")).unwrap_or_default();
    c.check(
        "MIS-STOPPED",
        matches!(third, Ok(None)) && after == line1,
        format!(
            "a later equal capture answered {third:?}; records.jsonl unchanged: {}",
            after == line1
        ),
    );

    // No later checkpoint covers the log.
    let cp = writer.checkpoint(&context(&f));
    let files = checkpoint_files(&dir);
    c.check(
        "MIS-NOCKPT",
        matches!(cp, Ok(None)) && files.is_empty(),
        format!("checkpoint answered {cp:?}; checkpoint files {files:?}"),
    );
    c.finish();
}
