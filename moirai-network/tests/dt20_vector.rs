//! DT.20 oracle, the statement's exact bytes (vault `spec/items/DT.20.md`,
//! clause 1; note 28 section 3.4): the implementation's statement writer
//! reproduces the vector `dt28_vectors.py` revision 3 computes (SHA-256
//! `5305196e…`), from the same inputs, and writes the heads and the frontier
//! canonically whatever order it is handed them in.
//!
//! Ground truth: the vector's bytes and dt-alice's signature, pinned below from
//! the script's `--json` output (`transfer_statement_hex`,
//! `transfer_signature`), and the oracle's own writer (`Statement::encode`),
//! which must reproduce them first (a premise). The vector's keys are the
//! script's test keys (Ed25519 from SHA-256 of `cea-crdt/detune-test-seed/`
//! and the name), not the phrase keys of the scenarios.
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-network --test dt20_vector -- --test-threads=1 --show-output
//! ```

mod dt20_common;

use dt20_common::*;
use moirai_network::state_transfer::TransferStatement;

/// `transfer_statement_hex` of `dt28_vectors.py` revision 3 (459 bytes).
const VECTOR_HEX: &str = "6d6f697261692f73746174652d7472616e736665722f76310001ad56578e70df5873a2d51ba8055c2bce8a3bbd4a132f80a461fb2d7c4d58570cfcdaf72d142c59255e95b7e7a13cf0641aa92cd606ded2b9f0385409c13c54af83f6f7c759eceef99b77d4adbcfbb1b25d08f5ea18a614e564e7d50f9b9bbd200000002530663165326433633462356136393738383739366135623463336432653166305f6a736f6eb3ee4308f9789314083f42e4798718e2f5d9c0961acf290c39317798eeafa5c75a4cd1f461071cce1030032b1a29b79d56feb664d00c496813823122e2c7234b0000000258bf57ed4d987a5c58d98705666ad7365df44311675a50eb8bb5f63c66da04f5df4dc52af1721403c9709c69bbed56ab61d44e035cd587a20aafe2d545612ddf000000028e3f068fe07470ef3130c734fbaa0378dbc749de1d64614724987e4ce95e63d50000000000000005fcdaf72d142c59255e95b7e7a13cf0641aa92cd606ded2b9f0385409c13c54af0000000000000009f412a29ad184c7d3bceb43f4aa95464bd271f7af02a3bdfd1730e3a44cfeec1900000000000000238b09a60c3da42aa72b90761d5c3d78897aa8aca8b002ec39c3ab75b52cd0776b000000000000002b";

/// `transfer_signature`: dt-alice's test key over the vector.
const VECTOR_SIGNATURE: &str = "c72909964eec098e74130aceb8bf35ca4decfa7b0bd1112de8d1c20c381861beffb5ff4a88cb1d7c41a32c2b2db8c398b95cd2bdb9d6ec16cc62ed97b88cb400";

/// dt-alice's test key, as the script asserts it.
const VECTOR_ALICE: &str = "fcdaf72d142c59255e95b7e7a13cf0641aa92cd606ded2b9f0385409c13c54af";

/// The script's inputs (`main`, "DT.20 transfer statement").
fn vector_fields() -> Statement {
    let alice = *vector_key("dt-alice").public().as_bytes();
    let bob = *vector_key("dt-bob").public().as_bytes();
    let jo = *vector_key("dt-jo").public().as_bytes();
    Statement {
        requester: jo,
        donor: alice,
        nonce: sha256(b"cea-crdt/detune-test-nonce/1"),
        log_id: "0f1e2d3c4b5a69788796a5b4c3d2e1f0_json".to_owned(),
        rules: id_bytes("b3ee4308f9789314083f42e4798718e2f5d9c0961acf290c39317798eeafa5c7"),
        session: sha256(b"cea-crdt/detune-test-genesis"),
        heads: vec![
            sha256(b"cea-crdt/detune-test-head/1"),
            sha256(b"cea-crdt/detune-test-head/2"),
        ],
        frontier: vec![(alice, 9), (bob, 5)],
        snapshot_sha: sha256(br#"{"synthetic":"dt20 snapshot bytes"}"#),
        snapshot_len: br#"{"synthetic":"dt20 snapshot bytes"}"#.len() as u64,
        log_sha: sha256(br#"{"synthetic":"dt20 uncompressed log bytes"}"#),
        log_len: br#"{"synthetic":"dt20 uncompressed log bytes"}"#.len() as u64,
    }
}

fn implementation(fields: &Statement) -> Vec<u8> {
    TransferStatement {
        requester: fields.requester,
        donor: fields.donor,
        nonce: fields.nonce,
        log_id: fields.log_id.clone(),
        rules_digest: fields.rules,
        session: fields.session,
        donor_heads: fields.heads.clone(),
        frontier: fields.frontier.clone(),
        snapshot_sha256: fields.snapshot_sha,
        snapshot_len: fields.snapshot_len,
        log_sha256: fields.log_sha,
        log_len: fields.log_len,
    }
    .to_bytes()
}

#[test]
fn dt20_vec_the_statement_writer_reproduces_the_vector() {
    let mut c = Case::new("vec");
    let pinned = unhex(VECTOR_HEX).unwrap_or_else(|| stop("vec", "the pinned vector is hex"));
    let signature: [u8; 64] = unhex(VECTOR_SIGNATURE)
        .and_then(|b| b.try_into().ok())
        .unwrap_or_else(|| stop("vec", "the pinned signature is 64 bytes"));

    // Premises: the keys are the script's, the oracle's writer reproduces the
    // script's bytes, and dt-alice's pinned signature verifies over them.
    let alice = vector_key("dt-alice");
    if hex(alice.public().as_bytes()) != VECTOR_ALICE {
        stop("vec", "dt-alice's test key is the script's");
    }
    let fields = vector_fields();
    if fields.encode() != pinned || pinned.len() != 459 {
        stop(
            "vec",
            format!(
                "the oracle's writer reproduces the script's 459 bytes: {} bytes, equal {}",
                fields.encode().len(),
                fields.encode() == pinned
            ),
        );
    }
    if alice.sign(&pinned).to_bytes() != signature {
        stop(
            "vec",
            "dt-alice's test key signs the vector into the pinned signature",
        );
    }
    let mut cross = MODEL_V2_DOMAIN.to_vec();
    cross.extend_from_slice(&pinned[TRANSFER_DOMAIN.len()..]);
    if alice.public().verify(
        &cross,
        &moirai_governance::Signature::from_bytes(&signature),
    ) {
        stop(
            "vec",
            "the statement's signature must not verify under the model domain (S10)",
        );
    }
    match Statement::decode(&pinned) {
        Ok(read) if read.encode() == pinned && read.nonce == fields.nonce => {}
        other => stop(
            "vec",
            format!("the oracle's reader reads the vector back: {other:?}"),
        ),
    }

    // VEC-1: the implementation's writer, from the same inputs.
    let written = implementation(&fields);
    c.check(
        "VEC-1-bytes",
        written == pinned,
        format!(
            "TransferStatement::to_bytes: {} bytes, equal to the vector: {}{}",
            written.len(),
            written == pinned,
            if written == pinned {
                String::new()
            } else {
                format!("; got {}", hex(&written))
            }
        ),
    );

    // VEC-2: the heads and the frontier handed over in descending order, with
    // a duplicate head and a zero frontier entry, give the same bytes.
    let mut shuffled = fields.clone();
    shuffled.heads.reverse();
    shuffled.heads.push(shuffled.heads[0]);
    shuffled.frontier.reverse();
    shuffled
        .frontier
        .push((*vector_key("dt-carol").public().as_bytes(), 0));
    let written = implementation(&shuffled);
    c.check(
        "VEC-2-canonical",
        written == pinned,
        format!(
            "heads reversed with a duplicate, frontier reversed with a zero entry: equal to the vector: {}",
            written == pinned
        ),
    );

    // VEC-3: a field changed changes the bytes where the note puts it (the
    // writer is not a constant).
    let mut other = fields.clone();
    other.log_len += 1;
    let written = implementation(&other);
    c.check(
        "VEC-3-field",
        written.len() == pinned.len()
            && written[..pinned.len() - 8] == pinned[..pinned.len() - 8]
            && written[pinned.len() - 8..] != pinned[pinned.len() - 8..],
        "the log length changed changes the last eight bytes and nothing else",
    );
    c.report(
        "VEC-signature",
        format!("dt-alice's test signature over the vector: {VECTOR_SIGNATURE}"),
    );
    c.finish();
}
