//! GV.11 vector check (vault spec/items/GV.11.md): the transfer statement is the Detune line's, byte
//! for byte. The vector is dt28_vectors.py revision 3's (D moirai-network/tests/dt20_vector.rs at
//! d300ea1, computed in Python, independently of either workspace), its signature dt-alice's test
//! key's. The fields fed to the writer are cut out of the vector at the layout's fixed offsets.
//!
//! The entry points the spec fixes, in moirai_governance::model: TransferStatement (Detune's twelve
//! fields, to_bytes, from_bytes) and ModelSigner::sign_transfer(&TransferStatement) ->
//! Option<[u8; 64]>, None without a key and for a donor that is not the signer's key.
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-governance --test gv11_vector -- --test-threads=1
//! ```
#![cfg(feature = "signing")]

use moirai_governance::model::{ModelSigner, TransferStatement};
use moirai_governance::{PublicKey, ReplicaKeypair, Signature};

const VECTOR: &str = "6d6f697261692f73746174652d7472616e736665722f76310001ad56578e70df5873a2d51ba8055c2bce8a3bbd4a132f80a461fb2d7c4d58570cfcdaf72d142c59255e95b7e7a13cf0641aa92cd606ded2b9f0385409c13c54af83f6f7c759eceef99b77d4adbcfbb1b25d08f5ea18a614e564e7d50f9b9bbd200000002530663165326433633462356136393738383739366135623463336432653166305f6a736f6eb3ee4308f9789314083f42e4798718e2f5d9c0961acf290c39317798eeafa5c75a4cd1f461071cce1030032b1a29b79d56feb664d00c496813823122e2c7234b0000000258bf57ed4d987a5c58d98705666ad7365df44311675a50eb8bb5f63c66da04f5df4dc52af1721403c9709c69bbed56ab61d44e035cd587a20aafe2d545612ddf000000028e3f068fe07470ef3130c734fbaa0378dbc749de1d64614724987e4ce95e63d50000000000000005fcdaf72d142c59255e95b7e7a13cf0641aa92cd606ded2b9f0385409c13c54af0000000000000009f412a29ad184c7d3bceb43f4aa95464bd271f7af02a3bdfd1730e3a44cfeec1900000000000000238b09a60c3da42aa72b90761d5c3d78897aa8aca8b002ec39c3ab75b52cd0776b000000000000002b";
const SIGNATURE: &str = "c72909964eec098e74130aceb8bf35ca4decfa7b0bd1112de8d1c20c381861beffb5ff4a88cb1d7c41a32c2b2db8c398b95cd2bdb9d6ec16cc62ed97b88cb400";
const DOMAIN: &[u8] = b"moirai/state-transfer/v1\0";

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).expect("a hex constant"))
        .collect()
}

fn b32(v: &[u8], at: usize) -> [u8; 32] {
    v[at..at + 32].try_into().expect("32 bytes")
}

fn u64_at(v: &[u8], at: usize) -> u64 {
    u64::from_be_bytes(v[at..at + 8].try_into().expect("8 bytes"))
}

/// The vector's fields: a 37-byte log id at 126, two heads, two frontier entries.
fn fields(v: &[u8]) -> TransferStatement {
    assert_eq!(v.len(), 459, "GV11 HARNESS: the vector is 459 bytes");
    TransferStatement {
        requester: b32(v, 26),
        donor: b32(v, 58),
        nonce: b32(v, 90),
        log_id: String::from_utf8(v[126..163].to_vec()).expect("GV11 HARNESS: a log id"),
        rules_digest: b32(v, 163),
        session: b32(v, 195),
        donor_heads: vec![b32(v, 231), b32(v, 263)],
        frontier: vec![(b32(v, 299), u64_at(v, 331)), (b32(v, 339), u64_at(v, 371))],
        snapshot_sha256: b32(v, 379),
        snapshot_len: u64_at(v, 411),
        log_sha256: b32(v, 419),
        log_len: u64_at(v, 451),
    }
}

#[test]
fn gv11_the_statement_is_the_detune_vector() {
    let v = unhex(VECTOR);
    let statement = fields(&v);
    assert_eq!(statement.log_id, "0f1e2d3c4b5a69788796a5b4c3d2e1f0_json");
    assert_eq!(statement.to_bytes(), v, "the writer's bytes");
    assert_eq!(
        TransferStatement::from_bytes(&v)
            .expect("it reads")
            .to_bytes(),
        v,
        "read back and written"
    );

    let mut shuffled = fields(&v);
    shuffled.donor_heads.reverse();
    shuffled.donor_heads.push(b32(&v, 231));
    shuffled.frontier.reverse();
    shuffled.frontier.push(([7; 32], 0));
    assert_eq!(shuffled.to_bytes(), v, "heads and frontier are canonical");

    let mut other = fields(&v);
    other.log_len += 1;
    assert_ne!(other.to_bytes(), v, "the log length is written");

    let mut version = v.clone();
    version[25] = 2;
    let mut domain = v.clone();
    domain[0] ^= 1;
    let longer = [&v[..], &[0]].concat();
    for bad in [&version[..], &domain, &longer, &v[..458], &[]] {
        assert!(
            TransferStatement::from_bytes(bad).is_none(),
            "not a statement"
        );
    }
}

#[test]
fn gv11_the_signer_signs_its_own_statements_only() {
    let v = unhex(VECTOR);
    let alice = PublicKey::from_bytes(&b32(&v, 58), "dt-alice").expect("a key");
    let signature: [u8; 64] = unhex(SIGNATURE).try_into().expect("64 bytes");
    assert!(
        alice.verify(&fields(&v).to_bytes(), &Signature::from_bytes(&signature)),
        "dt-alice's signature verifies over the written bytes"
    );
    let mut model = b"moirai/model/v2\0".to_vec();
    model.extend_from_slice(&v[DOMAIN.len()..]);
    assert!(
        !alice.verify(&model, &Signature::from_bytes(&signature)),
        "and not under the model domain"
    );

    let key = ReplicaKeypair::from_phrase("gv11-signer");
    let mut mine = fields(&v);
    mine.donor = *key.key().as_bytes();
    let signed = ModelSigner::new(key.clone())
        .sign_transfer(&mine)
        .expect("its own statement is signed");
    assert!(
        key.key()
            .verify(&mine.to_bytes(), &Signature::from_bytes(&signed)),
        "over the statement's bytes"
    );
    assert!(ModelSigner::verifier().sign_transfer(&mine).is_none());
    assert!(
        ModelSigner::new(key).sign_transfer(&fields(&v)).is_none(),
        "another donor's statement"
    );
}
