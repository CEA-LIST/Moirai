//! NW.31z (vault spec/items/NW.31z.md): `metamodel_digest` is the 1251af7 value for every
//! descriptor fixture, read in file key order and with every object's keys reversed. Run plain,
//! this pins the values; run with `--features serde_json/preserve_order`, it pins that key order
//! cannot reach the digest whatever serde_json's map is.
#[path = "../../tests/nw31z/common.rs"]
mod common;

use moirai_semantics::metamodel_digest;

fn rows() -> Vec<(String, String)> {
    common::rows(env!("CARGO_MANIFEST_DIR"))
        .into_iter()
        .map(|(p, sha, _)| (p, sha))
        .collect()
}

#[test]
fn nw31z_metamodel_digest_is_the_1251af7_value_in_file_key_order() {
    let moved = common::moved(&rows(), metamodel_digest, false);
    assert!(
        moved.is_empty(),
        "{} of {} digests moved:\n{}",
        moved.len(),
        common::ROWS,
        moved.join("\n")
    );
}

#[test]
fn nw31z_metamodel_digest_is_the_1251af7_value_with_every_key_order_reversed() {
    let moved = common::moved(&rows(), metamodel_digest, true);
    assert!(
        moved.is_empty(),
        "{} of {} digests moved:\n{}",
        moved.len(),
        common::ROWS,
        moved.join("\n")
    );
}
