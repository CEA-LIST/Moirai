//! The inline tests of `governance::hash` at 388715b (akira/detune-component),
//! ported by DT.164a1 onto 356242b's API. Oracle file: `hash.rs` declares it as
//! `#[cfg(test)] mod tests;`, so the names stay `governance::hash::tests::*`.
//! Spec: cea-cdrt-knowledge/spec/items/DT.164a1.md.

use super::*;

#[test]
fn ordering_is_lexicographic_over_the_bytes() {
    let mut low = [0u8; HASH_LEN];
    low[0] = 1;
    let mut high = [0u8; HASH_LEN];
    high[0] = 2;
    // The tie-break says "lowest hash", so this ordering is a specified
    // rule: a change here changes an arbitration outcome.
    assert!(Hash::from_bytes(low) < Hash::from_bytes(high));

    let mut late = [0u8; HASH_LEN];
    late[HASH_LEN - 1] = 1;
    assert!(Hash::from_bytes([0u8; HASH_LEN]) < Hash::from_bytes(late));
}

#[test]
fn display_is_the_full_width_and_debug_is_not() {
    let hash = Hash::from_bytes([0xab; HASH_LEN]);
    assert_eq!(hash.to_string().len(), HASH_LEN * 2);
    assert_eq!(hash.short(), "abababab");
}

#[cfg(feature = "serde")]
#[test]
fn a_hash_costs_46_json_bytes_and_survives_the_round_trip() {
    let hash = Hash::from_bytes([0x7f; HASH_LEN]);
    let json = serde_json::to_string(&hash).expect("a hash serializes");
    // 44 base64 characters plus two quotes. The number is asserted rather
    // than described because the gref budget is computed from it.
    assert_eq!(json.len(), 46, "{json}");
    let back: Hash = serde_json::from_str(&json).expect("a hash deserializes");
    assert_eq!(back, hash);
}

#[cfg(feature = "serde")]
#[test]
fn a_hash_of_the_wrong_width_is_refused_rather_than_padded() {
    let short = serde_json::to_string("AAAA").expect("a string serializes");
    assert!(serde_json::from_str::<Hash>(&short).is_err());
}

#[cfg(feature = "serde")]
#[test]
fn a_hash_survives_the_two_encodings_a_borrowed_str_cannot_accept() {
    // Both are valid JSON for the same hash, and neither yields a borrowed
    // `&str`: a reader has no contiguous buffer to borrow from, and an
    // escape forces the deserializer to build an owned string. A codec that
    // demanded `&'de str` refused both, which made the wire format
    // non-interoperable with itself.
    let hash = Hash::from_bytes([0x7f; HASH_LEN]);
    let json = serde_json::to_string(&hash).expect("a hash serializes");

    let from_reader: Hash =
        serde_json::from_reader(json.as_bytes()).expect("a reader carries a hash");
    assert_eq!(from_reader, hash);

    let escaped = json.replacen('f', "\\u0066", 1);
    assert_ne!(escaped, json, "the fixture has to contain the character");
    let from_escape: Hash =
        serde_json::from_str(&escaped).expect("an escaped encoding carries a hash");
    assert_eq!(from_escape, hash);
}
