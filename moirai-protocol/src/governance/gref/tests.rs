//! The inline tests of `governance::gref` at 388715b (akira/detune-component),
//! ported by DT.164a1 onto 356242b's API. Oracle file: `gref.rs` declares it as
//! `#[cfg(test)] mod tests;`, so the names stay `governance::gref::tests::*`.
//! Spec: cea-cdrt-knowledge/spec/items/DT.164a1.md.

use super::*;
use crate::governance::hash::{HASH_LEN, Hash};

fn head(tag: u8) -> Hash {
    Hash::from_bytes([tag; HASH_LEN])
}

#[test]
fn two_writers_holding_one_head_set_produce_one_gref() {
    // The signature covers these bytes, so iteration order at the writer
    // must not reach them.
    let one = Gref::new(vec![head(3), head(1), head(2)]);
    let other = Gref::new(vec![head(2), head(3), head(1)]);
    assert_eq!(one, other);
    assert_eq!(one.heads(), &[head(1), head(2), head(3)]);
}

#[test]
fn a_repeated_head_is_named_once() {
    let gref = Gref::new(vec![head(1), head(1), head(2)]);
    assert_eq!(gref.len(), 2);
}

#[test]
fn membership_answers_both_directions_of_lag() {
    let gref = Gref::new(vec![head(1), head(2)]);
    assert!(gref.contains(&head(1)));
    assert!(!gref.contains(&head(9)));
}

#[test]
fn the_default_gref_declares_no_context() {
    assert!(Gref::default().is_empty());
    assert_eq!(Gref::default(), Gref::empty());
}

#[cfg(feature = "serde")]
#[test]
fn a_single_head_gref_costs_48_json_bytes() {
    let gref = Gref::new(vec![head(0x7f)]);
    let json = serde_json::to_string(&gref).expect("a gref serializes");
    // 46 for the hash, two for the brackets. The D2 evaluation's
    // falsification threshold is a mean of 64, so one head fits and two do
    // not; that arithmetic starts here.
    assert_eq!(json.len(), 48, "{json}");
    let back: Gref = serde_json::from_str(&json).expect("a gref deserializes");
    assert_eq!(back, gref);
}

#[cfg(feature = "serde")]
#[test]
fn a_gref_from_the_wire_is_put_back_into_canonical_form() {
    // The bytes a peer sends, not the bytes this crate would have produced:
    // out of order and with a repeat. `contains` is a binary search, so a
    // gref that kept this order would answer wrongly about its own heads.
    let wire =
        serde_json::to_string(&vec![head(3), head(1), head(1)]).expect("a head list serializes");
    let gref: Gref = serde_json::from_str(&wire).expect("a gref deserializes");

    assert_eq!(gref.heads(), &[head(1), head(3)]);
    assert!(gref.contains(&head(3)));
    assert_eq!(gref, Gref::new(vec![head(1), head(3)]));
}

#[cfg(feature = "serde")]
#[test]
fn a_gref_above_the_head_ceiling_is_refused_at_the_codec() {
    let oversized: Vec<Hash> = (0..=MAX_GREF_HEADS)
        .map(|i| {
            let mut bytes = [0u8; HASH_LEN];
            bytes[..8].copy_from_slice(&(i as u64).to_be_bytes());
            Hash::from_bytes(bytes)
        })
        .collect();
    let wire = serde_json::to_string(&oversized).expect("a head list serializes");
    assert!(serde_json::from_str::<Gref>(&wire).is_err());
}
