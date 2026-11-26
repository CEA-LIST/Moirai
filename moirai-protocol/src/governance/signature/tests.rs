//! The inline tests of `governance::signature` at 388715b (akira/detune-component),
//! ported by DT.164a1 onto 356242b's API. Oracle file: `signature.rs` declares it as
//! `#[cfg(test)] mod tests;`, so the names stay `governance::signature::tests::*`.
//! Spec: cea-cdrt-knowledge/spec/items/DT.164a1.md.

use super::*;

fn signature() -> EventSignature {
    EventSignature::from_parts([0x11; AUTHOR_LEN], [0x22; EVENT_SIGNATURE_LEN])
}

#[test]
fn the_default_authorship_is_the_one_that_refuses() {
    // A path that forgets to authenticate must present the weakest claim,
    // not the strongest: the failure is then a refusal a test can see.
    assert_eq!(Authorship::default(), Authorship::Unproven);
    assert!(!Authorship::default().is_proven());
    assert!(!Authorship::default().is_refuted());
    assert!(Authorship::Proven.is_proven());
    assert!(Authorship::Refuted.is_refuted());
}

#[test]
fn debug_prints_a_prefix_of_each_half_and_not_the_whole() {
    let printed = format!("{:?}", signature());
    assert!(printed.contains("11111111"), "{printed}");
    assert!(printed.contains("22222222"), "{printed}");
    assert!(
        printed.len() < 64,
        "a signature per outbox entry has to stay readable: {printed}"
    );
}

#[cfg(feature = "serde")]
#[test]
fn a_signature_costs_130_json_bytes_and_survives_the_round_trip() {
    let json = serde_json::to_string(&signature()).expect("a signature serializes");
    // 128 base64 characters plus two quotes. Asserted rather than described,
    // because this is the per-operation wire cost model signing adds and the
    // evaluation reports it.
    assert_eq!(json.len(), 130, "{json}");
    let back: EventSignature = serde_json::from_str(&json).expect("it deserializes");
    assert_eq!(back, signature());
}

#[cfg(feature = "serde")]
#[test]
fn a_signature_of_the_wrong_width_is_refused_rather_than_padded() {
    let short = serde_json::to_string("AAAA").expect("a string serializes");
    assert!(serde_json::from_str::<EventSignature>(&short).is_err());
    let garbage = serde_json::to_string("not base64 at all!!").expect("a string serializes");
    assert!(serde_json::from_str::<EventSignature>(&garbage).is_err());
}

#[cfg(feature = "serde")]
#[test]
fn a_signature_survives_the_two_encodings_a_borrowed_str_cannot_accept() {
    let json = serde_json::to_string(&signature()).expect("a signature serializes");
    let from_reader: EventSignature =
        serde_json::from_reader(json.as_bytes()).expect("a reader carries a signature");
    assert_eq!(from_reader, signature());

    let escaped = json.replacen('I', "\\u0049", 1);
    assert_ne!(escaped, json, "the fixture has to contain the character");
    let from_escape: EventSignature =
        serde_json::from_str(&escaped).expect("an escaped encoding carries a signature");
    assert_eq!(from_escape, signature());
}
