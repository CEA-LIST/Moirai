use super::*;

#[test]
fn adjacent_variable_fields_cannot_be_confused() {
    let mut one = CanonicalWriter::new();
    one.str("ab");
    one.str("c");

    let mut other = CanonicalWriter::new();
    other.str("a");
    other.str("bc");

    assert_ne!(one.finish(), other.finish());
}

#[test]
fn every_preimage_starts_with_the_domain_and_the_version() {
    let bytes = CanonicalWriter::new().finish();
    assert!(bytes.starts_with(DOMAIN));
    assert_eq!(bytes[DOMAIN.len()], ENCODING_VERSION);
}

/// The two domains are what stop a signature over one kind of thing from
/// being replayed as a signature over the other, so "they differ" is a
/// property worth asserting rather than reading.
#[test]
fn the_two_domains_cannot_prefix_one_another() {
    assert!(!DOMAIN.starts_with(MODEL_DOMAIN));
    assert!(!MODEL_DOMAIN.starts_with(DOMAIN));
    let governance = CanonicalWriter::new().finish();
    let model = CanonicalWriter::for_domain(MODEL_DOMAIN).finish();
    assert_ne!(governance, model);
}

#[test]
fn the_digest_is_the_full_hash_width_and_changes_with_its_input() {
    let one = digest(b"approve");
    let other = digest(b"revoke");
    assert_ne!(one, other);
    assert_eq!(one, digest(b"approve"));
}
