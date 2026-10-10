//! A content hash, held as data.

use std::fmt::{Debug, Display, Formatter, Result as FmtResult};

#[cfg(feature = "test_utils")]
use deepsize::DeepSizeOf;

/// Length in bytes of every hash this system names an object by.
///
/// SHA-256 rather than BLAKE3, and thirty-two bytes rather than sixteen or
/// sixty-four, because that is the width the gref size arithmetic assumes: one
/// base64-encoded head is 44 characters, so a single-head gref is 48 bytes of
/// JSON, and the D2 evaluation's falsification threshold is a mean of 64. A
/// wider hash would fail that threshold on encoding alone.
pub const HASH_LEN: usize = 32;

/// The 32-byte identity of a governance operation.
///
/// # Why a newtype and not `[u8; 32]`
///
/// Two reasons, both about mistakes the compiler can then catch. A raw array
/// is interchangeable with a public key, a signature prefix or a seed, all of
/// which are also thirty-two bytes and none of which are hashes. And the
/// ordering below is load-bearing rather than incidental: D2's arbitration
/// breaks whatever the policy leaves tied by *lowest hash*, so `Ord` on this
/// type is a specified rule and not a convenience, and it deserves a name that
/// says so.
///
/// # Ordering
///
/// Lexicographic over the bytes, which is the total order the tie-break means.
/// It is deterministic across replicas and architectures because it never
/// touches native endianness.
///
/// # Text forms
///
/// Two, deliberately, because they answer different questions.
/// [`Display`] is lowercase hexadecimal: 64 characters, the form a human reads
/// in a log line, available whatever features are enabled. The `serde`
/// representation is standard base64: 44 characters, the form that travels,
/// chosen because hexadecimal would put a single-head gref at 66 bytes of JSON
/// and the evaluation threshold is 64.
///
/// [`Debug`] prints a truncated hexadecimal prefix, because a `Debug` of a DAG
/// full of full-width hashes is unreadable and every one of the crate's own
/// error messages carries one.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "test_utils", derive(DeepSizeOf))]
pub struct Hash([u8; HASH_LEN]);

impl Hash {
    /// Wrap thirty-two bytes that a hash function has already produced.
    ///
    /// Deliberately not `From<[u8; HASH_LEN]>`: this crate computes no hashes,
    /// so every call is a deserialization or a hand-built test fixture, and
    /// both read better when they say the word.
    pub const fn from_bytes(bytes: [u8; HASH_LEN]) -> Self {
        Self(bytes)
    }

    /// The bytes, for a signer, a hasher or a wire encoder in another crate.
    pub const fn as_bytes(&self) -> &[u8; HASH_LEN] {
        &self.0
    }

    /// The first eight hexadecimal characters, for log lines and error text.
    ///
    /// Not an identity: prefixes collide, and nothing in the delivery path may
    /// compare them. It exists so that a `Debug` of a governance DAG is
    /// readable.
    pub fn short(&self) -> String {
        use std::fmt::Write as _;

        self.0[..4]
            .iter()
            .fold(String::with_capacity(8), |mut out, byte| {
                // Writing into the buffer rather than pushing a `format!` keeps
                // this to one allocation instead of one per byte.
                let _ = write!(out, "{byte:02x}");
                out
            })
    }
}

impl Display for Hash {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        for byte in &self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl Debug for Hash {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "Hash({}…)", self.short())
    }
}

/// Base64 rather than an array of thirty-two JSON numbers, and the difference
/// is not cosmetic: derived, a `Hash` encodes as `[143,7,255,…]`, which is
/// between 65 and 129 bytes for the same thirty-two, against 46 with quotes
/// here. The gref that carries it is on every model operation, so this is the
/// hot path's byte budget rather than a formatting preference.
#[cfg(feature = "serde")]
mod serde_impl {
    use std::borrow::Cow;

    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};

    use super::{HASH_LEN, Hash};

    impl Serialize for Hash {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            serializer.serialize_str(&STANDARD.encode(self.0))
        }
    }

    impl<'de> Deserialize<'de> for Hash {
        /// `Cow<'de, str>` rather than `&'de str`, and the difference is not
        /// stylistic: a borrowed `&str` can only be produced by a deserializer
        /// whose input is one contiguous in-memory buffer with no escapes in it.
        /// `serde_json::from_reader` never satisfies that, and neither does a
        /// payload in which a conforming peer spelled a base64 character as a
        /// `\u` escape — so a hash that this crate itself serialized could come
        /// back as a type error rather than as a hash. A `Hash` rides inside
        /// every `Gref` on the model wire and inside every `StateSnapshot`, so
        /// the receive path has to accept both shapes.
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            let encoded = <Cow<'de, str>>::deserialize(deserializer)?;
            let encoded = encoded.as_ref();
            let bytes = STANDARD.decode(encoded).map_err(D::Error::custom)?;
            let bytes: [u8; HASH_LEN] = bytes.try_into().map_err(|v: Vec<u8>| {
                D::Error::custom(format!("expected {HASH_LEN} hash bytes, got {}", v.len()))
            })?;
            Ok(Hash(bytes))
        }
    }
}

#[cfg(test)]
mod tests {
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
}
