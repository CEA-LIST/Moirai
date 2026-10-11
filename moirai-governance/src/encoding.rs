//! The deterministic byte encoding that governance operations are signed and
//! hashed over.

use moirai_protocol::governance::hash::Hash;
use sha2::{Digest as _, Sha256};

/// Version byte of the encoding below.
///
/// Mixed into every preimage, so that a future change to the encoding produces
/// different hashes rather than two readings of the same bytes. A hash is an
/// identity here, and an identity that two versions of the code disagree about
/// is worse than one that fails to parse.
#[cfg(feature = "crypto")]
pub(crate) const ENCODING_VERSION: u8 = 1;

/// Version byte of the lite encoding, distinct from the signed one.
///
/// Bumped together with [`DOMAIN`] rather than relying on the domain alone,
/// because the two constants guard the same wall from different directions and
/// either one drifting back would be caught by the other.
#[cfg(not(feature = "crypto"))]
pub(crate) const ENCODING_VERSION: u8 = 2;

/// Domain separator for governance preimages.
///
/// Nothing else in the system hashes anything today, and this is the cheap
/// insurance that keeps it that way: a byte string signed as a governance
/// operation can never be reinterpreted as a signed model operation once M3
/// adds those, because the two preimages cannot start with the same bytes.
#[cfg(feature = "crypto")]
pub(crate) const DOMAIN: &[u8] = b"moirai/governance/v1\0";

/// Domain separator for *unsigned* governance preimages — the D2-lite build.
///
/// A distinct domain, so that no lite operation, genesis or session id can ever
/// hash equal to a signed counterpart: a lite node and a full node therefore
/// cannot silently join one session, and a mixed deployment fails loudly at the
/// session id instead of limping into cross-mode gref resolution. This is the
/// L-A6 safety property, and it is deliberately scoped to the governance
/// domain: [`MODEL_DOMAIN`] is shared by both builds, because the governance
/// wall alone already keeps the modes apart and the fence's survivor tie wants
/// one name per model operation, not two.
#[cfg(not(feature = "crypto"))]
pub(crate) const DOMAIN: &[u8] = b"moirai/governance-lite/v1\0";

/// Domain separator for model-operation preimages.
///
/// The other half of the insurance the paragraph above promised, now that model
/// operations are signed too. The two preimages differ in their first bytes, so
/// a signature over a model operation can never be replayed as a signature over
/// a governance operation — which would otherwise be a way to turn a writer's
/// ordinary work into an admission it never authored.
pub(crate) const MODEL_DOMAIN: &[u8] = b"moirai/model/v1\0";

/// Domain separator for the destination-bound model preimage (note 28 section
/// 2.2, DT.18; exercised by DT.12a on the event path).
///
/// The sixteen bytes every model signature and every model digest a governed
/// `Tcsb` makes or checks begins with. Field 2 of that preimage is the log id
/// of the `Tcsb` that issues or receives the operation, so an operation
/// re-addressed to a sibling log does not verify there. [`MODEL_DOMAIN`] stays
/// for the log-id-less entry points the older callers use; no replica builds a
/// v1 preimage or tries one as a fallback.
pub(crate) const MODEL_V2_DOMAIN: &[u8] = b"moirai/model/v2\0";

/// The encoding byte of the destination-bound model preimage: `1` in the
/// crypto and the lite builds alike (note 28 section 2.2), where
/// [`ENCODING_VERSION`] differs between them.
pub(crate) const MODEL_V2_ENCODING_VERSION: u8 = 1;

/// An append-only buffer that writes values in a self-delimiting form.
///
/// # Why not `serde_json`, which is already in the workspace
///
/// Because a signature is over bytes, and JSON has more than one encoding of
/// the same value: key order, whitespace, integer formatting and string escapes
/// are all free. Two replicas that serialise the same operation and get
/// different bytes would produce different hashes for one operation, which
/// would show up as a phantom equivocation in the void rule — the failure would
/// look like a Byzantine member rather than like a formatting bug.
///
/// # Self-delimiting
///
/// Every variable-length value is written with its length in front. Without
/// that, `("ab", "c")` and `("a", "bc")` encode identically, and an attacker who
/// can choose two adjacent fields chooses what an operation says.
#[derive(Debug, Default)]
pub(crate) struct CanonicalWriter {
    buf: Vec<u8>,
}

impl CanonicalWriter {
    /// Start a governance preimage: the domain separator and the encoding
    /// version, always first and always in this order.
    pub(crate) fn new() -> Self {
        Self::for_domain(DOMAIN)
    }

    /// Start a preimage under an explicit domain separator.
    ///
    /// Two domains exist, [`DOMAIN`] and [`MODEL_DOMAIN`], and the separator is
    /// the first thing in the buffer precisely so that no reader has to get to
    /// the end to know which kind of thing it is holding.
    pub(crate) fn for_domain(domain: &[u8]) -> Self {
        Self::for_domain_version(domain, ENCODING_VERSION)
    }

    /// Start a preimage under an explicit domain separator and an explicit
    /// encoding byte, for a domain whose byte does not follow the build
    /// ([`MODEL_V2_DOMAIN`]).
    pub(crate) fn for_domain_version(domain: &[u8], version: u8) -> Self {
        let mut writer = Self {
            buf: Vec::with_capacity(128),
        };
        writer.raw(domain);
        writer.u8(version);
        writer
    }

    /// A single byte: a variant tag, a role, a boolean.
    pub(crate) fn u8(&mut self, value: u8) {
        self.buf.push(value);
    }

    /// A 16-bit value, big-endian, so the bytes do not depend on the host.
    pub(crate) fn u16(&mut self, value: u16) {
        self.buf.extend_from_slice(&value.to_be_bytes());
    }

    /// A 64-bit value, big-endian.
    ///
    /// Sequence numbers and Lamport stamps are `usize` in the model plane, and
    /// they are widened to sixty-four bits here rather than written at native
    /// width: a preimage that meant different bytes on a 32-bit replica would be
    /// a signature two honest peers disagree about.
    pub(crate) fn u64(&mut self, value: u64) {
        self.buf.extend_from_slice(&value.to_be_bytes());
    }

    /// A fixed-width value whose length is known from its position: a key, a
    /// hash. No length prefix, because there is nothing to delimit.
    pub(crate) fn fixed(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    /// A variable-length byte string, length-prefixed.
    pub(crate) fn bytes(&mut self, bytes: &[u8]) {
        // A governance operation that needed four gigabytes of anything would
        // be a bug long before it reached here, so the cast is safe in fact;
        // saturating rather than truncating means a hypothetical overlong value
        // produces a wrong hash that fails to verify, instead of a hash that
        // silently agrees with a shorter one.
        let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
        self.buf.extend_from_slice(&len.to_be_bytes());
        self.buf.extend_from_slice(bytes);
    }

    /// A string, length-prefixed, as UTF-8.
    pub(crate) fn str(&mut self, value: &str) {
        self.bytes(value.as_bytes());
    }

    /// A hash, fixed width.
    pub(crate) fn hash(&mut self, value: &Hash) {
        self.fixed(value.as_bytes());
    }

    /// The length of a sequence that follows, so the sequence is
    /// self-delimiting.
    ///
    /// Saturating for the reason [`CanonicalWriter::bytes`] saturates: a
    /// hypothetical overlong sequence produces a wrong hash that fails to
    /// verify, rather than one that silently agrees with a shorter one.
    pub(crate) fn count(&mut self, len: usize) {
        let len = u32::try_from(len).unwrap_or(u32::MAX);
        self.buf.extend_from_slice(&len.to_be_bytes());
    }

    /// A list of hashes: the count, then the hashes in the order given.
    ///
    /// The caller owes the canonical order. Predecessor lists are sorted and
    /// deduplicated before they reach an operation, for the same reason a gref
    /// is: a set has no order, and a signature over one must not depend on the
    /// order a collection happened to iterate in.
    pub(crate) fn hashes(&mut self, values: &[Hash]) {
        self.count(values.len());
        for value in values {
            self.hash(value);
        }
    }

    /// The bytes written so far.
    pub(crate) fn finish(self) -> Vec<u8> {
        self.buf
    }

    /// Append bytes with no framing at all. Private, because the only thing
    /// that may legitimately do this is the fixed-width header.
    fn raw(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }
}

/// Something that can write itself into a preimage.
///
/// A trait rather than a set of free functions so that adding a field to a
/// policy value is one edit in one place, next to the field.
pub(crate) trait Canonical {
    /// Append this value's canonical bytes.
    fn write_canonical(&self, out: &mut CanonicalWriter);
}

/// SHA-256 of a preimage, which is the identity of the operation it encodes.
pub(crate) fn digest(preimage: &[u8]) -> Hash {
    let mut hasher = Sha256::new();
    hasher.update(preimage);
    Hash::from_bytes(hasher.finalize().into())
}

#[cfg(test)]
mod tests {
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
}
