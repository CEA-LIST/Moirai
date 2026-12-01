//! The principal type: who a governance decision is about.
//!
//! Under the `crypto` feature — full D2 — a principal *is* an Ed25519 public
//! key, and this module is one line: an alias for [`crate::key::PublicKey`], so
//! that the default build's types, encodings and orderings are exactly the
//! shipped ones. Under D2-lite the identity layer is stripped and a principal
//! reverts to an arbitrary non-empty string, which is what the gate compares
//! anyway — `GovPlane::writers` is a set of display strings in both modes.
//!
//! The two spellings never meet: the lite build bumps the governance encoding
//! domain (see `encoding.rs`), so a lite operation, genesis and session id can
//! never collide with a signed counterpart, and the difference in how the two
//! principal forms encode is behind that wall. Within each mode the `Ord` and
//! the canonical bytes are stable, which is all the fold ever asks of them.

#[cfg(feature = "gov-crypto")]
pub use crate::key::PublicKey as Principal;

#[cfg(feature = "gov-crypto")]
mod canonical_key {
    use crate::encoding::{Canonical, CanonicalWriter};
    use crate::key::PublicKey;

    /// The compressed key bytes, fixed width — byte-for-byte what every
    /// preimage wrote before this trait implementation existed, so the default
    /// build's hashes and signatures do not move.
    impl Canonical for PublicKey {
        fn write_canonical(&self, out: &mut CanonicalWriter) {
            out.fixed(self.as_bytes());
        }
    }
}

#[cfg(not(feature = "gov-crypto"))]
mod lite {
    use std::fmt::{Debug, Display, Formatter, Result as FmtResult};

    use crate::encoding::{Canonical, CanonicalWriter};

    /// A principal under D2-lite: an arbitrary, non-empty replica id string.
    ///
    /// # What this deliberately does not promise
    ///
    /// Nothing checks that a replica is the principal it claims to be — there
    /// is no key behind the string, so authorship of every operation is a
    /// claim, never a proof. That is the design's stated first limit, and it is
    /// acceptable only inside a closed deployment of mutually trusting
    /// replicas. Two replicas configured with one string are one principal and
    /// nothing can tell them apart, where the full build at least made a shared
    /// seed a checkable property.
    ///
    /// # Why non-empty
    ///
    /// An empty replica id is what a misconfigured rig passes through
    /// (`FOO=""`), and under lite the id *is* the whole identity: admitting the
    /// empty string would hand every misconfigured replica in a cluster one
    /// shared principal, silently. Refusing it at the constructor is the lite
    /// analogue of the full build's empty-seed rule.
    #[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub struct Principal(String);

    impl Principal {
        /// Adopt a replica id string as a principal, refusing the empty string.
        pub fn new(id: impl Into<String>) -> Option<Self> {
            let id = id.into();
            if id.is_empty() { None } else { Some(Self(id)) }
        }

        /// Read a principal back out of its display form.
        ///
        /// The lite counterpart of `PublicKey::from_display_id`, and under lite
        /// the display form is the identity, so every non-empty string reads
        /// back. `None` for the empty string, for the constructor's reason.
        pub fn from_display_id(id: &str) -> Option<Self> {
            Self::new(id)
        }

        /// The display form of this identity, which under lite is the identity.
        ///
        /// The same name as `PublicKey::display_id` so the fold, the plane and
        /// the mask read one spelling in both modes.
        pub fn display_id(&self) -> String {
            self.0.clone()
        }
    }

    impl Canonical for Principal {
        /// Length-prefixed, because a lite principal is variable-width and two
        /// adjacent variable fields must not be confusable — the same rule
        /// `CanonicalWriter::bytes` states. The full build writes fixed key
        /// bytes instead; the encoding-domain bump keeps the two hash spaces
        /// apart, so the difference can never be observed across modes.
        fn write_canonical(&self, out: &mut CanonicalWriter) {
            // A signed preimage writes the key bytes instead (M1).
            #[cfg(all(feature = "signing", not(test)))]
            if out.key(&self.0) {
                return;
            }
            out.str(&self.0);
        }
    }

    /// A plain string on the wire, refusing the empty string on the way in for
    /// the constructor's reason: a frame is untrusted input, and a malformed
    /// one must become an error rather than a shared identity.
    mod codec {
        use std::borrow::Cow;

        use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};

        use super::Principal;

        impl Serialize for Principal {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(&self.0)
            }
        }

        impl<'de> Deserialize<'de> for Principal {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let id = <Cow<'de, str>>::deserialize(deserializer)?;
                Principal::new(id.as_ref())
                    .ok_or_else(|| D::Error::custom("a principal id cannot be empty"))
            }
        }
    }

    impl Display for Principal {
        fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
            f.write_str(&self.0)
        }
    }

    impl Debug for Principal {
        fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
            write!(f, "Principal({})", self.0)
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn the_empty_string_is_not_a_principal() {
            assert!(Principal::new("").is_none());
            assert!(Principal::from_display_id("").is_none());
            assert!(serde_json::from_str::<Principal>("\"\"").is_err());
        }

        #[test]
        fn a_lite_principal_round_trips_by_its_own_string() {
            let principal = Principal::new("replica-a").expect("non-empty");
            assert_eq!(principal.display_id(), "replica-a");
            let json = serde_json::to_string(&principal).expect("serializes");
            assert_eq!(
                serde_json::from_str::<Principal>(&json).expect("comes back"),
                principal
            );
        }
    }
}

#[cfg(not(feature = "gov-crypto"))]
pub use lite::Principal;
