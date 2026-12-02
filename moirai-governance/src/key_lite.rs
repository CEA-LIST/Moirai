//! Test-only stand-ins for the stripped identity layer, so the retained test
//! suite compiles and runs under D2-lite with its text untouched.
//!
//! Compiled only under `cfg(all(test, not(feature = "gov-crypto")))`. Nothing here
//! ships: the lite build's real principal type is [`crate::Principal`], and
//! these are the "unsigned testkit constructors" the ablation plan's strip map
//! names — the same seeds the crypto tests use, deterministically mapped to
//! lite principals instead of to keys, so a carried-over test names the same
//! cast of characters in both modes and asserts the same things about them.

use std::fmt::Write as _;

use crate::principal::Principal;

/// Length in bytes of a test seed, matching the crypto build's constant so the
/// `[seed; SEED_LENGTH]` fixtures compile unchanged.
pub(crate) const SEED_LENGTH: usize = 32;

/// The lite principal type under the name the tests import.
pub(crate) type PublicKey = Principal;

/// A test author: the lite stand-in for the crypto build's keypair.
///
/// It holds no secret — under lite there is nothing to hold — only the
/// principal a seed names, so `keypair(n).public()` means the same replica in
/// both modes of the suite.
#[derive(Clone, Debug)]
pub(crate) struct ReplicaKeypair {
    principal: Principal,
}

impl ReplicaKeypair {
    /// The principal a seed names: the seed bytes, spelled as lowercase hex.
    ///
    /// Sixty-four characters, the same shape as a key's display id, so tests
    /// that reason about id width or feed ids through the interner behave
    /// alike in both modes.
    pub(crate) fn from_seed(seed: &[u8; SEED_LENGTH]) -> Self {
        let id = seed
            .iter()
            .fold(String::with_capacity(SEED_LENGTH * 2), |mut out, byte| {
                let _ = write!(out, "{byte:02x}");
                out
            });
        Self {
            principal: Principal::new(id).unwrap_or_else(|| unreachable!("a hex id is non-empty")),
        }
    }

    /// This test author's identity.
    pub(crate) fn public(&self) -> Principal {
        self.principal.clone()
    }
}
