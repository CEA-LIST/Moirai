//! The vocabulary the model plane and the governance plane share, and nothing
//! more.
//!
//! # Why these types live here rather than in `moirai-governance`
//!
//! A `Gref` is a list of `Hash`, a `Hash` is a SHA-256 output, and thirty-two
//! bytes need no hasher to hold. The governance plane is a separate crate
//! (`moirai-governance`) that depends on this one for [`crate::event::tag::Tag`]
//! and [`crate::event::id::EventId`], and phase M2 puts a [`gref::Gref`] on
//! [`crate::event::Event`]. Had `Gref` been defined in `moirai-governance`,
//! this crate would have to depend on it while it already depends on this one,
//! which Cargo refuses. So the *data* is here and every function that
//! *computes* over it — the fold, the void rule, the arbitration, signature
//! verification — is over there.
//!
//! The practical test of that split is one line of `cargo tree`: an arrow from
//! `moirai-protocol` to `moirai-governance` means it has been undone.
//!
//! # What is deliberately absent
//!
//! No cryptography. This module holds a byte array and compares it; it never
//! computes one. `sha2` and `ed25519-dalek` are declared in
//! `moirai-governance` and in no other manifest in the workspace, which is what
//! keeps the container image free of a C toolchain it does not already need.
//!
//! No governance semantics either. [`admission::AdmissionOracle`] speaks of
//! admitting and holding and knows no word beyond those two; a member set, a
//! role, a quorum and a revocation are all concepts of the other crate.

pub mod admission;
pub mod gref;
pub mod hash;
pub mod signature;
pub mod stability;
