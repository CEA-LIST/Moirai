//! The governance plane: one signed membership log governing many model logs.
//!
//! A cluster is a group of humans and agents working on a set of models: one
//! PO-Log per model, one session per cluster. This crate holds the *other*
//! plane — a single per-cluster hash-DAG of signed membership operations that
//! every model log subscribes to — and the reason it is a separate plane rather
//! than a variant inside each log is that one membership operation then governs
//! N logs at once, and the governance history can be replicated, audited and
//! retained independently of any model's content.
//!
//! # The dependency direction, which is checkable in one command
//!
//! This crate depends on `moirai-protocol`. `moirai-protocol` does not depend
//! on this one and must not be made to: it owns the two shared data types
//! (`Hash`, `Gref`) and the admission-oracle trait, and it gains no
//! cryptography. Everything that *computes* — the fold, the arbitration, the
//! void rule, signature verification — is here. `cargo tree` showing an arrow
//! from `moirai-protocol` to `moirai-governance` means that split has been
//! undone and the workspace will stop building.
//!
//! `ed25519-dalek`, `sha2` and `getrandom` are declared in this manifest and in
//! no other in the workspace.
//!
//! # What exists at this milestone
//!
//! Identity, operations, signatures, hashes, the session-identity rule, an
//! append-only DAG that verifies structure and tracks heads, and the fold —
//! [`GovDag::fold`], a pure function from a head set to the membership,
//! roles and policy that head set means, with n-ary arbitration at the greatest
//! common causal prefix, deny precedence, the lowest-hash tie-break, the
//! equivocation void rule and the last-admin invariant. Plus
//! [`GovDag::resolve`], which classifies a declared governance cut as resolved
//! or as a list of hashes to fetch.
//!
//! On top of that sits the plane a replica's model logs read through:
//! [`SharedPlane`], one governance state behind a read-mostly lock, handing out
//! a gate per model log; and [`PlaneHost`], one replica's model logs against one
//! plane, where a governance operation is applied once and every subscribed log
//! hears about it in the same call. That is D2's amortization claim in the one
//! place it can be checked by counting.
//!
//! And on top of *that*, the path two partitions' histories meet on:
//! [`GovPlane::merge`], which takes a peer's governance operations in any order,
//! parks what arrived before its predecessors, and refolds once at the end of
//! the batch. That is where the equivocation rule fires on a replica rather than
//! on a constructed DAG — the double signature that certified both arms of a
//! fork is only two operations in one cut after a heal — and it is what makes
//! two replicas holding the same evidence derive the same void set whatever
//! order the evidence reached them in.
//!
//! And beside the gate, the semantics the whole design is a claim about:
//! [`fence`], the tentative fence with monotone survival. A revoked writer's
//! *subsequent* work is refused in every model log at once, at the instant the
//! receiver applies the revocation. Its *concurrent* work is neither refused nor
//! delivered — it is fenced, and it becomes deliverable permanently and at every
//! replica once some surviving member's operation names it as a predecessor.
//! The tie is a fact in the log rather than a claim about who delivered what
//! first, which is what makes a witness that dies without publishing unable to
//! decide anything, and what makes two replicas that raced a revocation converge
//! rather than merely fail to notice.
//!
//! # Identity, and what it costs
//!
//! A replica *is* its Ed25519 public key. Keypairs are generated in memory at
//! process start and nothing writes one to disk, so a restarted member returns
//! as a stranger and has to be re-admitted. That is a scope boundary rather
//! than an oversight, and [`key::SEED_ENV`] is the affordance that makes tests
//! and rigs reproducible without introducing a key file.
//!
//! # Building and testing both modes
//!
//! Everything `#[cfg]`'d on the `crypto` feature exists in two builds — full
//! D2 (the default) and D2-lite (`--no-default-features`) — and a change is
//! not checked until both are. The one-line gate, for CI and for anyone
//! touching a cfg'd seam (the level-2 lite tests ride on `moirai-crdt`'s
//! `gov-crypto` feature, which routes to this crate's `crypto`):
//!
//! ```sh
//! cargo test -p moirai-governance -p moirai-crdt \
//!   && cargo test -p moirai-governance --no-default-features \
//!   && cargo test -p moirai-crdt --no-default-features --features fuzz
//! ```

// The crate is already free of undocumented public items; this is what stops it
// drifting. Deliberately here and not in `moirai-protocol`, which has 232
// pre-existing misses and where the lint would be noise rather than a gate.
#![warn(missing_docs)]

pub mod dag;
/// Private on purpose: the canonical encoding is what signatures cover, so it
/// is an implementation detail of this crate and not an interface another crate
/// may build bytes against.
mod encoding;
/// Private on purpose: detecting a forked history is a step *inside* the fold,
/// not a service, and there is no reason for a caller outside this crate to
/// have a void set in its hands at all.
///
/// It is worth being precise about what this privacy does *not* buy, because
/// the argument that used to stand here claimed more than it delivered: it said
/// exposing the module would let a caller compute a void set at one cut and
/// apply it at another. [`GovDag::fold`] and `GovDag::greatest_common_prefix`
/// are both public, so that misuse is constructible from outside regardless.
/// What the privacy buys is one entry point to the rule rather than two.
///
/// Stripped from the lite build — not because it fails to compile unsigned,
/// but because running the void rule on unsigned evidence is unsound: any
/// peer could forge a "fork" and void an honest member's quorum contributions,
/// which makes the machinery a weapon rather than a guarantee.
#[cfg(any(feature = "gov-crypto", all(feature = "signing", not(test))))]
mod equivocation;
pub mod error;
/// The tentative fence: the operational tie predicate that decides a revoked
/// writer's concurrent work, and the append-only record that makes each fencing
/// attributable from the log alone.
pub mod fence;
/// Private on purpose: the module holds `impl GovDag` and nothing else, so the
/// fold is reached where the log is rather than through a second name for it.
mod fold;
#[cfg(feature = "gov-crypto")]
pub mod head;
pub mod host;
#[cfg(any(feature = "gov-crypto", all(feature = "signing", not(test))))]
pub mod key;
/// Test-only stand-ins for the stripped identity layer, so the retained suite
/// runs under the lite build with its text untouched. See the module doc.
#[cfg(all(test, not(feature = "gov-crypto")))]
#[path = "key_lite.rs"]
pub(crate) mod key;
pub mod merge;
pub mod model;
pub mod op;
pub mod plane;
pub mod policy;
pub mod principal;
pub mod resolve;
pub mod seam;
pub mod session;
#[cfg(test)]
mod testkit;
pub mod verdict;
pub mod view;
/// The governance stream on the wire: the codec for [`SignedGovOp`], written by
/// hand so that a frame arriving from a peer goes through the same checked
/// constructor everything else does.
pub mod wire;

pub use dag::GovDag;
pub use error::GovernanceError;
pub use fence::{FenceEntry, FenceLedger, MAX_TIES, Tie};
#[cfg(feature = "gov-crypto")]
pub use head::MembershipHead;
pub use host::{GovSubscriber, PlaneHost};
#[cfg(any(feature = "gov-crypto", all(feature = "signing", not(test))))]
pub use key::{PublicKey, ReplicaKeypair, Signature};
pub use merge::Merged;
#[cfg(any(feature = "gov-crypto", all(feature = "signing", not(test))))]
pub use model::ModelSigner;
pub use model::Namer;
pub use op::{GovOp, SignedGovOp};
pub use plane::{FenceCounters, GovPlane, PlaneOracle, SharedPlane};
pub use policy::{Credential, Policy, Role, TieBreak};
pub use principal::Principal;
pub use resolve::Resolution;
pub use session::{GenesisCertificate, SessionId};
pub use verdict::Verdict;
pub use view::{Arbitration, GovView, Invitation, Membership, Subject};
pub use wire::MAX_PREDECESSORS;
