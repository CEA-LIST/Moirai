//! The one thing the model plane knows and the governance plane cannot see:
//! which model operations are causally stable.
//!
//! # Why the governance plane needs it at all
//!
//! Everything a plane remembers speculatively is remembered *before* it knows
//! whether anything will need it. The fence ledger is the clear case: a tying
//! operation is causally after the operation it ties, so a predecessor
//! reference has to be recorded on arrival, long before any revocation exists
//! that it might lift. That makes the ledger grow with traffic rather than with
//! fences, and a peer chooses how fast traffic arrives.
//!
//! Causal stability is what closes it. An operation every admitted member has
//! delivered is an operation no member is holding, so no member can fence it
//! and no evidence about it can ever be consulted again. Below the frontier the
//! speculation is spent, and the plane may forget it.
//!
//! # Why a lookup and not a snapshot
//!
//! The obvious signal is a map of member id to sequence number, built when the
//! frontier advances and handed over. The frontier advances on the delivery
//! path — [`crate::broadcast::tcsb::IsTcsb::is_stable`] is called once per
//! delivered operation — so that map would be one allocation per member per
//! delivery, on the one path in this system with a published microsecond
//! budget.
//!
//! So the signal is a *question* instead. The plane asks about the principals
//! it actually holds state for, which is none of them in the common case, and
//! the model plane answers each one out of the frontier it already has. Nothing
//! is allocated and nothing is copied unless somebody asks.
//!
//! # The direction the unanswerable case errs in
//!
//! An implementation that cannot place a principal — an id it has no column
//! for — answers zero, which reads as "nothing this principal wrote is stable".
//! That withholds a prune rather than performing one, which is the safe end: a
//! prune that fires too early discards evidence that was still needed, and a
//! prune that never fires only costs memory the bound already caps.

use crate::{clock::version_vector::Seq, replica::ReplicaId};

/// The model plane's causally stable frontier, asked one principal at a time.
///
/// Implemented by the delivery path over the frontier it already maintains, and
/// consumed by whatever holds speculative state about model operations. See the
/// module header for why this is a lookup rather than a map.
pub trait StableFrontier {
    /// The highest sequence number from `id` that every admitted member has
    /// delivered.
    ///
    /// Zero for a principal the answering replica cannot place, which is the
    /// conservative answer — see the module header.
    fn stable_seq(&self, id: &ReplicaId) -> Seq;
}

/// A frontier that has nothing stable in it.
///
/// The honest signal from a replica that has not stabilised anything yet, and
/// what a test uses when it wants to prove that a prune fires because of the
/// frontier rather than because it was called.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NothingStable;

impl StableFrontier for NothingStable {
    fn stable_seq(&self, _id: &ReplicaId) -> Seq {
        0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_frontier_holds_every_prune_back() {
        assert_eq!(NothingStable.stable_seq("anybody"), 0);
    }
}
