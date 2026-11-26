//! Resolving the governance cut a model operation declared.

use moirai_protocol::governance::{gref::Gref, hash::Hash};

use crate::dag::GovDag;

/// What this replica can say about a cut somebody else declared.
///
/// # Two answers, and neither of them is a rejection
///
/// A gref is a causal dependency, so the only two honest answers are "I can
/// judge this now" and "I am missing these". Refusing would destroy honest work
/// over transient lag, and admitting blind would let a revoked writer's
/// operations through on exactly the replicas that have not yet heard about the
/// revocation. The plane boundary holds; it never drops.
///
/// # Why the missing half names hashes
///
/// Because that list *is* the fetch request, and it can only exist because the
/// gref is an explicit list of heads rather than a digest. Under a digest a
/// lagging receiver would know only that it disagreed, with nothing to ask for;
/// and a receiver that was *ahead* would compute a different digest over its own
/// heads and could not tell that the writer's cut already lay in its past. That
/// second case is the common one, and it has to cost no round trip at all.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Resolution {
    /// Every named head is held. The cut is exactly the head list, ready to
    /// fold at.
    ///
    /// This is the answer whether the receiver is level with the writer or far
    /// ahead of it: being ahead is not a mismatch, it is having the writer's
    /// past in your own past, and the fold at the named cut recovers precisely
    /// the view the writer was acting under.
    Resolved {
        /// The heads to fold at, sorted.
        cut: Vec<Hash>,
    },
    /// Some named heads are absent. Exactly those, and nothing else.
    Missing {
        /// The governance operations to fetch, sorted. The peer that delivered
        /// the frame necessarily applied them first, so the fetch always has a
        /// live source.
        missing: Vec<Hash>,
    },
}

impl Resolution {
    /// Whether the declared cut can be folded here and now.
    pub const fn is_resolved(&self) -> bool {
        matches!(self, Self::Resolved { .. })
    }

    /// The heads to fetch, empty when there is nothing to fetch.
    pub fn missing(&self) -> &[Hash] {
        match self {
            Self::Missing { missing } => missing,
            Self::Resolved { .. } => &[],
        }
    }
}

impl GovDag {
    /// Whether every head a cut names is held here.
    ///
    /// The gate's half of [`GovDag::resolve`], separated out because the gate
    /// runs once per delivered operation and never reads the cut: the full
    /// answer allocates a `Vec<Hash>` for the resolved case that the one caller
    /// immediately discards. Same predicate, same empty-gref rule, no
    /// allocation on the common path.
    pub fn resolves(&self, gref: &Gref) -> bool {
        gref.is_empty() || gref.heads().iter().all(|head| self.contains(head))
    }

    /// Classify the governance cut a model operation declared.
    ///
    /// The empty gref resolves at the genesis and nothing later. It is not a
    /// wildcard: an operation that declares no governance context is judged
    /// under the cluster's founding state, which is the strictest reading
    /// available and the one that cannot be manufactured by omitting a field.
    pub fn resolve(&self, gref: &Gref) -> Resolution {
        if gref.is_empty() {
            return Resolution::Resolved {
                cut: vec![*self.session_id().as_hash()],
            };
        }
        let missing: Vec<Hash> = gref
            .heads()
            .iter()
            .filter(|head| !self.contains(head))
            .copied()
            .collect();
        if missing.is_empty() {
            Resolution::Resolved {
                cut: gref.heads().to_vec(),
            }
        } else {
            Resolution::Missing { missing }
        }
    }
}

#[cfg(test)]
mod tests;
