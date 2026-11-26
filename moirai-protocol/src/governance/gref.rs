//! The cross-plane reference a model operation carries.

use std::fmt::{Debug, Display, Formatter, Result as FmtResult};

#[cfg(feature = "test_utils")]
use deepsize::DeepSizeOf;
#[cfg(feature = "serde")]
use serde::Serialize;

use crate::governance::hash::Hash;

/// The most concurrent governance branches one operation may declare.
///
/// A bound rather than a budget. A gref is one entry per concurrent branch of
/// the governance DAG, which after any quiet period is one and which no honest
/// cluster drives anywhere near this — but the list arrives from the network and
/// nothing else in the receive path caps it, so a peer naming ten thousand
/// fabricated heads would otherwise allocate all of them here and again in the
/// `AwaitingGovernance` verdict that names them as a fetch request. Refusing at
/// the codec is the one place that costs a well-formed frame nothing.
pub const MAX_GREF_HEADS: usize = 1024;

/// The list of governance heads a writer had applied when it issued an
/// operation.
///
/// # Why a list and not a digest
///
/// A digest of the head set would be smaller and useless. A receiver whose
/// governance replica is *ahead* of the writer computes a different digest over
/// its own heads, so it could neither recognise that the writer's cut lies in
/// its own past — the common case, which must resolve with no round trip — nor
/// tell a peer which operations it is missing when it is behind. The explicit
/// list answers both questions by membership test.
///
/// # Why the size does not scale with the cluster
///
/// One entry per concurrent governance branch, not one per member. After any
/// quiet period the governance DAG has a single head and this is a list of one,
/// which is what makes the per-operation cost a constant rather than a function
/// of cluster size. That claim is a model, and `gu10` is the test that holds it
/// to account.
///
/// # Canonical form
///
/// Heads are stored sorted and deduplicated. A head *set* has no order, so two
/// writers that hold the same set must produce the same bytes — otherwise a
/// signature over a gref would depend on the order a `HashMap` happened to
/// iterate in, and two byte-different encodings of one cut would not compare
/// equal.
///
/// # The empty gref
///
/// Legal, and it means "this operation declares no governance context". Every
/// operation issued before the governance plane exists carries one, which is
/// what lets the default always-admit oracle reproduce today's behaviour
/// exactly. It is not a wildcard: a gate that is actually governing reads an
/// empty gref as a cut at the genesis certificate and nothing later.
#[derive(Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize))]
#[cfg_attr(feature = "test_utils", derive(DeepSizeOf))]
pub struct Gref(Vec<Hash>);

/// Rebuild a gref through its canonical constructor, not straight into the
/// field.
///
/// A derived `Deserialize` writes the inner vector verbatim, so a peer could
/// hand over an unsorted or repeated head list and produce a `Gref` that
/// violates the invariant this type's own documentation states — with
/// [`Gref::contains`], a binary search, silently answering wrongly on it. The
/// canonical form is what a signature covers and what two writers holding one
/// head set must agree on, so it has to be re-established on the way in rather
/// than trusted from the wire.
#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for Gref {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;

        let heads = <Vec<Hash> as serde::Deserialize>::deserialize(deserializer)?;
        if heads.len() > MAX_GREF_HEADS {
            return Err(D::Error::custom(format!(
                "a gref names {} heads, ceiling is {MAX_GREF_HEADS}",
                heads.len()
            )));
        }
        Ok(Self::new(heads))
    }
}

impl Gref {
    /// A gref declaring no governance context.
    pub fn empty() -> Self {
        Self(Vec::new())
    }

    /// Build a gref from a head set, putting it into canonical form.
    ///
    /// Takes ownership because the sort and the dedup happen in place; a
    /// caller holding a borrowed slice pays one copy and no more.
    pub fn new(mut heads: Vec<Hash>) -> Self {
        heads.sort_unstable();
        heads.dedup();
        Self(heads)
    }

    /// The heads, sorted ascending.
    pub fn heads(&self) -> &[Hash] {
        &self.0
    }

    /// Whether this operation declares any governance context at all.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// How many concurrent governance branches the writer was holding.
    ///
    /// This is the quantity `gu10` sweeps and the D2 evaluation measures; it is
    /// not the cluster size and a run where the two move together is the
    /// falsification.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether a given governance operation is named by this cut.
    ///
    /// Binary search rather than a scan, because the heads are canonically
    /// sorted and this runs once per head per delivered operation.
    pub fn contains(&self, head: &Hash) -> bool {
        self.0.binary_search(head).is_ok()
    }
}

impl Display for Gref {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "gref[")?;
        for (i, head) in self.0.iter().enumerate() {
            if i > 0 {
                write!(f, ",")?;
            }
            write!(f, "{}", head.short())?;
        }
        write!(f, "]")
    }
}

impl Debug for Gref {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        Display::fmt(self, f)
    }
}

impl FromIterator<Hash> for Gref {
    fn from_iter<I: IntoIterator<Item = Hash>>(iter: I) -> Self {
        Self::new(iter.into_iter().collect())
    }
}

#[cfg(test)]
mod tests;
