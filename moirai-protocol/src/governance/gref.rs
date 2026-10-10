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
mod tests {
    use super::*;
    use crate::governance::hash::HASH_LEN;

    fn head(tag: u8) -> Hash {
        Hash::from_bytes([tag; HASH_LEN])
    }

    #[test]
    fn two_writers_holding_one_head_set_produce_one_gref() {
        // The signature covers these bytes, so iteration order at the writer
        // must not reach them.
        let one = Gref::new(vec![head(3), head(1), head(2)]);
        let other = Gref::new(vec![head(2), head(3), head(1)]);
        assert_eq!(one, other);
        assert_eq!(one.heads(), &[head(1), head(2), head(3)]);
    }

    #[test]
    fn a_repeated_head_is_named_once() {
        let gref = Gref::new(vec![head(1), head(1), head(2)]);
        assert_eq!(gref.len(), 2);
    }

    #[test]
    fn membership_answers_both_directions_of_lag() {
        let gref = Gref::new(vec![head(1), head(2)]);
        assert!(gref.contains(&head(1)));
        assert!(!gref.contains(&head(9)));
    }

    #[test]
    fn the_default_gref_declares_no_context() {
        assert!(Gref::default().is_empty());
        assert_eq!(Gref::default(), Gref::empty());
    }

    #[cfg(feature = "serde")]
    #[test]
    fn a_single_head_gref_costs_48_json_bytes() {
        let gref = Gref::new(vec![head(0x7f)]);
        let json = serde_json::to_string(&gref).expect("a gref serializes");
        // 46 for the hash, two for the brackets. The D2 evaluation's
        // falsification threshold is a mean of 64, so one head fits and two do
        // not; that arithmetic starts here.
        assert_eq!(json.len(), 48, "{json}");
        let back: Gref = serde_json::from_str(&json).expect("a gref deserializes");
        assert_eq!(back, gref);
    }

    #[cfg(feature = "serde")]
    #[test]
    fn a_gref_from_the_wire_is_put_back_into_canonical_form() {
        // The bytes a peer sends, not the bytes this crate would have produced:
        // out of order and with a repeat. `contains` is a binary search, so a
        // gref that kept this order would answer wrongly about its own heads.
        let wire = serde_json::to_string(&vec![head(3), head(1), head(1)])
            .expect("a head list serializes");
        let gref: Gref = serde_json::from_str(&wire).expect("a gref deserializes");

        assert_eq!(gref.heads(), &[head(1), head(3)]);
        assert!(gref.contains(&head(3)));
        assert_eq!(gref, Gref::new(vec![head(1), head(3)]));
    }

    #[cfg(feature = "serde")]
    #[test]
    fn a_gref_above_the_head_ceiling_is_refused_at_the_codec() {
        let oversized: Vec<Hash> = (0..=MAX_GREF_HEADS)
            .map(|i| {
                let mut bytes = [0u8; HASH_LEN];
                bytes[..8].copy_from_slice(&(i as u64).to_be_bytes());
                Hash::from_bytes(bytes)
            })
            .collect();
        let wire = serde_json::to_string(&oversized).expect("a head list serializes");
        assert!(serde_json::from_str::<Gref>(&wire).is_err());
    }
}
