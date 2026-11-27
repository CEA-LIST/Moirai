/////////////////////////////////////////////////////////////////////////////
//  Copyright (c) 2025, 2026 CEA LIST.
//
//  This program and the accompanying materials
//  are made available under the terms of the Apache License, Version 2.0
//  which accompanies this distribution, and is available at
//  https://www.apache.org/licenses/LICENSE-2.0
//
//  SPDX-License-Identifier: Apache-2.0
//
//  Contributors:
// Léo Olivier -  (CEA LIST) - Initial implementation
//
/////////////////////////////////////////////////////////////////////////////

use std::fmt::{Debug, Display, Formatter};

#[cfg(feature = "test_utils")]
use deepsize::DeepSizeOf;

use crate::{
    broadcast::internalizer::Resolver,
    clock::{
        causal_frontier::CausalFrontier,
        version_vector::{Seq, Version},
    },
    replica::ReplicaIdx,
};

#[derive(Debug, PartialEq)]
#[cfg_attr(feature = "test_utils", derive(DeepSizeOf))]
struct ReplicaMap(Vec<Version>);

impl ReplicaMap {
    fn get(&self, idx: ReplicaIdx) -> Option<&Version> {
        self.0.get(idx.0)
    }

    fn get_mut(&mut self, idx: ReplicaIdx) -> Option<&mut Version> {
        self.0.get_mut(idx.0)
    }
}

/// Whether a matrix-clock row is in the stability denominator.
///
/// A masked row is kept, so that the clock stays dense and every index keeps
/// its meaning, but the column-wise minimum does not wait for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Denominator {
    /// In the denominator: the stable frontier waits for this row.
    Counted,
    /// Outside it: the row is kept and not waited for.
    Masked,
}

impl Denominator {
    /// Whether the row is in the denominator.
    pub const fn is_counted(self) -> bool {
        matches!(self, Self::Counted)
    }
}

/// A matrix clock is a generalization in 2 dimensions of a vector clock. It is a square matrix of positive integers.
///
/// Each row represents the last vector clock known by the local replica from each member of the view.
/// The column-wise maximum is the clock of the local replica. The column-wise minimum is the stable version vector (SVV).
#[derive(Debug, PartialEq)]
#[cfg_attr(feature = "test_utils", derive(DeepSizeOf))]
pub struct MatrixClock {
    entries: ReplicaMap,
    /// Which rows are in the stability denominator, by index. Sparse: a row
    /// this vector does not reach is counted, so an ungoverned clock carries an
    /// empty mask and counts every row.
    admitted: Vec<bool>,
    origin_idx: ReplicaIdx,
    resolver: Resolver,
}

impl MatrixClock {
    pub fn new(origin_idx: ReplicaIdx, resolver: Resolver) -> Self {
        let mut entries = Vec::with_capacity(resolver.len());
        for i in 0..resolver.len() {
            entries.push(Version::new(ReplicaIdx(i), resolver.clone()));
        }

        let matrix = Self {
            entries: ReplicaMap(entries),
            admitted: Vec::new(),
            origin_idx,
            resolver,
        };
        debug_assert!(matrix.is_valid());
        matrix
    }

    pub fn origin_version(&self) -> &Version {
        self.entries.get(self.origin_idx).unwrap()
    }

    pub fn origin_version_mut(&mut self) -> &mut Version {
        self.entries.get_mut(self.origin_idx).unwrap()
    }

    pub fn version_by_idx(&self, idx: ReplicaIdx) -> Option<&Version> {
        self.entries.get(idx)
    }

    pub fn set_by_idx(&mut self, idx: ReplicaIdx, version: Version) {
        *self.entries.get_mut(idx).unwrap() = version;
    }

    pub fn set_by_idx_incremental(&mut self, idx: ReplicaIdx, version: Version) -> Vec<ReplicaIdx> {
        let entry = self.entries.get_mut(idx).unwrap();
        let mut updated_columns = Vec::new();
        for (col_idx, seq) in version.iter() {
            if seq > entry.seq_by_idx(col_idx) {
                entry.set_by_idx(col_idx, seq);
                updated_columns.push(col_idx);
            }
        }
        updated_columns
    }

    pub fn add_replica(&mut self, idx: ReplicaIdx) {
        debug_assert!(idx.0 == self.entries.0.len());
        let version = Version::new(idx, self.resolver.clone());
        self.entries.0.push(version);
    }

    /// [`add_replica`](Self::add_replica), with the new row's place in the
    /// stability denominator decided by the caller.
    pub fn add_replica_with(&mut self, idx: ReplicaIdx, denominator: Denominator) {
        self.add_replica(idx);
        self.set_denominator(idx, denominator);
    }

    /// The pointwise minimum over the rows of `members`, a member set the
    /// caller supplies (ported from `eab1c73`, the deletion query).
    ///
    /// Not the folding frontier: it ignores the mask, keeps no floor and is
    /// never called from the delivery path, so it can answer below the
    /// frontier `column_wise_min_incremental` reports. An empty member set
    /// answers zero everywhere, and a member this clock has no row for
    /// contributes zero rather than vanishing from the scan: a deletion rule
    /// must never be told an epoch is closed that a member it cannot see never
    /// acknowledged.
    ///
    /// # Complexity
    /// `O(n * m)` for `n` columns and `m` supplied members.
    pub fn min_over(&self, members: &[ReplicaIdx]) -> Version {
        let mut min = Version::new(self.origin_idx, self.resolver.clone());
        for col in 0..self.resolver.len() {
            let col_idx = ReplicaIdx(col);
            let value = members
                .iter()
                .map(|idx| {
                    self.entries
                        .get(*idx)
                        .map_or(0, |row| row.seq_by_idx(col_idx))
                })
                .min()
                .unwrap_or(0);
            min.set_by_idx(col_idx, value);
        }
        min
    }

    /// Whether a row is in the stability denominator. A row the mask does not
    /// reach is.
    pub fn is_admitted(&self, idx: ReplicaIdx) -> bool {
        self.admitted.get(idx.0).copied().unwrap_or(true)
    }

    /// Move an existing row into or out of the stability denominator. An index
    /// with no row is ignored.
    pub fn set_denominator(&mut self, idx: ReplicaIdx, denominator: Denominator) {
        if idx.0 >= self.entries.0.len() {
            return;
        }
        if self.admitted.len() <= idx.0 {
            if denominator.is_counted() {
                // Already counted: a row the mask does not reach reads so.
                return;
            }
            self.admitted.resize(idx.0 + 1, true);
        }
        self.admitted[idx.0] = denominator.is_counted();
    }

    /// The rows in the stability denominator.
    fn admitted_rows(&self) -> impl Iterator<Item = &Version> {
        self.entries
            .0
            .iter()
            .enumerate()
            .filter(|(i, _)| self.is_admitted(ReplicaIdx(*i)))
            .map(|(_, version)| version)
    }

    /// At each node i, the Stable Version Vector at i (SVVi) is the pointwise minimum of all version vectors in the LTM.
    /// Each operation in the PO-Log that causally precedes (happend-before) the SVV is considered stable and removed
    /// from the POLog, to be added to the sequential data type.
    ///
    /// # Complexity
    /// Runs in `O(n^2)` time complexity
    #[deprecated]
    pub fn column_wise_min(&self) -> CausalFrontier {
        let mut iter = self.entries.0.iter();
        let mut min_clock = CausalFrontier::from(iter.next().unwrap());

        for ver in iter {
            min_clock.meet(&CausalFrontier::from(ver));
        }

        min_clock
    }

    /// Incremental SVV recomputation that only rescans columns whose value can advance
    /// relative to the provided `last_svv`. It stops a column scan early as soon as a value
    /// less than or equal to the previous minimum is found, since the minimum then cannot grow.
    ///
    /// Only rows in the stability denominator are walked, and the result never
    /// goes below `last_svv`: a reported stable version has already been pruned
    /// and folded, so a retreat would be a false answer, not a cautious one.
    pub fn column_wise_min_incremental(
        &self,
        last_svv: &CausalFrontier,
        updated_columns: &[ReplicaIdx],
    ) -> CausalFrontier {
        let mut svv = last_svv.clone();

        for col_idx in updated_columns {
            let previous = svv.seq_by_idx(*col_idx);
            let mut min_value = Seq::MAX;
            for ver in self.admitted_rows() {
                let entry = ver.seq_by_idx(*col_idx);
                if entry <= previous {
                    // Cannot advance this column's minimum
                    min_value = previous;
                    break;
                }
                if entry < min_value {
                    min_value = entry;
                }
            }
            // `Seq::MAX` survives only when every row is masked: an absent
            // denominator, so hold where we are.
            let advanced = if min_value == Seq::MAX {
                previous
            } else {
                min_value
            };
            svv.set_by_idx(*col_idx, advanced);
        }

        svv
    }

    /// Check if the matrix clock is square
    /// # Complexity
    /// `O(n)`
    fn is_square(&self) -> bool {
        let n = self.entries.0.len();
        self.entries.0.iter().all(|c| c.len() == n)
    }

    /// Check that no clock i has an entry j greater than the entry j of clock j
    /// # Complexity
    /// `O(n^2)`
    fn diagonal(&self) -> bool {
        for (i, version) in self.entries.0.iter().enumerate() {
            for (idx, seq) in version.iter() {
                if idx.0 != i && seq > self.entries.0[idx.0].origin_seq() {
                    return false;
                }
            }
        }
        true
    }

    /// Check that every entry i of the origin clock is equal or greater than the entry i of the clock i
    /// # Complexity
    /// `O(n^2)`
    fn dominate(&self) -> bool {
        let origin_ver = self.origin_version();
        for ver in self.entries.0.iter() {
            for (idx, seq) in ver.iter() {
                if origin_ver.seq_by_idx(idx) < seq {
                    return false;
                }
            }
        }
        true
    }

    /// Check if the matrix clock is valid. A matrix clock is valid if it:
    /// - is square
    /// - no clock i has an entry j greater than the entry j of clock j
    /// - every entry i of the origin clock is equal or greater than the entry i of the clock i
    ///
    /// Returns true if the matrix clock is valid
    /// # Complexity
    /// `O(n^2)`
    pub fn is_valid(&self) -> bool {
        let is_square = self.is_square();
        let diagonal = self.diagonal();
        let dominate = self.dominate();

        is_square && diagonal && dominate
    }

    #[cfg(test)]
    fn build(resolver: Resolver, origin_idx: ReplicaIdx, values: &[&[usize]]) -> Self {
        let mut mc = Self::new(origin_idx, resolver.clone());
        for (idx, val) in values.iter().enumerate() {
            let version = Version::build(resolver.clone(), ReplicaIdx(idx), val);
            mc.set_by_idx(ReplicaIdx(idx), version);
        }
        mc
    }
}

impl Display for MatrixClock {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "{{")?;
        for (idx, version) in self.entries.0.iter().enumerate() {
            let id = self.resolver.resolve(ReplicaIdx(idx)).unwrap();
            writeln!(f, "  {id}: {version}")?;
        }
        write!(f, "}}")
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        broadcast::internalizer::Interner,
        clock::{
            causal_frontier::CausalFrontier, matrix_clock::MatrixClock, version_vector::Version,
        },
        replica::{ReplicaId, ReplicaIdx},
    };

    #[test]
    #[allow(deprecated)]
    fn column_wise_min() {
        let mut interner = Interner::new();
        interner.intern(&ReplicaId("A".to_string()));
        interner.intern(&ReplicaId("B".to_string()));
        interner.intern(&ReplicaId("C".to_string()));

        let resolver = interner.resolver();

        let mc = MatrixClock::build(
            resolver.clone(),
            ReplicaIdx(0),
            &[&[10, 6, 5], &[8, 6, 3], &[9, 4, 5]],
        );
        assert_eq!(
            mc.column_wise_min(),
            CausalFrontier::from(Version::build(resolver.clone(), ReplicaIdx(0), &[8, 4, 3]))
        );
    }

    #[test]
    #[allow(deprecated)]
    fn column_wise_min_incremental_advances_only_changed_columns() {
        let mut interner = Interner::new();
        interner.intern(&ReplicaId("A".to_string()));
        interner.intern(&ReplicaId("B".to_string()));
        interner.intern(&ReplicaId("C".to_string()));

        let resolver = interner.resolver();

        // Initial matrix and baseline SVV
        let baseline_mc = MatrixClock::build(
            resolver.clone(),
            ReplicaIdx(0),
            &[&[5, 11, 1], &[4, 11, 0], &[1, 8, 2]],
        );
        let baseline_svv = baseline_mc.column_wise_min();
        assert_eq!(
            baseline_svv,
            CausalFrontier::from(Version::build(resolver.clone(), ReplicaIdx(0), &[1, 8, 0]))
        );

        // Row 2 is updated
        // Only columns 0, 1 are affected
        let mut updated_mc = baseline_mc;
        updated_mc.set_by_idx(
            ReplicaIdx(2),
            Version::build(resolver.clone(), ReplicaIdx(2), &[3, 10, 2]),
        );

        let incremental =
            updated_mc.column_wise_min_incremental(&baseline_svv, &[ReplicaIdx(0), ReplicaIdx(1)]);
        let full = updated_mc.column_wise_min();

        assert_eq!(incremental, full);
        assert_eq!(
            incremental,
            CausalFrontier::from(Version::build(resolver.clone(), ReplicaIdx(0), &[3, 10, 0]))
        );
    }
}
