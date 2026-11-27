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

use std::{
    cmp::Ordering,
    fmt::Display,
    hash::{Hash, Hasher},
};

#[cfg(feature = "test_utils")]
use deepsize::DeepSizeOf;

use crate::{
    broadcast::internalizer::Resolver,
    clock::causal_frontier::CausalFrontier,
    event::id::EventId,
    replica::{ReplicaId, ReplicaIdx},
};

/// Sequence number
pub type Seq = usize;

#[cfg_attr(feature = "test_utils", derive(DeepSizeOf))]
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct VersionEntries(pub(super) Vec<Seq>);

impl VersionEntries {
    pub(super) fn get(&self, idx: ReplicaIdx) -> Seq {
        *self.0.get(idx.0).unwrap_or(&0)
    }

    pub(super) fn get_mut(&mut self, idx: ReplicaIdx) -> &mut Seq {
        self.fill_to(idx.0 + 1);
        self.0.get_mut(idx.0).unwrap()
    }

    fn fill_to(&mut self, len: usize) {
        if len > self.0.len() {
            self.0.resize(len, 0);
        }
    }

    /// # Complexity
    /// Runs in `O(n)` time complexity with `n` being the number of members in the view
    pub(super) fn join(&mut self, other: &Self) {
        self.fill_to(other.0.len());
        self.0
            .iter_mut()
            .zip(other.0.iter().chain(std::iter::repeat(&0)))
            .for_each(|(a, b)| {
                if *a < *b {
                    *a = *b;
                }
            });
    }

    /// # Complexity
    /// Runs in `O(n)` time complexity with `n` being the number of members in the view
    pub(super) fn meet(&mut self, other: &Self) {
        self.fill_to(other.0.len());
        self.0
            .iter_mut()
            .zip(other.0.iter().chain(std::iter::repeat(&0)))
            .for_each(|(a, b)| {
                if *a > *b {
                    *a = *b;
                }
            });
    }

    fn values(&self) -> impl Iterator<Item = &Seq> {
        self.0.iter()
    }
}

#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
#[cfg_attr(feature = "test_utils", derive(DeepSizeOf))]
pub struct Version {
    pub(super) entries: VersionEntries,
    pub(super) origin_idx: ReplicaIdx,
    pub(super) resolver: Resolver,
}

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for Version {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(serde::Deserialize)]
        struct Stored {
            entries: VersionEntries,
            origin_idx: ReplicaIdx,
            resolver: Resolver,
        }
        let Stored {
            entries,
            origin_idx,
            resolver,
        } = Stored::deserialize(deserializer)?;
        resolver
            .transfer_fits(Some(origin_idx), entries.0.len())
            .map_err(serde::de::Error::custom)?;
        Ok(Self {
            entries,
            origin_idx,
            resolver,
        })
    }
}

impl Hash for Version {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.origin_idx.hash(state);
        self.entries.0.hash(state);
    }
}

impl Version {
    /// Translate this version to another member table.
    ///
    /// # Panics
    /// If `resolver` lacks one of this version's members.
    pub fn rebind(&self, resolver: &Resolver) -> Self {
        let origin = resolver.get(self.origin_id()).expect("adopted origin");
        let mut bound = Self::new(origin, resolver.clone());
        for (idx, seq) in self.iter() {
            let id = self.resolver.resolve(idx).expect("version member");
            bound.set_by_idx(resolver.get(id).expect("adopted member"), seq);
        }
        bound
    }

    pub fn new(origin_idx: ReplicaIdx, resolver: Resolver) -> Self {
        let entries = vec![0; resolver.len()];
        Self {
            entries: VersionEntries(entries),
            origin_idx,
            resolver,
        }
    }

    /// Increment the origin's entry.
    ///
    /// # Complexity
    /// Runs in `O(1)` time complexity
    pub fn increment(&mut self) -> usize {
        let seq = self.entries.get_mut(self.origin_idx);
        *seq += 1;
        *seq
    }

    /// Merge two clocks that share the same view.
    ///
    /// # Complexity
    /// Checks that the views are identical.
    /// Then runs in `O(n)` time complexity with `n` being the number of members in the view
    pub fn join(&mut self, other: &Self) {
        // if `self` dominate `other`, then no need to merge.
        if EventId::from(other).is_predecessor_of(self) {
            return;
        }
        self.entries.join(&other.entries);
    }

    pub fn iter<'a>(&'a self) -> impl Iterator<Item = (ReplicaIdx, Seq)> + 'a {
        self.entries
            .0
            .iter()
            .enumerate()
            .map(|(i, v)| (ReplicaIdx(i), *v))
    }

    pub fn dependencies<'a>(&'a self) -> impl Iterator<Item = EventId> + 'a {
        self.iter().filter_map(|(idx, seq)| {
            if seq > 0 {
                let seq = if idx == self.origin_idx { seq - 1 } else { seq };
                Some(EventId::new(idx, seq, self.resolver.clone()))
            } else {
                None
            }
        })
    }

    pub fn meet(&mut self, other: &Self) {
        self.entries.meet(&other.entries);
    }

    pub fn seq_by_idx(&self, idx: ReplicaIdx) -> Seq {
        self.entries.get(idx)
    }

    /// Whether this version contains every event represented by `frontier`.
    /// Unlike `partial_cmp`, this compares all components, including the origin's.
    pub fn includes_frontier(&self, frontier: &CausalFrontier) -> bool {
        debug_assert!(
            self.resolver == *frontier.resolver(),
            "Comparing clocks with different views"
        );
        frontier
            .iter()
            .all(|(idx, seq)| self.seq_by_idx(idx) >= seq)
    }

    pub fn sum(&self) -> usize {
        self.entries.values().sum()
    }

    pub fn set_by_idx(&mut self, idx: ReplicaIdx, value: Seq) {
        *self.entries.get_mut(idx) = value;
    }

    pub fn len(&self) -> usize {
        self.resolver.len()
    }

    pub fn is_empty(&self) -> bool {
        self.resolver.is_empty()
    }

    pub const fn origin_idx(&self) -> ReplicaIdx {
        self.origin_idx
    }

    pub fn origin_id(&self) -> &ReplicaId {
        self.resolver.resolve(self.origin_idx).unwrap()
    }

    pub fn origin_seq(&self) -> Seq {
        self.seq_by_idx(self.origin_idx)
    }

    pub const fn resolver(&self) -> &Resolver {
        &self.resolver
    }

    #[cfg(test)]
    pub(in crate::clock) fn build(
        resolver: Resolver,
        origin_idx: ReplicaIdx,
        values: &[usize],
    ) -> Self {
        let mut v = Self::new(origin_idx, resolver);
        for (idx, val) in values.iter().enumerate() {
            v.set_by_idx(ReplicaIdx(idx), *val);
        }
        v
    }
}

impl From<&Version> for EventId {
    fn from(version: &Version) -> Self {
        assert_ne!(
            version.origin_seq(),
            0,
            "Version {} has an origin sequence number of 0",
            version
        );
        Self::new(
            version.origin_idx(),
            version.origin_seq(),
            version.resolver.clone(),
        )
    }
}

impl Display for Version {
    fn fmt(&self, _f: &mut std::fmt::Formatter) -> std::fmt::Result {
        // ["a":1,"b":2,"c":3]@a
        write!(
            _f,
            "{{{}}}@{}",
            self.iter()
                .map(|(idx, seq)| format!("\"{}\":{}", self.resolver.resolve(idx).unwrap(), seq))
                .collect::<Vec<String>>()
                .join(", "),
            self.origin_id()
        )
    }
}

impl PartialEq for Version {
    fn eq(&self, other: &Self) -> bool {
        self.resolver == other.resolver
            && self.origin_idx == other.origin_idx
            && self.entries == other.entries
    }
}

impl Eq for Version {}

impl Version {
    /// Compare les entrées non-origine pour déterminer la relation d'ordre
    fn compare_non_origin_entries(&self, other: &Self) -> (bool, bool) {
        let mut self_greater = false;
        let mut other_greater = false;
        let l = self.entries.0.len().max(other.entries.0.len());

        for (idx, (a, b)) in self
            .entries
            .values()
            .chain(std::iter::repeat(&0))
            .zip(other.entries.values().chain(std::iter::repeat(&0)))
            .take(l)
            .enumerate()
        {
            // On ignore les entrées des origines (déjà vérifiées)
            if ReplicaIdx(idx) == self.origin_idx || ReplicaIdx(idx) == other.origin_idx {
                continue;
            }
            match a.cmp(b) {
                Ordering::Greater => self_greater = true,
                Ordering::Less => other_greater = true,
                Ordering::Equal => {}
            }
        }

        (self_greater, other_greater)
    }

    /// Détermine l'ordre partiel lorsque les deux versions ont des connaissances complètes
    /// de leurs origines respectives (cas complexe nécessitant une comparaison complète)
    fn compare_with_full_knowledge(
        &self,
        other: &Self,
        self_at_other_origin: Seq,
        other_at_other_origin: Seq,
        other_at_self_origin: Seq,
        self_at_self_origin: Seq,
    ) -> Option<Ordering> {
        // Initialiser avec les différences déjà connues des origines
        let mut self_greater = self_at_other_origin > other_at_other_origin
            || other_at_self_origin < self_at_self_origin;
        let mut other_greater = self_at_other_origin < other_at_other_origin
            || other_at_self_origin > self_at_self_origin;

        // Comparer les autres entrées
        let (other_entries_self_greater, other_entries_other_greater) =
            self.compare_non_origin_entries(other);

        self_greater = self_greater || other_entries_self_greater;
        other_greater = other_greater || other_entries_other_greater;

        // Déterminer la relation finale
        match (self_greater, other_greater) {
            (true, false) => Some(Ordering::Greater),
            (false, true) => Some(Ordering::Less),
            (false, false) => Some(Ordering::Equal),
            (true, true) => None, // Concurrent/incomparable
        }
    }
}

impl PartialOrd for Version {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        assert!(
            self.resolver == other.resolver,
            "Comparing versions with different views"
        );

        // Optimisation 1: Même origine => comparaison directe des séquences
        if self.origin_idx == other.origin_idx {
            return Some(self.origin_seq().cmp(&other.origin_seq()));
        }

        // Optimisation 2: Vérification rapide basée sur les séquences d'origine
        // Si v1[v2.origin] >= v2[v2.origin], alors v1 >= v2 (jamais v1 < v2)
        let self_at_other_origin = self.seq_by_idx(other.origin_idx);
        let other_at_other_origin = other.origin_seq();
        let other_at_self_origin = other.seq_by_idx(self.origin_idx);
        let self_at_self_origin = self.origin_seq();

        match (
            self_at_other_origin.cmp(&other_at_other_origin),
            other_at_self_origin.cmp(&self_at_self_origin),
        ) {
            // Les deux connaissent tous les événements de l'origine de l'autre
            // => besoin d'une comparaison complète
            (Ordering::Greater | Ordering::Equal, Ordering::Greater | Ordering::Equal) => self
                .compare_with_full_knowledge(
                    other,
                    self_at_other_origin,
                    other_at_other_origin,
                    other_at_self_origin,
                    self_at_self_origin,
                ),

            // other connaît tous les événements de self.origin, mais self ne connaît pas
            // tous ceux de other.origin => other > self
            (Ordering::Less, Ordering::Greater | Ordering::Equal) => Some(Ordering::Less),

            // self connaît tous les événements de other.origin, mais other ne connaît pas
            // tous ceux de self.origin => self > other
            (Ordering::Greater | Ordering::Equal, Ordering::Less) => Some(Ordering::Greater),

            // Aucun ne connaît tous les événements de l'origine de l'autre
            // => versions concurrentes
            (Ordering::Less, Ordering::Less) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broadcast::internalizer::Interner;

    #[test]
    fn concurrent_clock() {
        let mut interner = Interner::new();
        let a_idx = interner.intern(&ReplicaId("a".to_string()));
        let b_idx = interner.intern(&ReplicaId("b".to_string()));

        let mut v1 = Version::new(a_idx.0, interner.resolver().clone());
        let mut v2 = Version::new(b_idx.0, interner.resolver().clone());

        v1.increment();
        v2.increment();

        assert_eq!(v1.partial_cmp(&v2), None);
    }

    #[test]
    fn shortcut_clock() {
        let mut interner = Interner::new();
        let a_idx = interner.intern(&ReplicaId("a".to_string()));
        let b_idx = interner.intern(&ReplicaId("b".to_string()));

        let mut v1 = Version::new(a_idx.0, interner.resolver().clone());
        let mut v2 = Version::new(b_idx.0, interner.resolver().clone());

        v1.increment();
        v1.increment();

        v2.join(&v1);

        assert_eq!(v1.entries, v2.entries);

        v2.increment();
        assert_eq!(v1.partial_cmp(&v2), Some(Ordering::Less));
    }

    #[test]
    fn same_clock() {
        let mut interner = Interner::new();
        let a_idx = interner.intern(&ReplicaId("a".to_string()));

        let mut v1 = Version::new(a_idx.0, interner.resolver().clone());
        let mut v2 = Version::new(a_idx.0, interner.resolver().clone());

        v1.increment();
        v2.increment();

        assert_eq!(v1.partial_cmp(&v2), Some(Ordering::Equal));
    }
}
