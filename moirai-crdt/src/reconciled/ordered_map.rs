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

#[cfg(feature = "test_utils")]
use deepsize::DeepSizeOf;
#[cfg(feature = "fuzz")]
use moirai_fuzz::generator::{op_generator::OpGenerator, value_generator::ValueGenerator};
use moirai_protocol::{
    clock::causal_frontier::CausalFrontier,
    data_type::{
        policy::{LwwPolicy, Policy},
        query::{QueryOperation, Read},
        reconciliation::{Reconciled, Reconciliation},
        replicated::{
            CausalCompaction, CausalReset, CausalStabilize, Eval, Precondition, ReplicatedDataType,
        },
        sequential::{SequentialDataType, SequentialEval},
    },
    event::{tag::Tag, tagged_op::TaggedOp},
    state::unstable_state::{IsUnstableCore, IsUnstablePrune},
};
use std::{
    cmp::Ordering,
    collections::BTreeMap,
    hash::{Hash, Hasher},
    marker::PhantomData,
};

use crate::reconciled::reconciliation::Sorted;

#[derive(Clone, Debug)]
#[cfg_attr(feature = "test_utils", derive(deepsize::DeepSizeOf))]
pub enum OrderedMapUpdate<K, V> {
    InsertAfter {
        after: Option<K>,
        content: V,
    },
    // TODO: this is a temporary fix to avoid breaking the API. A user should never use the Insert update directly. We use it to convert a InsertAfter into an Insert without having type errors.
    #[non_exhaustive]
    Insert {
        key: K,
        content: V,
    },
    Remove {
        key: K,
    },
}

pub struct ReconciledOrderedMap<K, V>(PhantomData<(K, V)>);

/// An abstraction for a type that can be Positioned in a dense total order.
/// The idea is that a new Position can always be derived from another Position,
/// like you can always find a smallest number greater than a given one.
pub trait Positioned {
    type Seed;

    /// Build the position of an insertion after `parent`. `None` denotes the head.
    fn position(left: Option<&Self>, seed: &Self::Seed) -> Self;
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "test_utils", derive(deepsize::DeepSizeOf))]
pub struct Position(Vec<Tag>);

impl Positioned for Position {
    // We could use a something else later.
    type Seed = Tag;

    fn position(left: Option<&Self>, seed: &Tag) -> Self {
        let mut path = left.map_or_else(Vec::new, |left| left.0.clone());
        path.push(seed.clone());
        Self(path)
    }
}

impl Ord for Position {
    fn cmp(&self, other: &Self) -> Ordering {
        for (left, right) in self.0.iter().zip(&other.0) {
            let order = LwwPolicy::compare(right, left);
            if order != Ordering::Equal {
                return order;
            }
        }
        self.0.len().cmp(&other.0.len())
    }
}

impl PartialOrd for Position {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Hash for Position {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.len().hash(state);
        for tag in &self.0 {
            tag.id().hash(state);
            tag.lamport().hash(state);
        }
    }
}

fn apply_tagged<K, V>(
    state: &mut SequentialOrderedMap<K, V>,
    event: &TaggedOp<OrderedMapUpdate<K, V>>,
) where
    K: Clone + Ord + Positioned<Seed = Tag>,
    V: Clone,
{
    match event.op() {
        OrderedMapUpdate::InsertAfter { after, content } => {
            let key = K::position(after.as_ref(), event.tag());
            state.apply(&OrderedMapUpdate::Insert {
                key,
                content: content.clone(),
            });
        }
        update => state.apply(update),
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum OrderedMapRejection {
    UnknownPosition,
}

impl<K, V> ReplicatedDataType for ReconciledOrderedMap<K, V>
where
    K: Clone + Ord + Positioned,
    V: Clone,
{
    type Update = OrderedMapUpdate<K, V>;
    type Stable = SequentialOrderedMap<K, V>;
    type Rejection = OrderedMapRejection;
}

impl<K, V, U> Precondition<U> for ReconciledOrderedMap<K, V>
where
    K: Clone + Ord + Positioned<Seed = Tag>,
    V: Clone,
    U: IsUnstableCore<OrderedMapUpdate<K, V>>,
{
    fn is_enabled(
        stable: &SequentialOrderedMap<K, V>,
        unstable: &U,
        update: &OrderedMapUpdate<K, V>,
    ) -> Result<(), OrderedMapRejection> {
        match update {
            OrderedMapUpdate::InsertAfter { after: None, .. } => Ok(()),
            OrderedMapUpdate::InsertAfter {
                after: Some(key), ..
            }
            | OrderedMapUpdate::Remove { key } => {
                Self::eval(stable, unstable, &Read::<BTreeMap<K, V>>::new())
                    .contains_key(key)
                    .then_some(())
                    .ok_or(OrderedMapRejection::UnknownPosition)
            }
            OrderedMapUpdate::Insert { .. } => unreachable!(),
        }
    }
}

impl<K, V, U> CausalCompaction<U> for ReconciledOrderedMap<K, V>
where
    K: Clone + Ord + Positioned,
    V: Clone,
    U: IsUnstableCore<OrderedMapUpdate<K, V>>,
{
    const DISABLE_R_WHEN_R: bool = true;
    const DISABLE_R_WHEN_NOT_R: bool = true;
}

impl<K, V, U> CausalStabilize<U> for ReconciledOrderedMap<K, V>
where
    K: Clone + Ord + Positioned<Seed = Tag>,
    V: Clone,
    U: IsUnstableCore<OrderedMapUpdate<K, V>>,
{
    const DISABLE_STABILIZE: bool = false;

    fn on_stabilize(event: &TaggedOp<Self::Update>, stable: &mut Self::Stable, unstable: &mut U)
    where
        U: IsUnstablePrune<Self::Update> + IsUnstableCore<Self::Update>,
    {
        apply_tagged(stable, event);
        // The update has already been applied, so POLog can skip its default apply.
        unstable.remove(event.id());
    }

    fn stabilization_candidates(
        frontier: &CausalFrontier,
        unstable: &U,
    ) -> Vec<TaggedOp<Self::Update>> {
        let lamport = frontier.sum();
        Sorted::<LwwPolicy>::linearize(unstable)
            .take_while(|op| op.lamport().val() <= lamport)
            .cloned()
            .collect()
    }
}

impl<K, V, U> CausalReset<U> for ReconciledOrderedMap<K, V>
where
    K: Clone + Ord + Positioned,
    V: Clone,
{
}

impl<K, V, U, Q> Eval<U, Q> for ReconciledOrderedMap<K, V>
where
    K: Clone + Ord + Positioned<Seed = Tag>,
    V: Clone,
    U: IsUnstableCore<OrderedMapUpdate<K, V>>,
    Q: QueryOperation,
    SequentialOrderedMap<K, V>: SequentialEval<Q, Update = OrderedMapUpdate<K, V>>,
{
    fn execute_query(stable: &SequentialOrderedMap<K, V>, unstable: &U, query: &Q) -> Q::Response {
        let state = Reconciled::<_, Sorted<LwwPolicy>>::fold_with(stable, unstable, apply_tagged);
        SequentialOrderedMap::eval(&state, query)
    }
}

/// A sequential map that retains removed positions as insertion anchors.
#[derive(Clone, Debug, PartialEq)]
pub struct SequentialOrderedMap<K, V>(BTreeMap<K, Option<V>>);

impl<K, V> Default for SequentialOrderedMap<K, V> {
    fn default() -> Self {
        Self(BTreeMap::new())
    }
}

impl<K, V> SequentialDataType for SequentialOrderedMap<K, V>
where
    K: Clone + Ord,
    V: Clone,
{
    type Rejection = OrderedMapRejection;
    type Update = OrderedMapUpdate<K, V>;

    fn apply(&mut self, update: &Self::Update) {
        match update {
            OrderedMapUpdate::Remove { key } => {
                if let Some(val) = self.0.get_mut(key) {
                    *val = None;
                }
            }
            OrderedMapUpdate::Insert { key, content } => {
                self.0.insert(key.clone(), Some(content.clone()));
            }
            OrderedMapUpdate::InsertAfter { .. } => {
                unreachable!("replicated insertions must be resolved before apply");
            }
        }
    }

    fn is_default(&self) -> bool {
        self.0.is_empty()
    }

    fn is_enabled(&self, update: &Self::Update) -> Result<(), Self::Rejection> {
        match update {
            OrderedMapUpdate::Insert { .. } => Ok(()),
            OrderedMapUpdate::Remove { key } => self
                .0
                .contains_key(key)
                .then_some(())
                .ok_or(OrderedMapRejection::UnknownPosition),
            OrderedMapUpdate::InsertAfter { .. } => unreachable!(),
        }
    }
}

impl<K, V> SequentialEval<Read<BTreeMap<K, V>>> for SequentialOrderedMap<K, V>
where
    K: Clone + Ord,
    V: Clone,
{
    fn eval(state: &Self, _: &Read<BTreeMap<K, V>>) -> BTreeMap<K, V> {
        state
            .0
            .iter()
            .filter_map(|(k, v)| v.as_ref().map(|v| (k.clone(), v.clone())))
            .collect()
    }
}

impl<K, V> SequentialEval<Read<Vec<V>>> for SequentialOrderedMap<K, V>
where
    K: Clone + Ord,
    V: Clone,
{
    fn eval(state: &Self, _: &Read<Vec<V>>) -> Vec<V> {
        state
            .0
            .values()
            .filter_map(Option::as_ref)
            .cloned()
            .collect()
    }
}

#[cfg(feature = "test_utils")]
impl<K: Ord + DeepSizeOf, V: DeepSizeOf> DeepSizeOf for SequentialOrderedMap<K, V> {
    fn deep_size_of_children(&self, context: &mut deepsize::Context) -> usize {
        self.0.deep_size_of_children(context)
    }
}

#[cfg(feature = "fuzz")]
impl<K, V, U> OpGenerator<U> for ReconciledOrderedMap<K, V>
where
    K: Clone + Ord + Positioned<Seed = Tag>,
    V: Clone + ValueGenerator,
    U: IsUnstableCore<OrderedMapUpdate<K, V>>,
{
    type Config = V::Config;

    fn generate(
        rng: &mut impl rand::Rng,
        config: &Self::Config,
        stable: &Self::Stable,
        unstable: &U,
    ) -> Self::Update {
        use rand::{RngExt, seq::IteratorRandom};

        let state = Self::eval(stable, unstable, &Read::<BTreeMap<K, V>>::new());
        if rng.random_ratio(1, 3)
            && let Some((key, _)) = state.iter().choose(rng)
        {
            return OrderedMapUpdate::Remove { key: key.clone() };
        }

        let after = std::iter::once(None)
            .chain(state.keys().map(Some))
            .choose(rng)
            .flatten()
            .cloned();
        OrderedMapUpdate::InsertAfter {
            after,
            content: V::generate(rng, config),
        }
    }
}

#[cfg(all(test, feature = "test_utils"))]
mod tests {
    use std::collections::BTreeMap;

    use moirai_protocol::{data_type::query::Read, state::po_log::VecLog};

    use crate::reconciled::ordered_map::ReconciledOrderedMap;

    use super::Position;

    type Log = VecLog<ReconciledOrderedMap<Position, char>>;

    #[cfg(feature = "fuzz")]
    #[ignore]
    #[test]
    fn fuzz_reconciled_ordered_map() {
        use moirai_fuzz::{
            config::{
                CallSampling, ChurnConfig, FuzzerConfig, MetricsSampling, Predicate,
                ReplicaSampling, RunConfig,
            },
            fuzzer::fuzzer,
        };

        let replica_zero =
            MetricsSampling::new(CallSampling::All, ReplicaSampling::Indices(vec![0]));

        let runs = vec![
            RunConfig::new(ChurnConfig::new(0.4, 0.6), 8, 10_000, None, None)
                .with_effect_time(replica_zero.clone())
                .with_log_size(replica_zero)
                .with_track_stability(ReplicaSampling::Indices(vec![0])),
        ];
        let config = FuzzerConfig::<Log, Read<BTreeMap<Position, char>>>::new(
            "reconciled_ordered_map",
            runs,
            Predicate::new(Read::new(), |a, b| a == b),
        );

        // The fuzzer reconnects replicas, delivers every update, and checks convergence.
        fuzzer(config);
    }
}
