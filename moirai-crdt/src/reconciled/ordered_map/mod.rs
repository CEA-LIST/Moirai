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

use std::{collections::BTreeMap, marker::PhantomData};

#[cfg(feature = "fuzz")]
use moirai_fuzz::generator::{op_generator::OpGenerator, value_generator::ValueGenerator};
use moirai_protocol::{
    clock::causal_frontier::CausalFrontier,
    data_type::{
        policy::LwwPolicy,
        query::{QueryOperation, Read},
        reconciliation::Reconciled,
        replicated::{
            CausalCompaction, CausalReset, CausalStabilize, Eval, Precondition, ReplicatedDataType,
        },
        sequential::SequentialEval,
    },
    event::{tag::Tag, tagged_op::TaggedOp},
    state::unstable_state::{IsUnstableCore, IsUnstablePrune},
};
mod position;
mod sequential;

pub use self::position::{Position, Positionable};
use crate::reconciled::{ordered_map::sequential::SequentialOrderedMap, reconciliation::Sorted};

pub struct ReconciledOrderedMap<K, V>(PhantomData<(K, V)>);

#[derive(Clone, Debug)]
#[cfg_attr(feature = "test_utils", derive(deepsize::DeepSizeOf))]
pub enum OrderedMapUpdate<K, V> {
    InsertAfter {
        after: Option<K>,
        value: V,
    },
    Remove {
        key: K,
    },
    // TODO: this is a temporary fix to avoid breaking the API. A user should never use the Insert update directly. We use it to convert a InsertAfter into an Insert without having type errors.
    #[non_exhaustive]
    Insert {
        key: K,
        value: V,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub enum OrderedMapRejection {
    UnknownPosition,
}

impl<K, V> ReplicatedDataType for ReconciledOrderedMap<K, V>
where
    K: Clone + Ord + Positionable,
    V: Clone,
{
    type Update = OrderedMapUpdate<K, V>;
    type Stable = SequentialOrderedMap<K, V>;
    type Rejection = OrderedMapRejection;
}

impl<K, V, U> Precondition<U> for ReconciledOrderedMap<K, V>
where
    K: Clone + Ord + Positionable<Seed = Tag>,
    V: Clone,
    U: IsUnstableCore<OrderedMapUpdate<K, V>>,
{
    fn is_enabled(
        stable: &SequentialOrderedMap<K, V>,
        unstable: &U,
        update: &OrderedMapUpdate<K, V>,
    ) -> Result<(), OrderedMapRejection> {
        match update {
            // It is always valid to insert at the beginning of the map
            OrderedMapUpdate::InsertAfter { after: None, .. } => Ok(()),
            OrderedMapUpdate::InsertAfter {
                after: Some(key), ..
            }
            | OrderedMapUpdate::Remove { key } => {
                // Only the last operation on this key in replay order determines visibility.
                let last = unstable
                    .iter()
                    .filter_map(|event| {
                        let (affected_key, visible) = match event.op() {
                            OrderedMapUpdate::InsertAfter { after, .. } => {
                                let position = K::position(after.as_ref(), event.tag());
                                return (position == *key).then_some((event, true));
                            }
                            OrderedMapUpdate::Insert { key, .. } => (key, true),
                            OrderedMapUpdate::Remove { key } => (key, false),
                        };
                        (affected_key == key).then_some((event, visible))
                    })
                    .max_by(|(a, _), (b, _)| Sorted::<LwwPolicy>::compare(a, b));

                last.map_or_else(|| stable.inner().contains_key(key), |(_, visible)| visible)
                    .then_some(())
                    .ok_or(OrderedMapRejection::UnknownPosition)
            }
            OrderedMapUpdate::Insert { .. } => unreachable!(),
        }
    }
}

impl<K, V, U> CausalCompaction<U> for ReconciledOrderedMap<K, V>
where
    K: Clone + Ord + Positionable,
    V: Clone,
    U: IsUnstableCore<OrderedMapUpdate<K, V>>,
{
    const DISABLE_R_WHEN_R: bool = true;
    const DISABLE_R_WHEN_NOT_R: bool = true;
}

impl<K, V, U> CausalStabilize<U> for ReconciledOrderedMap<K, V>
where
    K: Clone + Ord + Positionable<Seed = Tag>,
    V: Clone,
    U: IsUnstableCore<OrderedMapUpdate<K, V>>,
{
    const DISABLE_STABILIZE: bool = false;

    fn on_stabilize(event: &TaggedOp<Self::Update>, stable: &mut Self::Stable, unstable: &mut U)
    where
        U: IsUnstablePrune<Self::Update> + IsUnstableCore<Self::Update>,
    {
        stable.apply_tagged(event);
        // Removing the event signals to POLog that it has already been applied.
        unstable.remove(event.id());
    }

    fn stabilization_candidates(
        frontier: &CausalFrontier,
        unstable: &U,
    ) -> Vec<TaggedOp<Self::Update>> {
        let cutoff = frontier.sum();
        let mut candidates: Vec<_> = unstable
            .iter()
            .filter(|event| event.lamport().val() <= cutoff)
            .collect();
        candidates.sort_unstable_by(|a, b| Sorted::<LwwPolicy>::compare(a, b));
        candidates.into_iter().cloned().collect()
    }
}

impl<K, V, U> CausalReset<U> for ReconciledOrderedMap<K, V>
where
    K: Clone + Ord + Positionable,
    V: Clone,
{
}

impl<K, V, U, Q> Eval<U, Q> for ReconciledOrderedMap<K, V>
where
    K: Clone + Ord + Positionable<Seed = Tag>,
    V: Clone,
    U: IsUnstableCore<OrderedMapUpdate<K, V>>,
    Q: QueryOperation,
    SequentialOrderedMap<K, V>: SequentialEval<Q, Update = OrderedMapUpdate<K, V>>,
{
    fn execute_query(stable: &SequentialOrderedMap<K, V>, unstable: &U, query: &Q) -> Q::Response {
        let state =
            Reconciled::<_, Sorted<LwwPolicy>>::fold_with(stable, unstable, |stable, event| {
                stable.apply_tagged(event);
            });
        SequentialOrderedMap::eval(&state, query)
    }
}

#[cfg(feature = "fuzz")]
impl<K, V, U> OpGenerator<U> for ReconciledOrderedMap<K, V>
where
    K: Clone + Ord + Positionable<Seed = Tag>,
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
            value: V::generate(rng, config),
        }
    }
}

#[cfg(test)]
mod tests {
    use moirai_protocol::data_type::sequential::SequentialDataType;

    use super::{OrderedMapUpdate, SequentialOrderedMap};

    #[test]
    fn replay_removes_the_entry() {
        let mut state = SequentialOrderedMap::default();
        state.apply(&OrderedMapUpdate::Insert { key: 1, value: 'a' });
        state.apply(&OrderedMapUpdate::Remove { key: 1 });

        assert!(state.is_default());
    }

    #[cfg(feature = "fuzz")]
    #[ignore]
    #[test]
    fn fuzz_reconciled_ordered_map() {
        use std::collections::BTreeMap;

        use moirai_fuzz::{
            config::{
                CallSampling, ChurnConfig, FuzzerConfig, MetricsSampling, Predicate,
                ReplicaSampling, RunConfig,
            },
            fuzzer::fuzzer,
        };
        use moirai_protocol::{data_type::query::Read, state::po_log::MapLog};

        use super::{ReconciledOrderedMap, position::Position};

        type Log = MapLog<ReconciledOrderedMap<Position, char>>;

        let replica_zero =
            MetricsSampling::new(CallSampling::All, ReplicaSampling::Indices(vec![0]));

        let runs = vec![
            RunConfig::new(ChurnConfig::new(0.4, 0.6), 8, 100_000, None, None)
                .with_response_time(replica_zero.clone()),
        ];
        let config = FuzzerConfig::<Log, Read<BTreeMap<Position, char>>>::new(
            "reconciled_ordered_map",
            runs,
            Predicate::new(Read::new(), |a, b| a == b),
        );

        fuzzer(config);
    }
}
