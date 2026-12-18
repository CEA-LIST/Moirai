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

use std::collections::BTreeMap;

#[cfg(feature = "test_utils")]
use deepsize::DeepSizeOf;
use moirai_protocol::{
    data_type::{
        query::Read,
        sequential::{SequentialDataType, SequentialEval},
    },
    event::{tag::Tag, tagged_op::TaggedOp},
};

use crate::reconciled::ordered_map::{
    OrderedMapRejection, OrderedMapUpdate, position::Positionable,
};

// A sequential map containing the visible entries in document order.
#[derive(Clone, Debug, PartialEq)]
pub struct SequentialOrderedMap<K, V>(BTreeMap<K, V>);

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
                self.0.remove(key);
            }
            OrderedMapUpdate::Insert { key, value } => {
                self.0.insert(key.clone(), value.clone());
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
        state.0.clone()
    }
}

impl<K, V> SequentialEval<Read<Vec<V>>> for SequentialOrderedMap<K, V>
where
    K: Clone + Ord,
    V: Clone,
{
    fn eval(state: &Self, _: &Read<Vec<V>>) -> Vec<V> {
        state.0.values().cloned().collect()
    }
}

impl<K, V> SequentialOrderedMap<K, V>
where
    K: Clone + Ord + Positionable<Seed = Tag>,
    V: Clone,
{
    pub(crate) fn apply_tagged(&mut self, event: &TaggedOp<OrderedMapUpdate<K, V>>) {
        match event.op() {
            // We convert the InsertAfter into an Insert with a concrete key
            OrderedMapUpdate::InsertAfter { after, value } => {
                let key = K::position(after.as_ref(), event.tag());
                self.apply(&OrderedMapUpdate::Insert {
                    key,
                    value: value.clone(),
                });
            }
            update => self.apply(update),
        }
    }

    pub fn inner(&self) -> &BTreeMap<K, V> {
        &self.0
    }
}

#[cfg(feature = "test_utils")]
impl<K, V> DeepSizeOf for SequentialOrderedMap<K, V>
where
    K: Ord + DeepSizeOf,
    V: DeepSizeOf,
{
    fn deep_size_of_children(&self, context: &mut deepsize::Context) -> usize {
        self.0.deep_size_of_children(context)
    }
}
