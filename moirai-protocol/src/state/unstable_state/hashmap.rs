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

use std::{fmt::Debug, range::Range};

use rustc_hash::FxHashMap;

use crate::{
    clock::version_vector::{Seq, Version},
    event::{Event, id::EventId, tagged_op::TaggedOp},
    replica::ReplicaIdx,
    state::unstable_state::{IsUnstableCore, IsUnstablePrune},
};

impl<O> IsUnstableCore<O> for FxHashMap<EventId, TaggedOp<O>>
where
    O: Debug + Clone,
{
    fn append(&mut self, event: Event<O>) {
        let tagged_op = TaggedOp::from(&event);
        self.insert(tagged_op.id().clone(), tagged_op);
    }

    fn get(&self, event_id: &EventId) -> Option<&TaggedOp<O>> {
        self.get(event_id)
    }

    fn predecessors(&self, version: &Version) -> Vec<&TaggedOp<O>> {
        self.values()
            .filter(|to| to.id().is_predecessor_of(version))
            .collect()
    }

    fn iter<'a>(&'a self) -> impl Iterator<Item = &'a TaggedOp<O>>
    where
        O: 'a,
    {
        self.values()
    }

    fn replica_events<'a>(
        &'a self,
        replica_idx: ReplicaIdx,
        range: Range<Seq>,
    ) -> impl Iterator<Item = &'a TaggedOp<O>>
    where
        O: 'a,
    {
        self.iter().filter_map(move |(id, to)| {
            if id.idx() == replica_idx && range.contains(&id.seq()) {
                Some(to)
            } else {
                None
            }
        })
    }

    fn len(&self) -> usize {
        self.len()
    }

    fn is_empty(&self) -> bool {
        self.is_empty()
    }
}

impl<O> IsUnstablePrune<O> for FxHashMap<EventId, TaggedOp<O>>
where
    O: Debug + Clone,
{
    fn remove(&mut self, event_id: &EventId) {
        Self::remove(self, event_id);
    }

    fn retain<T>(&mut self, predicate: T)
    where
        T: Fn(&TaggedOp<O>) -> bool,
    {
        Self::retain(self, |_, to| predicate(to));
    }

    fn clear(&mut self) {
        Self::clear(self);
    }
}
