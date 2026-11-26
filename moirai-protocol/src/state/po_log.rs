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

use std::fmt::{self, Debug};

#[cfg(feature = "test_utils")]
use deepsize::DeepSizeOf;
use rustc_hash::FxHashMap;

use crate::{
    clock::{causal_frontier::CausalFrontier, version_vector::Version},
    data_type::{
        query::QueryOperation,
        replicated::{
            CausalCompaction, CausalReset, CausalStabilize, Eval, Precondition, RedundancyRelation,
            ReplicatedDataType, Reset, Stabilization, Stable,
        },
        sequential::SequentialDataType,
    },
    event::{Event, id::EventId, lamport::Lamport, tagged_op::TaggedOp},
    state::{
        effect_context::EffectContext,
        event_graph::EventGraph,
        log::{EvalNested, IsLog},
        trace,
        unstable_state::{IsUnstableCore, IsUnstablePrune},
    },
};

pub type VecLog<R> = POLog<R, Vec<TaggedOp<<R as ReplicatedDataType>::Update>>>;
pub type MapLog<R> = POLog<R, FxHashMap<EventId, TaggedOp<<R as ReplicatedDataType>::Update>>>;
pub type GraphLog<R> = POLog<R, EventGraph<<R as ReplicatedDataType>::Update>>;

#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(bound(
        serialize = "Stable<R>: serde::Serialize, U: serde::Serialize",
        deserialize = "Stable<R>: serde::Deserialize<'de>, U: serde::Deserialize<'de>"
    ))
)]
pub struct POLog<R, U>
where
    R: ReplicatedDataType,
{
    pub(crate) stable: Stable<R>,
    pub(crate) unstable: U,
}

impl<R, U> Clone for POLog<R, U>
where
    R: ReplicatedDataType,
    Stable<R>: Clone,
    U: Clone,
{
    fn clone(&self) -> Self {
        Self {
            stable: self.stable.clone(),
            unstable: self.unstable.clone(),
        }
    }
}

impl<R, U> Debug for POLog<R, U>
where
    R: ReplicatedDataType,
    Stable<R>: Debug,
    U: Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("POLog")
            .field("stable", &self.stable)
            .field("unstable", &self.unstable)
            .finish()
    }
}

impl<R, U> IsLog for POLog<R, U>
where
    R: ReplicatedDataType
        + Precondition<U>
        + CausalCompaction<U>
        + CausalStabilize<U>
        + CausalReset<U>,
    U: IsUnstableCore<R::Update> + IsUnstablePrune<R::Update> + Default + Debug,
{
    type Command = R::Update;
    type Update = R::Update;
    type Rejection = R::Rejection;

    fn adopted_from(&mut self, donor: &Version) {
        self.unstable.rebind(donor.resolver());
    }

    fn new() -> Self {
        Self {
            stable: Stable::<R>::default(),
            unstable: U::default(),
        }
    }

    fn prepare(&self, command: Self::Command) -> Self::Update {
        command
    }

    fn is_enabled(&self, op: &Self::Update) -> Result<(), Self::Rejection> {
        R::is_enabled(&self.stable, &self.unstable, op)
    }

    fn effect(&mut self, event: Event<Self::Update>, _ctx: &mut EffectContext<'_>) {
        let new_tagged_op = TaggedOp::from(&event);
        if R::redundant_itself(&new_tagged_op, &self.stable, self.unstable.iter()) {
            trace::note_redundant_on_arrival();
            if !<R as CausalCompaction<U>>::DISABLE_R_WHEN_R {
                self.prune_redundant_ops(
                    R::redundant_by_when_redundant,
                    &new_tagged_op,
                    event.version(),
                );
            }
        } else {
            if !R::DISABLE_R_WHEN_NOT_R {
                self.prune_redundant_ops(
                    R::redundant_by_when_not_redundant,
                    &new_tagged_op,
                    event.version(),
                );
            }
            self.unstable.append(event);
            trace::note_applied();
        }
    }

    fn stabilize(&mut self, frontier: &CausalFrontier) {
        match R::causal_stabilize(frontier, &self.stable, &self.unstable) {
            Stabilization::Regular => {
                // 1. select all ops in unstable that are predecessors of a version
                // 2. for each of them, call stabilize, which may modify stable and/or unstable
                // 3. if the operation is still in unstable, apply the op to stable and remove it from unstable

                let candidates = self
                    .unstable
                    .iter()
                    .filter(|tagged_op| frontier.contains(tagged_op.id()))
                    .cloned()
                    .collect::<Vec<_>>();

                for tagged_op in candidates {
                    R::on_stabilize(&tagged_op, &mut self.stable, &mut self.unstable);
                    if self.unstable.get(tagged_op.id()).is_some() {
                        R::Stable::apply(&mut self.stable, tagged_op.op());
                        self.unstable.remove(tagged_op.id());
                    }
                }
            }
            Stabilization::Critical {
                frontier: cut,
                stable,
            } => {
                self.unstable.prune_predecessors(&cut);
                self.stable = stable;
            }
            Stabilization::None => {}
        }
    }

    fn redundant_by_parent(&mut self, version: &Version, conservative: bool) {
        trace::note_reset();
        match R::reset(version, conservative, &self.stable, &self.unstable) {
            Reset::Inject(ops) => {
                for op in ops {
                    let event_id = EventId::from(version);
                    let lamport = Lamport::from(version);
                    let event = Event::new(event_id, lamport, op, version.clone());
                    self.unstable.append(event);
                }
            }
            Reset::Prune => {
                self.stable = Stable::<R>::default();
                if conservative {
                    self.unstable.retain(|tagged_op| {
                        let dominated = tagged_op.id().is_predecessor_of(version);
                        if dominated {
                            trace::note_superseded(tagged_op.id(), false);
                        }
                        !dominated
                    })
                } else {
                    if trace::is_enabled() {
                        for op in self.unstable.iter() {
                            trace::note_superseded(op.id(), false);
                        }
                    }
                    self.unstable.clear();
                }
            }
        }
    }

    fn is_default(&self) -> bool {
        self.stable.is_default() && self.unstable.is_empty()
    }
}

impl<O, U> Default for POLog<O, U>
where
    O: ReplicatedDataType,
    U: Default,
{
    fn default() -> Self {
        Self {
            stable: Default::default(),
            unstable: Default::default(),
        }
    }
}

impl<R, U> POLog<R, U>
where
    R: ReplicatedDataType,
{
    pub const fn from_parts(stable: Stable<R>, unstable: U) -> Self {
        Self { stable, unstable }
    }

    pub fn from_stable(stable: Stable<R>) -> Self
    where
        U: Default,
    {
        Self::from_parts(stable, U::default())
    }

    pub const fn stable(&self) -> &Stable<R> {
        &self.stable
    }

    pub const fn unstable(&self) -> &U {
        &self.unstable
    }
}

impl<R, U> POLog<R, U>
where
    R: ReplicatedDataType + CausalCompaction<U>,
    U: IsUnstablePrune<R::Update> + IsUnstableCore<R::Update>,
{
    fn prune_redundant_ops(
        &mut self,
        rdnt: RedundancyRelation<R::Update>,
        new_tagged_op: &TaggedOp<R::Update>,
        version: &Version,
    ) {
        R::compact_stable(&mut self.stable, rdnt, new_tagged_op);
        self.unstable.retain(|old_tagged_op| {
            //* Note: the new operation is not in the log at this point.
            let is_conc = !old_tagged_op.id().is_predecessor_of(version);

            let redundant = rdnt(
                old_tagged_op.op(),
                Some(old_tagged_op.tag()),
                is_conc,
                new_tagged_op,
            );
            if redundant {
                trace::note_superseded(old_tagged_op.id(), is_conc);
            }
            !redundant
        });
    }
}

impl<Q, R, U> EvalNested<Q> for POLog<R, U>
where
    Q: QueryOperation,
    R: ReplicatedDataType + Eval<U, Q>,
{
    fn execute_query(&self, q: &Q) -> Q::Response {
        R::execute_query(&self.stable, &self.unstable, q)
    }
}

#[cfg(feature = "test_utils")]
impl<O, U> DeepSizeOf for POLog<O, U>
where
    O: ReplicatedDataType,
    Stable<O>: DeepSizeOf,
    U: DeepSizeOf,
{
    fn deep_size_of_children(&self, context: &mut deepsize::Context) -> usize {
        self.stable.deep_size_of_children(context) + self.unstable.deep_size_of_children(context)
    }
}
