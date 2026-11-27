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

use std::fmt::{Debug, Display};

use crate::{
    clock::{causal_frontier::CausalFrontier, version_vector::Version},
    data_type::query::{QueryOperation, Read},
    event::Event,
    replica::ReplicaId,
    state::effect_context::EffectContext,
};

pub trait IsLog: Default {
    /// Client input command type
    type Command: Debug + Clone;
    /// Stored operation type
    type Update: Debug + Clone;
    /// Rejection type for operations that are not enabled in the current state
    type Rejection: Debug + Display;

    fn new() -> Self {
        Self::default()
    }

    /// Name the replica hosting this log, independently of its member index.
    fn hosted_by(&mut self, _id: &ReplicaId) {}

    /// Rebind local bookkeeping after adoption; `donor` uses the host's resolver.
    fn adopted_from(&mut self, _donor: &Version) {}

    /// Report the types and paths of objects created when this log is created,
    /// including children that exist from the start. Visit them in a fixed order
    /// without constructing any logs. By default, report nothing.
    fn visit_initial_objects(_ctx: &mut EffectContext<'_>) {}

    /// Prepare a client command as the operation stored and replicated by this log.
    fn prepare(&self, command: Self::Command) -> Self::Update;

    /// Check if an update operation is enabled in the current state.
    fn is_enabled(&self, _op: &Self::Update) -> Result<(), Self::Rejection> {
        Ok(())
    }

    /// Apply an event to the log, updating the state.
    fn effect(&mut self, event: Event<Self::Update>, ctx: &mut EffectContext<'_>);

    /// Evaluate a query operation on the log, returning a value.
    fn eval<Q>(&self, q: &Q) -> Q::Response
    where
        Q: QueryOperation,
        Self: EvalNested<Q>,
    {
        Self::execute_query(self, q)
    }

    fn stabilize(&mut self, frontier: &CausalFrontier);

    /// Prune the log by removing events that are redundant.
    fn redundant_by_parent(&mut self, version: &Version, conservative: bool);

    /// Check if the log is in its default state (no events).
    /// # Note
    /// Default state is a structural property of the log, not a semantic property of the underlying CRDT.
    /// For example, a log may be in its default state even if the underlying CRDT has been mutated,
    /// if the log has been pruned to remove all events.
    fn is_default(&self) -> bool;
}

pub trait EvalNested<Q>
where
    Q: QueryOperation,
{
    fn execute_query(&self, q: &Q) -> Q::Response;
}

impl<L, V> EvalNested<Read<Box<V>>> for Box<L>
where
    L: EvalNested<Read<V>>,
{
    fn execute_query(&self, _q: &Read<Box<V>>) -> Box<V> {
        Box::new((**self).execute_query(&Read::<V>::new()))
    }
}

/// Explicit indirection for inline recursive logs.
impl<L: IsLog> IsLog for Box<L> {
    type Command = L::Command;
    type Update = L::Update;
    type Rejection = Box<L::Rejection>;

    fn new() -> Self {
        Self::new(L::new())
    }

    fn visit_initial_objects(ctx: &mut EffectContext<'_>) {
        L::visit_initial_objects(ctx);
    }

    fn hosted_by(&mut self, id: &ReplicaId) {
        (**self).hosted_by(id);
    }

    fn adopted_from(&mut self, donor: &Version) {
        (**self).adopted_from(donor);
    }

    fn prepare(&self, command: Self::Command) -> Self::Update {
        (**self).prepare(command)
    }

    fn is_enabled(&self, op: &Self::Update) -> Result<(), Self::Rejection> {
        (**self).is_enabled(op).map_err(Box::new)
    }

    fn effect(&mut self, event: Event<Self::Update>, ctx: &mut EffectContext<'_>) {
        (**self).effect(event, ctx);
    }

    fn stabilize(&mut self, frontier: &CausalFrontier) {
        (**self).stabilize(frontier);
    }

    fn redundant_by_parent(&mut self, version: &Version, conservative: bool) {
        (**self).redundant_by_parent(version, conservative);
    }

    fn is_default(&self) -> bool {
        (**self).is_default()
    }
}
