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

use std::{cmp::Ordering, marker::PhantomData};

use moirai_protocol::{
    data_type::{policy::Policy, reconciliation::Reconciliation},
    event::tagged_op::TaggedOp,
    state::unstable_state::IsUnstableCore,
};

/// Reconciles a log by sorting borrowed events with `P`.
///
/// `P` must provide a deterministic order compatible with causality. For example,
/// `Sorted<LwwPolicy>` orders by increasing timestamp, then event identity.
pub struct Sorted<P>(PhantomData<fn() -> P>);

impl<P: Policy> Sorted<P> {
    pub(crate) fn compare<O>(a: &TaggedOp<O>, b: &TaggedOp<O>) -> Ordering {
        // Some policies tie on distinct events. Break those ties by event identity.
        P::compare(a.tag(), b.tag()).then_with(|| a.id().cmp_identity(b.id()))
    }
}

impl<O, U, P> Reconciliation<O, U> for Sorted<P>
where
    U: IsUnstableCore<O>,
    P: Policy,
{
    fn linearize<'a>(log: &'a U) -> impl Iterator<Item = &'a TaggedOp<O>>
    where
        O: 'a,
    {
        let mut events: Vec<_> = log.iter().collect();
        events.sort_unstable_by(|a, b| Self::compare(a, b));
        events.into_iter()
    }
}
