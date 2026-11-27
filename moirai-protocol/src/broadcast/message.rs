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

use std::marker::PhantomData;

#[cfg(feature = "test_utils")]
use deepsize::DeepSizeOf;

use crate::{
    broadcast::{batch::Batch, internalizer::Resolver, since::Since},
    event::Event,
};

pub mod kind {
    #[cfg(feature = "test_utils")]
    use deepsize::DeepSizeOf;

    #[derive(Debug, Clone, Copy, Default)]
    #[cfg_attr(feature = "test_utils", derive(DeepSizeOf))]
    pub struct Any;
    #[derive(Debug, Clone, Copy, Default)]
    #[cfg_attr(feature = "test_utils", derive(DeepSizeOf))]
    pub struct Event;
    #[derive(Debug, Clone, Copy, Default)]
    #[cfg_attr(feature = "test_utils", derive(DeepSizeOf))]
    pub struct Batch;
    #[derive(Debug, Clone, Copy, Default)]
    #[cfg_attr(feature = "test_utils", derive(DeepSizeOf))]
    pub struct Since;
}

pub type EventMessage<P> = Message<P, kind::Event>;
pub type BatchMessage<P> = Message<P, kind::Batch>;
pub type SinceMessage = Message<(), kind::Since>;

#[derive(Debug, Clone)]
#[cfg_attr(feature = "test_utils", derive(DeepSizeOf))]
pub struct Message<P, K = kind::Any> {
    payload: Payload<P>,
    resolver: Resolver,
    _kind: PhantomData<K>,
}

// The governance fields make Event the large variant; boxing it would cost an allocation per frame.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone)]
#[cfg_attr(feature = "test_utils", derive(DeepSizeOf))]
pub enum Payload<P> {
    Event(Event<P>),
    Batch(Batch<P>),
    Since(Since),
}

impl<P, K> Message<P, K> {
    pub const fn resolver(&self) -> &Resolver {
        &self.resolver
    }
}

impl<P> Message<P> {
    pub const fn new(payload: Payload<P>, resolver: Resolver) -> Self {
        Self {
            payload,
            resolver,
            _kind: PhantomData,
        }
    }

    pub const fn payload(&self) -> &Payload<P> {
        &self.payload
    }
}

impl<P> Message<P, kind::Event> {
    pub const fn new(event: Event<P>, resolver: Resolver) -> Self {
        Self {
            payload: Payload::Event(event),
            resolver,
            _kind: PhantomData,
        }
    }

    pub fn event(&self) -> &Event<P> {
        match &self.payload {
            Payload::Event(event) => event,
            _ => unreachable!("EventMessage is expected to hold an event payload"),
        }
    }
}

impl<P> Message<P, kind::Batch> {
    pub const fn new(batch: Batch<P>, resolver: Resolver) -> Self {
        Self {
            payload: Payload::Batch(batch),
            resolver,
            _kind: PhantomData,
        }
    }

    pub fn batch(&self) -> &Batch<P> {
        match &self.payload {
            Payload::Batch(batch) => batch,
            _ => unreachable!("BatchMessage is expected to hold a batch payload"),
        }
    }

    pub fn into_batch(self) -> Batch<P> {
        match self.payload {
            Payload::Batch(batch) => batch,
            _ => unreachable!("BatchMessage is expected to hold a batch payload"),
        }
    }

    pub fn into_parts(self) -> (Batch<P>, Resolver) {
        match self.payload {
            Payload::Batch(batch) => (batch, self.resolver),
            _ => unreachable!("BatchMessage is expected to hold a batch payload"),
        }
    }
}

impl<P> Message<P, kind::Since> {
    pub const fn new(since: Since, resolver: Resolver) -> Self {
        Self {
            payload: Payload::Since(since),
            resolver,
            _kind: PhantomData,
        }
    }

    pub fn since(&self) -> &Since {
        match &self.payload {
            Payload::Since(since) => since,
            _ => unreachable!("SinceMessage is expected to hold a since payload"),
        }
    }
}
