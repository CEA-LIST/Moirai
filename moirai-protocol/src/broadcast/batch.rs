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

#[cfg(feature = "test_utils")]
use deepsize::DeepSizeOf;

use crate::{clock::version_vector::Version, event::Event, replica::ReplicaId};

#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "test_utils", derive(DeepSizeOf))]
pub struct Batch<O> {
    events: Vec<Event<O>>,
    version: Version,
}

impl<O> Batch<O> {
    pub const fn new(events: Vec<Event<O>>, version: Version) -> Self {
        Self { events, version }
    }

    pub fn into_events(self) -> Vec<Event<O>> {
        self.events
    }

    pub const fn events(&self) -> &Vec<Event<O>> {
        &self.events
    }

    pub const fn version(&self) -> &Version {
        &self.version
    }

    pub fn origin_id(&self) -> &ReplicaId {
        self.version.origin_id()
    }
}

impl<O> Display for Batch<O>
where
    O: Debug,
{
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "Batch {{ events: [")?;
        let mut first = true;
        for event in &self.events {
            if !first {
                write!(f, ", ")?;
            }
            write!(f, "{}", event.id())?;
            first = false;
        }
        write!(f, "], version: {} }}", self.version)
    }
}
