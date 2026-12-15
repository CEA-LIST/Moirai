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

use std::{any::type_name, fmt::Display};

use deepsize::DeepSizeOf;
use moirai_protocol::{
    commitment::{commit_log::CommitmentLog, protocol::AtomicBroadcastProtocol},
    data_type::replicated::ReplicatedDataType,
    state::{cache::CachedLog, log::IsLog, po_log::POLog},
};
use serde::{Deserialize, Serialize};

/// A node in the footprint tree, representing a log and its children
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct FootprintNode {
    /// Log type name
    pub name: String,
    /// Size of the log in bytes, including its children
    pub inclusive_bytes: usize,
    /// Children of the log, if any
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub children: Vec<Self>,
}

impl FootprintNode {
    /// A leaf node has no children, and its size is the size of the log itself
    /// # Example
    /// The PO-Log is a leaf node.
    pub fn leaf<T>(value: &T) -> Self
    where
        T: DeepSizeOf,
    {
        Self {
            name: type_name::<T>().to_owned(),
            inclusive_bytes: value.deep_size_of(),
            children: Vec::new(),
        }
    }

    /// A parent node has children, and its size is the size of the log itself plus the size of its children
    /// # Example
    /// The UWMapLog is a parent node, and its children are the values in the map.
    pub fn parent<T>(value: &T, children: Vec<Self>) -> Self
    where
        T: DeepSizeOf,
    {
        Self {
            name: type_name::<T>().to_owned(),
            inclusive_bytes: value.deep_size_of(),
            children,
        }
    }
}

impl Display for FootprintNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} ({} bytes)", self.name, self.inclusive_bytes)?;
        if !self.children.is_empty() {
            writeln!(f, " {{")?;
            for child in &self.children {
                writeln!(f, "  {}", child)?;
            }
            write!(f, "}}")?;
        }
        Ok(())
    }
}

pub trait LogFootprint {
    fn footprint(&self) -> FootprintNode;
}

//* Default implementation of LogFootprint for common logs */
impl<O, U> LogFootprint for POLog<O, U>
where
    O: ReplicatedDataType,
    Self: DeepSizeOf,
{
    fn footprint(&self) -> FootprintNode {
        FootprintNode::leaf(self)
    }
}

impl<L, V> LogFootprint for CachedLog<L, V>
where
    L: IsLog + LogFootprint,
    Self: DeepSizeOf,
{
    fn footprint(&self) -> FootprintNode {
        FootprintNode::parent(self, vec![self.inner().footprint()])
    }
}

impl<L, A> LogFootprint for CommitmentLog<L, A>
where
    L: IsLog + LogFootprint,
    A: AtomicBroadcastProtocol<L>,
    Self: DeepSizeOf,
{
    fn footprint(&self) -> FootprintNode {
        let child = self.child().footprint();
        let child_bytes = child.inclusive_bytes;
        let mut root = FootprintNode::parent(self, vec![child]);
        // The inclusive total already counts allocations shared with the child once.
        root.children.push(FootprintNode {
            name: "Commitment overhead".to_owned(),
            inclusive_bytes: root.inclusive_bytes.saturating_sub(child_bytes),
            children: Vec::new(),
        });
        root
    }
}

impl<L: LogFootprint + DeepSizeOf> LogFootprint for Box<L> {
    fn footprint(&self) -> FootprintNode {
        FootprintNode::parent(self, vec![(**self).footprint()])
    }
}
