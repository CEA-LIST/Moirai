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

use std::{
    cmp::Ordering,
    fmt::Debug,
    hash::{Hash, Hasher},
    rc::Rc,
};

#[cfg(feature = "test_utils")]
use deepsize::DeepSizeOf;
use moirai_protocol::{
    data_type::policy::{LwwPolicy, Policy},
    event::tag::Tag,
};

/// A Positionable type can be Positionable in a dense total order and
/// derived from another one, like in a linked list.
/// It is used to order insertions in an OrderedMap.
pub trait Positionable {
    type Seed;

    /// Build the position of an insertion after `parent`. `None` denotes the head.
    fn position(left: Option<&Self>, seed: &Self::Seed) -> Self;
}

/// An insertion path whose nodes are shared with its descendants.
/// Its a kind of linked list.
#[derive(Clone, Debug)]
pub struct Position(Rc<PositionLink>);

impl Position {
    pub fn new(parent: Option<&Position>, tag: Tag) -> Self {
        let parent_link = parent.map(|p| Rc::clone(&p.0));
        Self(Rc::new(PositionLink::new(parent_link, tag)))
    }
}

/// Contains a Tag that uniquely idenfities the insertion and a reference to the parent PositionLink.
#[derive(Debug, Hash)]
struct PositionLink {
    parent: Option<Rc<PositionLink>>,
    tag: Tag,
    // The depth of the node in the insertion path.
    // It is used to avoid deep recursion when comparing two positions.
    depth: usize,
}

impl PositionLink {
    pub fn new(parent: Option<Rc<PositionLink>>, tag: Tag) -> Self {
        let depth = parent.as_ref().map_or(1, |p| p.depth + 1);
        Self { parent, tag, depth }
    }
}

impl Drop for PositionLink {
    fn drop(&mut self) {
        // Remove the link to the parent to avoid deep recursion when dropping a long insertion path.
        let mut parent = self.parent.take();
        // We drop the parent only if it is not shared with other positions.
        while let Some(mut node) = parent.and_then(Rc::into_inner) {
            parent = node.parent.take();
        }
    }
}

/// Particular implementation of Positionable where the seed is a Tag.
impl Positionable for Position {
    type Seed = Tag;

    fn position(left: Option<&Self>, seed: &Tag) -> Self {
        Position::new(left, seed.clone())
    }
}

impl PartialEq for Position {
    fn eq(&self, other: &Self) -> bool {
        self.0.depth == other.0.depth && self.cmp(other).is_eq()
    }
}

impl Hash for Position {
    fn hash<H>(&self, state: &mut H)
    where
        H: Hasher,
    {
        self.0.tag.hash(state);
    }
}

impl Eq for Position {}

impl Ord for Position {
    fn cmp(&self, other: &Self) -> Ordering {
        let (mut left, mut right) = (&self.0, &other.0);
        let mut order = left.depth.cmp(&right.depth);
        while left.depth > right.depth {
            left = left.parent.as_ref().unwrap();
        }
        while right.depth > left.depth {
            right = right.parent.as_ref().unwrap();
        }

        // Walk toward the root. A difference closer to the root takes precedence.
        while !Rc::ptr_eq(left, right) {
            // TODO: make the policy configurable. For now, we use LWW to break ties between siblings.
            let sibling_order = LwwPolicy::compare(&right.tag, &left.tag);
            if !sibling_order.is_eq() {
                order = sibling_order;
            }
            let (Some(left_parent), Some(right_parent)) = (&left.parent, &right.parent) else {
                break;
            };
            left = left_parent;
            right = right_parent;
        }
        order
    }
}

impl PartialOrd for Position {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(feature = "test_utils")]
impl DeepSizeOf for PositionLink {
    fn deep_size_of_children(&self, context: &mut deepsize::Context) -> usize {
        self.tag.deep_size_of_children(context)
    }
}

#[cfg(feature = "test_utils")]
impl DeepSizeOf for Position {
    fn deep_size_of_children(&self, context: &mut deepsize::Context) -> usize {
        let mut size = 0;
        let mut node = Some(&self.0);
        while let Some(current) = node {
            let node_size = current.deep_size_of_children(context);
            if node_size == 0 {
                break;
            }
            size += node_size;
            node = current.parent.as_ref();
        }
        size
    }
}
