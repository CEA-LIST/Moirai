use std::hash::Hash;

use crate::FxHashSet;

pub mod bootstrap;

pub fn set_from_slice<T>(slice: &[T]) -> FxHashSet<T>
where
    T: Eq + Hash + Clone,
{
    slice.iter().cloned().collect()
}
