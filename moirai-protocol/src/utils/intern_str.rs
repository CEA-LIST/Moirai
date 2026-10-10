//! The path the ported governance code names the interner by.
//!
//! `akira/governance-plane` keeps the interner at `utils::intern_str`; the model
//! plane moved it to [`crate::broadcast::internalizer`]. This module re-exports
//! the model plane's types under the old path, so the ported files compile
//! unchanged and there is still one interner.

pub use crate::broadcast::internalizer::{Interner, Resolver, Translator};
