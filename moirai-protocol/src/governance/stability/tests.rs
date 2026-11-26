//! The inline tests of `governance::stability` at 388715b (akira/detune-component),
//! ported by DT.164a1 onto 356242b's API. Oracle file: `stability.rs` declares it as
//! `#[cfg(test)] mod tests;`, so the names stay `governance::stability::tests::*`.
//! Spec: cea-cdrt-knowledge/spec/items/DT.164a1.md.

use super::*;

#[test]
fn an_empty_frontier_holds_every_prune_back() {
    assert_eq!(NothingStable.stable_seq("anybody"), 0);
}
