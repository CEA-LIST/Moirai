use std::marker::PhantomData;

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
        events.sort_unstable_by(|a, b| {
            // Some policies tie on distinct events. Break those ties by event identity.
            P::compare(a.tag(), b.tag()).then_with(|| a.id().cmp_identity(b.id()))
        });
        events.into_iter()
    }
}
