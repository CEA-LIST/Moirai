//! DT.164a2 oracle shim (spec: cea-cdrt-knowledge/spec/items/DT.164a2.md): the
//! names `dt164a2_gate.rs` takes from here, on this tree's API (port design
//! section 2.3). Its twin `side_388715b.rs` gives the same names on 388715b.

use std::convert::Infallible;

use moirai_protocol::{
    broadcast::{
        internalizer::Interner,
        message::EventMessage,
        tcsb::{AdoptRefused, IsTcsb, StabilitySnapshot, StateSnapshot, Tcsb},
    },
    clock::{causal_frontier::CausalFrontier, version_vector::Version},
    event::Event,
    governance::{
        hash::Hash,
        signature::{Attestation, Authorship, EventAuthenticator, EventSignature},
    },
    replica::{IssueError, Replica, ReplicaId},
    state::{effect_context::EffectContext, log::IsLog},
};

pub type T = Tcsb<u32>;
pub type Rep = Replica<Rec, Tcsb<u32>>;

/// The log every keyed replica here signs for (hook H1: the log is its text).
const LOG: &str = "dt164a2-log";

pub fn tcsb(id: &str, members: &[&str]) -> T {
    let mut interner = Interner::new();
    let (idx, _) = interner.intern(&ReplicaId::from(id));
    for member in members {
        interner.intern(&ReplicaId::from(*member));
    }
    T::new(idx, interner)
}

pub fn replica(id: &str, members: &[&str]) -> Rep {
    Rep::bootstrap(ReplicaId::from(id), members)
}

pub fn origin<O>(event: &Event<O>) -> String {
    event.id().origin_id().to_string()
}

pub fn keys(t: &mut T) {
    t.set_authenticator(Box::new(Keys), LOG.to_string());
}

pub fn keys_replica(r: &mut Rep) {
    r.set_authenticator(Box::new(Keys), LOG);
}

pub fn held_len(t: &T) -> usize {
    t.held_len()
}

pub fn stability(r: &Rep) -> StabilitySnapshot {
    r.tcsb().stability()
}

pub fn send_checked(r: &mut Rep, cmd: u32) -> Result<EventMessage<u32>, IssueError<Infallible>> {
    r.send_checked(cmd)
}

pub fn try_adopt(
    r: &mut Rep,
    snapshot: StateSnapshot<u32>,
    state: Rec,
) -> Result<(), AdoptRefused> {
    r.try_adopt(snapshot, state)
}

pub fn refuted_in_suffix(r: &Rep, snapshot: &StateSnapshot<u32>) -> usize {
    r.tcsb().refuted_in_suffix(snapshot)
}

/// A log that keeps what it is given, `(origin, seq, op)`, in delivery order.
#[derive(Debug, Default, Clone)]
pub struct Rec(pub Vec<(String, usize, u32)>);

impl IsLog for Rec {
    type Command = u32;
    type Update = u32;
    type Rejection = Infallible;

    fn prepare(&self, command: u32) -> u32 {
        command
    }

    fn effect(&mut self, event: Event<u32>, _ctx: &mut EffectContext<'_>) {
        self.0.push((origin(&event), event.id().seq(), *event.op()));
    }

    fn stabilize(&mut self, _frontier: &CausalFrontier) {}

    fn redundant_by_parent(&mut self, _version: &Version, _conservative: bool) {}

    fn is_default(&self) -> bool {
        self.0.is_empty()
    }
}

/// The scripted authenticator; its answers are `super::signature_of`,
/// `super::digest_of` and `super::attest`, whatever the log.
#[derive(Debug)]
pub struct Keys;

impl EventAuthenticator<u32> for Keys {
    fn sign(&self, event: &Event<u32>) -> Option<EventSignature> {
        super::signature_of(event)
    }
    fn authorship(&self, event: &Event<u32>) -> Authorship {
        super::attest(event).authorship
    }
    fn digest(&self, event: &Event<u32>) -> Option<Hash> {
        super::digest_of(event)
    }
    fn sign_for(&self, _log: &str, event: &Event<u32>) -> Option<EventSignature> {
        super::signature_of(event)
    }
    fn digest_for(&self, _log: &str, event: &Event<u32>) -> Option<Hash> {
        super::digest_of(event)
    }
    fn attest_for(&self, _log: &str, event: &Event<u32>) -> Attestation {
        super::attest(event)
    }
}

/// Design section 2.3, the `Tcsb` and `Replica` halves, with the signatures it
/// fixes. No trait is in scope in this module, so every name resolves only as
/// an inherent item (hook H13).
mod surface {
    use std::convert::Infallible;

    use moirai_protocol::{
        broadcast::{
            message::EventMessage,
            tcsb::{
                AdoptRefused, IssueRefused, IssueWitness, MAX_HELD, MAX_HELD_PER_ORIGIN,
                StateSnapshot, Tcsb,
            },
        },
        clock::version_vector::Seq,
        governance::{
            admission::AdmissionOracle, gref::Gref, hash::Hash, signature::EventAuthenticator,
        },
        replica::{DeliveryObserver, IssueError, Replica},
    };

    use super::Rec;

    type T = Tcsb<u32>;
    type Rep = Replica<Rec, Tcsb<u32>>;
    type Issued = Result<EventMessage<u32>, IssueError<Infallible>>;

    #[test]
    fn dt164a2_surface_of_design_2_3() {
        let _: fn(&mut T, u32, Gref, Vec<Hash>) -> EventMessage<u32> = T::send_in_context;
        let _: fn(&T) -> Vec<Hash> = T::causal_frontier;
        let _: fn(&mut T) = T::drain_held;
        let _: fn(&mut T) = T::refresh_denominator;
        let _: fn(&mut T, Box<dyn AdmissionOracle>) = T::set_oracle;
        let _: fn(&mut T, Box<dyn EventAuthenticator<u32>>, String) = T::set_authenticator;
        let _: fn(&T) -> Option<IssueRefused> = T::issue_refusal;
        let _: fn(&T) -> Option<&IssueWitness> = T::issue_witness;
        let _: fn(&mut T, &str, &Gref) -> bool = T::accept_transfer_witness;
        let _: fn(&T) -> Vec<(String, Seq)> = T::delivered_frontier;
        let _: fn(&T) -> u64 = T::refuted_refusals;
        let _: fn(&T, &StateSnapshot<u32>) -> usize = T::refuted_in_suffix;
        let _: fn(&T) -> Vec<(String, usize)> = T::held_by_origin;
        let _: fn(&T) -> usize = T::held_len;
        let _: fn(&StateSnapshot<u32>) -> &[bool] = StateSnapshot::<u32>::admitted;
        assert_eq!((MAX_HELD_PER_ORIGIN, MAX_HELD), (1024, 16_384));
        assert_eq!(super::tcsb("a", &["a"]).held().count(), 0);

        let _: fn(&mut Rep, Box<dyn DeliveryObserver<u32>>) = Rep::set_delivery_observer;
        let _: fn(&mut Rep) = Rep::drain_ready;
        let _: fn(&mut Rep, Box<dyn AdmissionOracle>) = Rep::set_oracle;
        let _: fn(&mut Rep, Box<dyn EventAuthenticator<u32>>, &str) = Rep::set_authenticator;
        let _: fn(&mut Rep, u32) -> Issued = Rep::send_checked;
        let _: fn(&mut Rep, u32, Gref, Vec<Hash>) -> Issued = Rep::send_in_context;
        let _: fn(&Rep) -> Vec<Hash> = Rep::causal_frontier;
        let _: fn(&Rep) -> Option<IssueRefused> = Rep::issue_refusal;
        let _: fn(&Rep) -> Option<&IssueWitness> = Rep::issue_witness;
        let _: fn(&mut Rep, &str, &Gref) -> bool = Rep::accept_transfer_witness;
        let _: fn(&Rep) -> Vec<(String, Seq)> = Rep::delivered_frontier;
        let _: fn(&Rep) -> u64 = Rep::refuted_refusals;
        let _: fn(&mut Rep, StateSnapshot<u32>, Rec) -> Result<(), AdoptRefused> = Rep::try_adopt;
    }
}
