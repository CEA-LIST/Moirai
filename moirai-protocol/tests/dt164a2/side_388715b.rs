//! DT.164a2 oracle shim, 388715b's half (spec:
//! cea-cdrt-knowledge/spec/items/DT.164a2.md, section 5): the names
//! `dt164a2_gate.rs` takes from `side`, on 388715b's API. The spec copies this
//! file over `side.rs` in a git archive of 388715b and runs the gate there.

use std::convert::Infallible;

use moirai_protocol::{
    broadcast::{
        internalizer::Interner,
        message::EventMessage,
        tcsb::{AdoptRefused, IsTcsb, IsTcsbTest, StabilitySnapshot, StateSnapshot, Tcsb},
    },
    clock::version_vector::Version,
    event::Event,
    governance::{
        hash::Hash,
        signature::{Attestation, Authorship, EventAuthenticator, EventSignature},
    },
    log_id::LogId,
    replica::{IsReplica, IssueError, Replica},
    state::{effect_context::EffectContext, log::IsLog},
};

pub type T = Tcsb<u32>;
pub type Rep = Replica<Rec, Tcsb<u32>>;

fn log() -> LogId {
    LogId::from_bytes([0x5a; 16])
}

pub fn tcsb(id: &str, members: &[&str]) -> T {
    let mut interner = Interner::new();
    let (idx, _) = interner.intern(id);
    for member in members {
        interner.intern(member);
    }
    T::new(idx, interner.into_shared(), log())
}

pub fn replica(id: &str, members: &[&str]) -> Rep {
    Rep::bootstrap_with_log_id(id.to_string(), members, log())
}

pub fn origin<O>(event: &Event<O>) -> String {
    event.id().origin_id().to_string()
}

pub fn keys(t: &mut T) {
    t.set_authenticator(Box::new(Keys));
}

pub fn keys_replica(r: &mut Rep) {
    r.set_authenticator(Box::new(Keys));
}

pub fn held_len(t: &T) -> usize {
    IsTcsbTest::held_len(t)
}

pub fn stability(r: &Rep) -> StabilitySnapshot {
    r.stability()
}

pub fn send_checked(r: &mut Rep, cmd: u32) -> Result<EventMessage<u32>, IssueError<Infallible>> {
    IsReplica::send(r, cmd)
}

pub fn try_adopt(
    r: &mut Rep,
    snapshot: StateSnapshot<u32>,
    state: Rec,
) -> Result<(), AdoptRefused> {
    r.adopt(snapshot, state)
}

pub fn refuted_in_suffix(r: &Rep, snapshot: &StateSnapshot<u32>) -> usize {
    r.tcsb().refuted_in_suffix(snapshot)
}

#[derive(Debug, Default, Clone)]
pub struct Rec(pub Vec<(String, usize, u32)>);

impl IsLog for Rec {
    type Command = u32;
    type Op = u32;
    type Rejection = Infallible;

    fn prepare(&self, command: u32) -> u32 {
        command
    }

    fn effect(&mut self, event: Event<u32>, _ctx: &mut EffectContext<'_>) {
        self.0.push((origin(&event), event.id().seq(), *event.op()));
    }

    fn stabilize(&mut self, _version: &Version) {}

    fn redundant_by_parent(&mut self, _version: &Version, _conservative: bool) {}

    fn is_default(&self) -> bool {
        self.0.is_empty()
    }
}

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
    fn sign_for(&self, _log: &LogId, event: &Event<u32>) -> Option<EventSignature> {
        super::signature_of(event)
    }
    fn digest_for(&self, _log: &LogId, event: &Event<u32>) -> Option<Hash> {
        super::digest_of(event)
    }
    fn attest_for(&self, _log: &LogId, event: &Event<u32>) -> Attestation {
        super::attest(event)
    }
}
