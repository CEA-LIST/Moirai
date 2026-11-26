use super::*;
use crate::{
    key::{ReplicaKeypair, SEED_LENGTH},
    op::GovOp,
    policy::{Credential, Policy, Role},
};

/// A session that records nothing but the fact of being drained.
///
/// The host's own contract is about *when* a session is told, not about
/// what it does afterwards, so the double here is the smallest thing that
/// can answer the question. The real subscriber — `Replica` — is exercised
/// on replicas in `gm10`.
#[derive(Debug, Default)]
struct Counted(usize);

impl GovSubscriber for Counted {
    fn on_governance_applied(&mut self) {
        self.0 += 1;
    }
}

fn keypair(seed: u8) -> ReplicaKeypair {
    ReplicaKeypair::from_seed(&[seed; SEED_LENGTH])
}

fn host(sessions: usize) -> (PlaneHost<Counted>, ReplicaKeypair) {
    let founder = keypair(1);
    let genesis = GenesisCertificate::create(&founder, "cea-crdt", Policy::default());
    let mut host = PlaneHost::open(genesis);
    for _ in 0..sessions {
        host.subscribe(|_oracle| Counted::default());
    }
    (host, founder)
}

fn approve(host: &PlaneHost<Counted>, admin: &ReplicaKeypair, principal: u8) -> SignedGovOp {
    SignedGovOp::sign(
        GovOp::Approve {
            principal: keypair(principal).public(),
            role: Role::Member,
            credential: Credential::Human,
        },
        host.plane().gref().heads().to_vec(),
        admin,
    )
}

#[test]
fn one_apply_reaches_every_session_and_is_counted_once() {
    let (mut host, founder) = host(4);
    let op = approve(&host, &founder, 2);
    host.apply(op).expect("the admission appends");

    assert_eq!(host.plane().applied(), 1, "one apply, whatever N is");
    for index in 0..host.len() {
        assert_eq!(
            host[index].0, 1,
            "session {index} was not told that governance moved"
        );
    }
}

#[test]
fn a_redelivered_operation_is_not_a_second_apply() {
    let (mut host, founder) = host(2);
    let op = approve(&host, &founder, 2);
    host.apply(op.clone()).expect("the admission appends");
    host.apply(op)
        .expect("a redelivery is a no-op, not an error");

    assert_eq!(host.plane().applied(), 1);
    // The sessions are still drained, because a redelivery says nothing
    // about what they may be holding for an earlier reason.
    assert_eq!(host[0].0, 2);
}

#[test]
fn an_audit_host_subscribes_to_governance_and_hosts_no_model_log() {
    let (mut host, founder) = host(0);
    assert!(host.is_empty());
    host.apply(approve(&host, &founder, 2))
        .expect("the admission appends");
    assert_eq!(host.plane().applied(), 1, "governance is held all the same");
}
