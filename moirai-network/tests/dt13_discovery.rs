//! DT.13 oracle, clause 8 in process: `DiscoveryConfig.membership` (the field
//! DT.14a depends on), the node's membership identity, and the head a
//! governed node presents when it registers (vault `spec/items/DT.13.md`;
//! `moirai-network/src/discovery.rs:46-119,197-215@eab1c73`).
//!
//! Compiled in both builds of this crate. In the crypto build (the default)
//! it runs the checks below; without `crypto` it only builds a
//! `DiscoveryConfig` with no `membership` field, which compiles only if the
//! field is absent from that build, as at `eab1c73` (`discovery.rs:75-83`).
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-network --test dt13_discovery -- --test-threads=1 --show-output
//! nice -n 10 cargo check -j 2 -p moirai-network --no-default-features --test dt13_discovery
//! ```

use std::time::Duration;

use moirai_network::discovery::DiscoveryConfig;

/// A configuration for a directory at `url`. In the crypto build the field is
/// named, and `None` is the pre-governance registration.
#[cfg(feature = "crypto")]
fn config(
    url: &str,
    id: &str,
    membership: Option<moirai_network::discovery::MembershipIdentity>,
) -> DiscoveryConfig {
    DiscoveryConfig {
        bootnode_url: url.to_owned(),
        session: "dt13".to_owned(),
        replica_id: id.to_owned(),
        advertise_addr: "127.0.0.1:9".to_owned(),
        interval: Duration::from_millis(200),
        membership,
    }
}

/// The lite build: no `membership` field at all.
#[cfg(not(feature = "crypto"))]
fn config(url: &str, id: &str) -> DiscoveryConfig {
    DiscoveryConfig {
        bootnode_url: url.to_owned(),
        session: "dt13".to_owned(),
        replica_id: id.to_owned(),
        advertise_addr: "127.0.0.1:9".to_owned(),
        interval: Duration::from_millis(200),
    }
}

#[cfg(not(feature = "crypto"))]
#[test]
fn dt13_d_lite_has_no_membership_field() {
    let built = config("http://127.0.0.1:9", "lite");
    assert_eq!(built.session, "dt13");
}

#[cfg(feature = "crypto")]
mod dt13_common;

#[cfg(feature = "crypto")]
mod governed {
    use super::config;
    use crate::dt13_common::*;
    use moirai_governance::{MembershipHead, SharedPlane};
    use moirai_network::discovery::MembershipIdentity;
    use serde_json::Value;
    use std::time::Duration;

    const WAIT: Duration = Duration::from_secs(10);

    fn head_of(body: &Value) -> Option<MembershipHead> {
        body.get("head")
            .filter(|h| !h.is_null())
            .and_then(|h| serde_json::from_value(h.clone()).ok())
    }

    /// The membership identity `MembershipIdentity { plane, keypair }` is
    /// built by a caller, as `eab1c73`'s generated node built it.
    #[test]
    fn dt13_d1_the_field_and_the_identity_type() {
        let mut c = Checks::new("d1");
        let gov = roster(&[ALICE, BOB]);
        let plane = SharedPlane::from_genesis(gov.cert.clone());
        let identity = MembershipIdentity {
            plane: plane.clone(),
            keypair: key(ALICE),
        };
        let with = config("http://127.0.0.1:9", &pid(ALICE), Some(identity));
        let without = config("http://127.0.0.1:9", &pid(BOB), None);
        c.check(
            "D1-field",
            with.membership.is_some() && without.membership.is_none(),
            "DiscoveryConfig carries an optional membership identity in the crypto build",
        );
        c.finish();
    }

    /// The node's identity, for `model_node`'s configuration line: the plane
    /// and key a governed node signs with, and nothing for any other node.
    #[test]
    fn dt13_d2_the_nodes_membership_identity() {
        let mut c = Checks::new("d2");
        let gov = roster(&[ALICE, BOB]);
        let mut alice = Peer::governed(ALICE, &gov, &f1(), &[]);
        let identity = alice.node.membership_identity();
        c.check(
            "D2-1-governed",
            identity
                .as_ref()
                .is_some_and(|i| i.keypair.public().display_id() == alice.id),
            format!(
                "a governed node with a key: {:?}",
                identity
                    .as_ref()
                    .map(|i| short(&i.keypair.public().display_id()))
            ),
        );
        let before = identity.as_ref().map(|i| i.plane.applied());
        alice.apply(&[&gov.invite_carol]);
        let after = identity.as_ref().map(|i| i.plane.applied());
        c.check(
            "D2-2-same-plane",
            before.is_some()
                && after == before.map(|n| n + 1)
                && after == Some(alice.plane().applied()),
            format!("the identity's plane moves with the node's: {before:?} then {after:?}"),
        );
        let bob = Peer::ungoverned(BOB, &f1(), &[]);
        c.check(
            "D2-3-ungoverned",
            bob.node.membership_identity().is_none(),
            "an ungoverned node has no membership identity",
        );
        let mut observer = Peer::ungoverned(CAROL, &f1(), &[]);
        let plane = SharedPlane::from_genesis(gov.cert.clone());
        for op in &gov.roster {
            let _ = plane.apply(op.clone());
        }
        let _ = plane.write().pin_roster(&gov.roster_heads);
        observer.node.subscribe_to_plane(plane, None);
        c.check(
            "D2-4-observer",
            observer.node.membership_identity().is_none(),
            "a governed node with no key presents no membership head",
        );
        c.finish();
    }

    /// A governed node registers with a head its key signs, naming its
    /// plane's session and current heads, rebuilt as the plane moves; an
    /// ungoverned node presents none.
    #[test]
    fn dt13_d3_the_head_a_governed_node_presents() {
        let mut c = Checks::new("d3");
        let gov = roster(&[ALICE, BOB]);
        let directory = FakeBootnode::start();
        let mut alice = Peer::governed(ALICE, &gov, &f1(), &[]);
        let membership = alice.node.membership_identity();
        alice
            .node
            .enable_discovery(config(&directory.url, &alice.id, membership));
        let plane = alice.plane().clone();
        let heads = sorted_heads(plane.gref().heads());
        let first = directory.await_registration(WAIT, |b| {
            b.get("id").and_then(Value::as_str) == Some(alice.id.as_str())
        });
        let head = first.as_ref().and_then(head_of);
        c.check(
            "D3-1-signed-head",
            head.as_ref().is_some_and(|h| h.verifies_for(&alice.id)),
            format!(
                "dt-alice's registration carries a head verifying for her id: {}",
                head.is_some()
            ),
        );
        c.check(
            "D3-2-names-the-plane",
            head.as_ref().is_some_and(|h| {
                h.session() == plane.read().session_id()
                    && sorted_heads(h.heads()) == heads
                    && h.epoch() == plane.read().dag().operation_count() as u64
            }),
            format!(
                "the head names the plane's session, heads {} and epoch: {:?}",
                short_heads(&heads),
                head.as_ref().map(|h| (short_heads(h.heads()), h.epoch()))
            ),
        );
        alice.apply(&[&gov.invite_carol]);
        let moved = sorted_heads(plane.gref().heads());
        let later = directory.await_registration(WAIT, |b| {
            b.get("id").and_then(Value::as_str) == Some(alice.id.as_str())
                && head_of(b).is_some_and(|h| sorted_heads(h.heads()) == moved)
        });
        c.check(
            "D3-3-moves",
            moved != heads
                && later
                    .as_ref()
                    .and_then(head_of)
                    .is_some_and(|h| h.verifies_for(&alice.id)),
            format!(
                "after a governance apply, a registration names the new heads {}: {}",
                short_heads(&moved),
                later.is_some()
            ),
        );

        let mut bob = Peer::ungoverned(BOB, &f1(), &[]);
        let none = bob.node.membership_identity();
        bob.node
            .enable_discovery(config(&directory.url, &bob.id, none));
        let plain = directory.await_registration(WAIT, |b| {
            b.get("id").and_then(Value::as_str) == Some(bob.id.as_str())
        });
        c.check(
            "D3-4-ungoverned",
            plain.as_ref().is_some_and(|b| {
                b.get("head").is_none_or(Value::is_null)
                    && b.get("addr").and_then(Value::as_str) == Some("127.0.0.1:9")
            }),
            format!("an ungoverned node's registration: {plain:?}"),
        );
        c.finish();
    }
}
