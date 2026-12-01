//! A broadcast while a peer is paused reports a failed per-peer put as send
//! reports a failed put: as an error, never as a log line and Ok.

#![cfg(feature = "zenoh")]

#[path = "common/contract.rs"]
mod contract;
#[path = "common/zenoh_rig.rs"]
mod zenoh_rig;

use std::{
    thread,
    time::{Duration, Instant},
};

use contract::{DELIVERY, Seen, collect, id, raw};
use moirai_netstack_transport::{
    transport::{CrdtTransport, TransportMessage},
    zenoh_transport::ZenohTransport,
};
use zenoh_rig::{fresh_session, loopback_peer, tcp_locator};

type Transport = ZenohTransport;

fn hello_from(seen: &Seen, peer: &str) -> bool {
    seen.other
        .iter()
        .any(|(from, frame)| from == peer && matches!(frame, TransportMessage::Hello { .. }))
}

fn read_until(t: &mut Transport, seen: &mut Seen, mut done: impl FnMut(&Seen) -> bool) -> bool {
    let deadline = Instant::now() + DELIVERY;
    loop {
        collect(t, seen);
        if done(seen) {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn c2_a_paused_broadcast_reports_a_failed_put_as_send_does() {
    let s = fresh_session("c2");
    let mut a =
        Transport::open(id("a"), &s, vec![id("b"), id("x")], loopback_peer(&[])).expect("open a");
    let a_at = tcp_locator(a.locators());
    let mut b =
        Transport::open(id("b"), &s, vec![id("a")], loopback_peer(&[a_at])).expect("open b");

    let mut a_seen = Seen::default();
    assert!(
        read_until(&mut a, &mut a_seen, |seen| hello_from(seen, "b")),
        "set-up: a never saw b"
    );
    a.pause_peer(&id("x"))
        .expect("pause x, known from PEERS and never live");

    // Before the close: the paused broadcast is one put, to b, and arrives.
    a.broadcast(raw("before"))
        .expect("set-up: a paused broadcast before the close");
    let mut b_seen = Seen::default();
    assert!(
        read_until(&mut b, &mut b_seen, |seen| seen.has("a", "before")),
        "set-up: a's paused broadcast never reached b before the close"
    );

    a.close().expect("close a's session under the transport");

    let sent = a.send(&id("b"), raw("send-after-close"));
    assert!(
        sent.is_err(),
        "reference: a send to b after a's session closed answered Ok, so no put fails here and \
         C2 cannot be read"
    );
    let broadcast = a.broadcast(raw("broadcast-after-close"));
    assert!(
        broadcast.is_err(),
        "C2: with x paused, a's broadcast is one put to b; after a's session closed that put \
         fails, and the broadcast answered Ok, where a send to b answered {sent:?}"
    );
}
