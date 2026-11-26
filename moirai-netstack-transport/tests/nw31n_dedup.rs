//! NW.31n (vault `spec/items/NW.31n.md`): a Zenoh node that dials its peers
//! after it was built (`dial_peers`, NW.30's PEERS_FILE path) holds two sessions,
//! and both put every frame; a peer linked to both must still have each frame
//! handed on by `try_recv` once. The fix ported from DT.164a7 (Detune line,
//! `moirai-network/src/zenoh_transport.rs`): every put carries a Zenoh attachment,
//! `<nonce as 16 lowercase hex digits>/<sequence number in decimal>`, the same on
//! each copy of that put; `try_recv` hands on the first copy of a sender's tag
//! and drops the others while the pair is among the tags it remembers (at most
//! 65,536); an untagged frame, as an older node puts it, is always handed on.
//! The frame payload (wire v1) is unchanged.
//!
//! Every session is in peer mode on 127.0.0.1, multicast scouting and gossip
//! off (`nw15_common/zenoh_rig.rs`). The raw sessions stand for other nodes and
//! put frames with chosen tags, or none.
//!
//! ```text
//! nice -n 10 cargo test -j 2 -p moirai-netstack-transport --test nw31n_dedup -- --test-threads=1
//! ```

#![cfg(feature = "zenoh")]

#[path = "nw15_common/contract.rs"]
mod contract;
#[path = "nw15_common/zenoh_rig.rs"]
mod zenoh_rig;

use std::collections::BTreeMap;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use contract::{DELIVERY, Seen, id, raw};
use moirai_netstack_transport::transport::{CrdtTransport, PeerId, TransportMessage};
use moirai_netstack_transport::zenoh_transport::ZenohTransport;
use zenoh::liveliness::LivelinessToken;
use zenoh::pubsub::Publisher;
use zenoh::qos::CongestionControl;
use zenoh::sample::Sample;
use zenoh::{Config, Session, Wait};

/// How long to keep reading after the frames that must arrive, so a second
/// copy has time to come.
const SETTLE: Duration = Duration::from_secs(1);
/// The most tags a receiver may remember (DT.164a7 remembers 16,384).
const BOUND: u64 = 65_536;

/// The configuration of the session that dials: the rig's, listening on
/// nothing (as `TransportConfig::zenoh_config_dialing` builds it).
fn dialer_config(connect: &[String]) -> Config {
    let mut config = zenoh_rig::loopback_peer(connect);
    config
        .insert_json5("listen/endpoints", "[]")
        .expect("listen/endpoints");
    config
}

/// The tag DT.164a7 puts as a frame's attachment.
fn tag(nonce: u64, seq: u64) -> Vec<u8> {
    format!("{nonce:016x}/{seq}").into_bytes()
}

fn frame_bytes(msg: &TransportMessage) -> Vec<u8> {
    serde_json::to_vec(msg).expect("encode a frame")
}

/// How many times each `(sender, text)` was handed on.
fn counts(seen: &Seen) -> BTreeMap<(PeerId, String), usize> {
    let mut out = BTreeMap::new();
    for key in &seen.raw {
        *out.entry(key.clone()).or_default() += 1;
    }
    out
}

/// Pump one transport until `done` holds; panics past `DELIVERY`.
fn pump_one(t: &mut ZenohTransport, seen: &mut Seen, what: &str, done: impl Fn(&Seen) -> bool) {
    let ok = contract::pump_until(
        std::slice::from_mut(t),
        std::slice::from_mut(seen),
        DELIVERY,
        |s, _| done(&s[0]),
    );
    assert!(
        ok,
        "{what} did not arrive within {DELIVERY:?} ({} frames handed on)",
        seen.raw.len()
    );
}

/// A raw session standing for node `name`, linked to `r`, announced by
/// its node token, and seen live by `r`.
struct RawNode {
    name: String,
    sid: String,
    session: Session,
    _token: LivelinessToken,
}

impl RawNode {
    fn join(name: &str, sid: &str, r: &mut ZenohTransport, seen: &mut Seen) -> Self {
        let session = zenoh_rig::raw_session(&[zenoh_rig::tcp_locator(r.locators())]);
        let token = session
            .liveliness()
            .declare_token(format!("moirai/{sid}/node/{name}"))
            .wait()
            .expect("declare a node token");
        let deadline = Instant::now() + DELIVERY;
        while !r.is_connected(&id(name)) {
            assert!(Instant::now() < deadline, "set-up: {name} never seen live");
            contract::collect(r, seen);
            std::thread::sleep(Duration::from_millis(5));
        }
        RawNode {
            name: name.to_string(),
            sid: sid.to_string(),
            session,
            _token: token,
        }
    }

    /// A publisher on `all/<name>` (or `to/<recipient>/<name>`), returned once a
    /// probe put through it, untagged, has been handed on by `r`.
    fn publisher(
        &self,
        to: Option<&str>,
        r: &mut ZenohTransport,
        seen: &mut Seen,
    ) -> Publisher<'static> {
        let key = match to {
            None => format!("moirai/{}/all/{}", self.sid, self.name),
            Some(peer) => format!("moirai/{}/to/{peer}/{}", self.sid, self.name),
        };
        let publisher = self
            .session
            .declare_publisher(key)
            .congestion_control(CongestionControl::Block)
            .wait()
            .expect("declare a publisher");
        let probe = format!("probe {}", publisher.key_expr());
        let deadline = Instant::now() + DELIVERY;
        loop {
            publisher
                .put(frame_bytes(&raw(&probe)))
                .wait()
                .expect("put a probe");
            std::thread::sleep(Duration::from_millis(50));
            contract::collect(r, seen);
            if seen.has(&self.name, &probe) {
                return publisher;
            }
            assert!(
                Instant::now() < deadline,
                "set-up: no probe through {probe} arrived"
            );
        }
    }
}

fn put(publisher: &Publisher<'_>, text: &str, tag: Option<Vec<u8>>) {
    let builder = publisher.put(frame_bytes(&raw(text)));
    match tag {
        Some(tag) => builder.attachment(tag).wait(),
        None => builder.wait(),
    }
    .expect("put a frame");
}

/// Hand on what arrives until `sentinel` from `from` is there, then for SETTLE.
fn read_past(r: &mut ZenohTransport, seen: &mut Seen, from: &str, sentinel: &str) {
    pump_one(r, seen, sentinel, |s| s.has(from, sentinel));
    contract::settle(std::slice::from_mut(r), std::slice::from_mut(seen), SETTLE);
}

fn handed(seen: &Seen, from: &str, text: &str) -> usize {
    seen.raw
        .iter()
        .filter(|(f, p)| f == from && p == text)
        .count()
}

/// Three nodes open without peers and then each dials the other two, as NW.30's
/// PEERS_FILE path does; every pair is then linked twice (each one's dialler to
/// the other's first session). Each sends 10 frames to each peer and puts 10
/// broadcasts. Every receiver must have each frame handed on exactly once.
#[test]
fn nw31n_dialled_nodes_hand_on_each_frame_once() {
    const N: usize = 10;
    let ids = ["a", "b", "c"];
    let sid = zenoh_rig::fresh_session("dd");
    let mut t: Vec<ZenohTransport> = ids
        .iter()
        .map(|me| {
            ZenohTransport::open(id(me), &sid, Vec::new(), zenoh_rig::loopback_peer(&[]))
                .expect("ZenohTransport::open")
        })
        .collect();
    let locators: Vec<String> = t
        .iter()
        .map(|t| zenoh_rig::tcp_locator(t.locators()))
        .collect();
    for (i, transport) in t.iter_mut().enumerate() {
        let others: Vec<usize> = (0..ids.len()).filter(|j| *j != i).collect();
        let connect: Vec<String> = others.iter().map(|j| locators[*j].clone()).collect();
        let known: Vec<PeerId> = others.iter().map(|j| id(ids[*j])).collect();
        transport
            .dial_peers(dialer_config(&connect), known)
            .expect("dial_peers");
    }
    contract::await_mesh(&mut t, &ids);

    let mut expected: Vec<Vec<(PeerId, String)>> = vec![Vec::new(); ids.len()];
    for k in 0..N {
        for (i, from) in ids.iter().enumerate() {
            for (j, to) in ids.iter().enumerate() {
                if i != j {
                    let text = format!("{from} to {to} {k}");
                    t[i].send(&id(to), raw(&text)).expect("send");
                    expected[j].push((id(from), text));
                }
            }
            let text = format!("{from} to all {k}");
            t[i].broadcast(raw(&text)).expect("broadcast");
            for (j, list) in expected.iter_mut().enumerate() {
                if j != i {
                    list.push((id(from), text.clone()));
                }
            }
        }
    }
    let mut s: Vec<Seen> = ids.iter().map(|_| Seen::default()).collect();
    let arrived = contract::pump_until(&mut t, &mut s, DELIVERY, |s, _| {
        expected
            .iter()
            .zip(s)
            .all(|(want, seen)| want.iter().all(|(f, p)| seen.has(f, p)))
    });
    assert!(
        arrived,
        "set-up: not every frame arrived within {DELIVERY:?}"
    );
    contract::settle(&mut t, &mut s, SETTLE);

    let mut doubled = Vec::new();
    for (j, seen) in s.iter().enumerate() {
        let got = counts(seen);
        for key in &expected[j] {
            let n = got.get(key).copied().unwrap_or(0);
            if n != 1 {
                doubled.push(format!("{} got {n} copies of {key:?}", ids[j]));
            }
        }
        let stray: Vec<_> = got
            .keys()
            .filter(|key| !expected[j].contains(key))
            .collect();
        assert!(
            stray.is_empty(),
            "{} received frames nobody sent it: {stray:?}",
            ids[j]
        );
    }
    assert!(
        doubled.is_empty(),
        "NW31N doubled: {} of {} frames not handed on exactly once; the first: {:?}",
        doubled.len(),
        expected.iter().map(Vec::len).sum::<usize>(),
        &doubled[..doubled.len().min(4)]
    );
}

/// What an observer linked to the node sees of its puts: the payload is the
/// frame's JSON as before (wire v1), and each put carries a tag of one nonce and
/// rising sequence numbers.
#[test]
fn nw31n_every_put_carries_a_tag_and_the_payload_is_wire_v1() {
    let sid = zenoh_rig::fresh_session("tg");
    let mut a = ZenohTransport::open(id("a"), &sid, Vec::new(), zenoh_rig::loopback_peer(&[]))
        .expect("ZenohTransport::open");
    let observer = zenoh_rig::raw_session(&[zenoh_rig::tcp_locator(a.locators())]);
    let (tx, rx) = mpsc::channel::<(String, Vec<u8>, Option<Vec<u8>>)>();
    let _subscriber = observer
        .declare_subscriber(format!("moirai/{sid}/**"))
        .callback(move |sample: Sample| {
            let _ = tx.send((
                sample.key_expr().to_string(),
                sample.payload().to_bytes().into_owned(),
                sample.attachment().map(|a| a.to_bytes().into_owned()),
            ));
        })
        .wait()
        .expect("subscribe");
    let _token = observer
        .liveliness()
        .declare_token(format!("moirai/{sid}/node/obs"))
        .wait()
        .expect("token");
    let mut seen = Seen::default();
    let deadline = Instant::now() + DELIVERY;
    while !a.is_connected(&id("obs")) {
        assert!(
            Instant::now() < deadline,
            "set-up: a never saw the observer"
        );
        contract::collect(&mut a, &mut seen);
        std::thread::sleep(Duration::from_millis(5));
    }
    let sent = [raw("w1"), raw("w2"), raw("w3")];
    a.broadcast(sent[0].clone()).expect("broadcast");
    a.send(&id("obs"), sent[1].clone()).expect("send");
    a.broadcast(sent[2].clone()).expect("broadcast");
    let mut got = Vec::new();
    while got.len() < sent.len() {
        let left = deadline.saturating_duration_since(Instant::now());
        match rx.recv_timeout(left.max(Duration::from_millis(1))) {
            Ok(sample) => got.push(sample),
            Err(_) => panic!("set-up: the observer saw {} of 3 puts: {got:?}", got.len()),
        }
    }
    // Ordered by the frame each put carries, so the tags read in sending order.
    let mut tags = Vec::new();
    let mut got: Vec<(usize, (String, Vec<u8>, Option<Vec<u8>>))> = got
        .into_iter()
        .map(|sample| {
            let at = sent.iter().position(|msg| frame_bytes(msg) == sample.1);
            let at = at.unwrap_or_else(|| {
                panic!(
                    "the payload of the put on {} is not the JSON of a frame a sent (wire v1): {:?}",
                    sample.0,
                    String::from_utf8_lossy(&sample.1)
                )
            });
            (at, sample)
        })
        .collect();
    got.sort_by_key(|(at, _)| *at);
    let order: Vec<usize> = got.iter().map(|(at, _)| *at).collect();
    assert_eq!(
        order,
        vec![0, 1, 2],
        "the observer did not see each of the 3 puts once"
    );
    for (_, (key, _, attachment)) in &got {
        let attachment = attachment
            .as_ref()
            .unwrap_or_else(|| panic!("NW31N untagged: the put on {key} carries no attachment"));
        let text = String::from_utf8(attachment.clone()).expect("a tag is ASCII");
        let (nonce, seq) = text
            .split_once('/')
            .unwrap_or_else(|| panic!("the tag {text:?} is not <nonce>/<seq>"));
        assert!(
            nonce.len() == 16 && nonce.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f')),
            "the tag {text:?}: the nonce is not 16 lowercase hex digits"
        );
        let seq: u64 = seq
            .parse()
            .unwrap_or_else(|_| panic!("the tag {text:?}: the sequence number is not decimal"));
        assert_eq!(
            seq.to_string(),
            text.split_once('/').unwrap().1,
            "the tag {text:?}: not canonical decimal"
        );
        tags.push((nonce.to_string(), seq));
    }
    assert!(
        tags.iter().all(|(n, _)| *n == tags[0].0),
        "one transport put tags of several nonces: {tags:?}"
    );
    assert!(
        tags.windows(2).all(|w| w[0].1 < w[1].1),
        "the sequence numbers do not rise put after put: {tags:?}"
    );
}

/// A sender's tag repeated at once is dropped; repeated after 65,536 other tags
/// it is handed on again, so the receiver remembers at most 65,536.
#[test]
fn nw31n_a_repeated_tag_is_dropped_and_the_memory_is_bounded() {
    let sid = zenoh_rig::fresh_session("bd");
    let mut r = ZenohTransport::open(id("r"), &sid, Vec::new(), zenoh_rig::loopback_peer(&[]))
        .expect("ZenohTransport::open");
    let mut seen = Seen::default();
    let p = RawNode::join("p", &sid, &mut r, &mut seen);
    let all = p.publisher(None, &mut r, &mut seen);
    let nonce = 0x00c0_ffee_0000_0001;

    put(&all, "t1", Some(tag(nonce, 1)));
    put(&all, "t1", Some(tag(nonce, 1)));
    put(&all, "sentinel 1", Some(tag(nonce, 2)));
    read_past(&mut r, &mut seen, "p", "sentinel 1");
    assert_eq!(
        handed(&seen, "p", "t1"),
        1,
        "NW31N repeat: a second copy of p's tag 1, put at once, was handed on"
    );

    // Tag 2 (the sentinel) and tags 3 to BOUND + 2: BOUND + 1 other tags
    // between tag 1's last copy and its next.
    for seq in 3..BOUND + 3 {
        put(&all, "bulk", Some(tag(nonce, seq)));
    }
    put(&all, "t1 later", Some(tag(nonce, 1)));
    put(&all, "sentinel 2", Some(tag(nonce, BOUND + 3)));
    read_past(&mut r, &mut seen, "p", "sentinel 2");
    assert_eq!(
        handed(&seen, "p", "bulk"),
        BOUND as usize,
        "frames of distinct tags were not each handed on once"
    );
    assert_eq!(
        handed(&seen, "p", "t1 later"),
        1,
        "NW31N unbounded: p's tag 1, put again after {} other tags, was not handed on, so the \
         receiver remembers more than {BOUND} tags",
        BOUND + 1
    );
}

/// The memory is keyed by sender: p and q may draw the same tag, and each one's
/// first copy is handed on; each one's second copy is dropped.
#[test]
fn nw31n_equal_tags_of_two_senders_are_both_handed_on() {
    let sid = zenoh_rig::fresh_session("ks");
    let mut r = ZenohTransport::open(id("r"), &sid, Vec::new(), zenoh_rig::loopback_peer(&[]))
        .expect("ZenohTransport::open");
    let mut seen = Seen::default();
    let p = RawNode::join("p", &sid, &mut r, &mut seen);
    let q = RawNode::join("q", &sid, &mut r, &mut seen);
    let to_p = p.publisher(Some("r"), &mut r, &mut seen);
    let to_q = q.publisher(Some("r"), &mut r, &mut seen);
    let shared = tag(0x0123_4567_89ab_cdef, 7);
    // Each sentinel has a tag of its own, so it arrives whatever the filter keys on.

    let nonce = 0x0123_4567_89ab_cdef;
    put(&to_p, "from p", Some(shared.clone()));
    put(&to_p, "sentinel p 1", Some(tag(nonce, 8)));
    read_past(&mut r, &mut seen, "p", "sentinel p 1");
    put(&to_q, "from q", Some(shared.clone()));
    put(&to_q, "sentinel q 1", Some(tag(nonce, 9)));
    read_past(&mut r, &mut seen, "q", "sentinel q 1");
    assert_eq!(
        handed(&seen, "q", "from q"),
        1,
        "NW31N sender: q's frame was dropped because p had put the same tag"
    );

    put(&to_p, "from p", Some(shared.clone()));
    put(&to_p, "sentinel p 2", Some(tag(nonce, 10)));
    put(&to_q, "from q", Some(shared));
    put(&to_q, "sentinel q 2", Some(tag(nonce, 11)));
    read_past(&mut r, &mut seen, "p", "sentinel p 2");
    read_past(&mut r, &mut seen, "q", "sentinel q 2");
    assert_eq!(
        (handed(&seen, "p", "from p"), handed(&seen, "q", "from q")),
        (1, 1),
        "NW31N repeat: a second copy of a sender's tag was handed on"
    );
}

/// An older node puts no attachment: each of its frames is handed on, even two
/// equal ones on one key.
#[test]
fn nw31n_untagged_frames_are_always_handed_on() {
    let sid = zenoh_rig::fresh_session("ut");
    let mut r = ZenohTransport::open(id("r"), &sid, Vec::new(), zenoh_rig::loopback_peer(&[]))
        .expect("ZenohTransport::open");
    let mut seen = Seen::default();
    let old = RawNode::join("old", &sid, &mut r, &mut seen);
    let all = old.publisher(None, &mut r, &mut seen);
    let to_r = old.publisher(Some("r"), &mut r, &mut seen);
    put(&all, "u1", None);
    put(&all, "u1", None);
    put(&all, "sentinel all", None);
    put(&to_r, "u1", None);
    put(&to_r, "sentinel to r", None);
    read_past(&mut r, &mut seen, "old", "sentinel all");
    read_past(&mut r, &mut seen, "old", "sentinel to r");
    assert_eq!(
        handed(&seen, "old", "u1"),
        3,
        "NW31N untagged: an untagged frame was not handed on (3 put)"
    );
}
