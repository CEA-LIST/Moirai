//! Frame nesting depth at the transport boundary. Every input is plain,
//! well-formed JSON that this file generates: nested arrays inside an Event
//! frame, at depths 192, L = 1024, L + 8 = 1032 and 2 x L = 2048. Each case runs
//! in a child process of this test binary, so a failure in one case fails that
//! case alone. No decoder API is assumed: the tests drive the public transports
//! and read what arrives.
use std::{
    io::{BufRead, BufReader, Write},
    net::{TcpListener, TcpStream},
    process::Command,
    thread,
    time::{Duration, Instant},
};

use moirai_netstack_transport::{
    direct_transport::DirectTransport,
    relay_transport::RelayTransport,
    transport::{CrdtTransport, TransportMessage},
};
use serde_json::json;
#[cfg(feature = "zenoh")]
#[path = "common/zenoh_rig.rs"]
mod zenoh_rig;
const L: usize = 1024;
fn nested(n: usize) -> String {
    format!("{}0{}", "[".repeat(n), "]".repeat(n))
}
fn raw(depth: usize) -> String {
    format!("{{\"type\":\"Event\",\"event\":{}}}", nested(depth - 1))
}
fn depth(s: &str) -> usize {
    let (mut d, mut max, mut quoted, mut escape) = (0, 0, false, false);
    for b in s.bytes() {
        if quoted {
            if escape {
                escape = false;
            } else if b == b'\\' {
                escape = true;
            } else if b == b'"' {
                quoted = false;
            }
        } else {
            match b {
                b'"' => quoted = true,
                b'[' | b'{' => {
                    d += 1;
                    max = max.max(d)
                }
                b']' | b'}' => d -= 1,
                _ => (),
            }
        }
    }
    max
}
fn collect<T: CrdtTransport>(t: &mut T, want: &str, reject: bool) {
    let end = Instant::now() + Duration::from_secs(8);
    loop {
        t.accept_connections().expect("accept");
        if let Some((_, TransportMessage::Event { event: payload })) =
            t.try_recv().expect("receive")
        {
            if reject {
                assert_eq!(
                    payload,
                    json!("sentinel"),
                    "G1 over-limit content was delivered"
                );
            }
            let actual = serde_json::to_string(&payload).unwrap();
            if actual == want {
                return;
            }
        }
        assert!(
            Instant::now() < end,
            "G1 missing payload of depth {}: peer decoder must accept valid JSON above 128 and within {L}",
            depth(want)
        );
        thread::sleep(Duration::from_millis(5));
    }
}
fn tcp(text: &str, want: &str, reject: bool) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut t = DirectTransport::with_listener("bob".into(), listener, Default::default()).unwrap();
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    writeln!(
        stream,
        "{{\"type\":\"Hello\",\"id\":\"alice\",\"metadata\":null}}"
    )
    .unwrap();
    writeln!(stream, "{text}").unwrap();
    if reject {
        writeln!(stream, "{{\"type\":\"Event\",\"event\":\"sentinel\"}}").unwrap();
    }
    collect(&mut t, want, reject);
}
#[cfg(feature = "zenoh")]
fn zenoh_case(text: &str, want: &str, reject: bool) {
    use moirai_netstack_transport::zenoh_transport::ZenohTransport;
    use zenoh::Wait;
    let sid = zenoh_rig::fresh_session("depth");
    let mut t = ZenohTransport::open(
        "bob".into(),
        &sid,
        vec!["alice".into()],
        zenoh_rig::loopback_peer(&[]),
    )
    .unwrap();
    let publisher = zenoh_rig::raw_session(&[zenoh_rig::tcp_locator(t.locators())]);
    let key = format!("moirai/{sid}/to/bob/alice");
    thread::sleep(Duration::from_millis(750));
    publisher.put(&key, text.as_bytes()).wait().unwrap();
    if reject {
        publisher
            .put(
                &key,
                b"{\"type\":\"Event\",\"event\":\"sentinel\"}".as_slice(),
            )
            .wait()
            .unwrap();
    }
    collect(&mut t, want, reject);
}
fn relay(text: &str, want: &str, reject: bool, chunked: bool) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let mut t = RelayTransport::connect("bob".into(), "depth".into(), addr.to_string()).unwrap();
    let (mut socket, _) = listener.accept().unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let mut hello = String::new();
    BufReader::new(socket.try_clone().unwrap())
        .read_line(&mut hello)
        .unwrap();
    assert!(hello.contains("bob"), "relay handshake");
    if chunked {
        let mid = text.len() / 2;
        for (index, piece) in [&text[..mid], &text[mid..]].iter().enumerate() {
            writeln!(socket,"{}",json!({"from":"alice","msg":{"type":"Chunk","id":27,"index":index,"count":2,"data":piece}})).unwrap();
        }
    } else {
        writeln!(socket, "{{\"from\":\"alice\",\"msg\":{text}}}").unwrap();
    }
    if reject {
        writeln!(
            socket,
            "{{\"from\":\"alice\",\"msg\":{{\"type\":\"Event\",\"event\":\"sentinel\"}}}}"
        )
        .unwrap();
    }
    collect(&mut t, want, reject);
}
fn run(case: &str, diagnostic: bool) {
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "frame_depth_child", "--nocapture"])
        .env("FRAME_DEPTH_CASE", case)
        .output()
        .unwrap();
    let log = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        output.status.success(),
        "{case}: child {}\n{log}",
        output.status
    );
    if diagnostic {
        assert!(
            names_depth_and_limit(&log),
            "{case}: the refusal must be reported on one line naming the depth and the limit {L}: {log}"
        );
    }
}
/// One output line that says "depth" and carries the limit as a whole number.
fn names_depth_and_limit(log: &str) -> bool {
    let limit = L.to_string();
    log.lines().any(|line| {
        line.to_ascii_lowercase().contains("depth")
            && line
                .split(|c: char| !c.is_ascii_digit())
                .any(|number| number == limit)
    })
}
#[test]
fn frame_depth_child() {
    let Ok(case) = std::env::var("FRAME_DEPTH_CASE") else {
        return;
    };
    let parts: Vec<_> = case.split(':').collect();
    let transport = parts[0];
    let mode = parts[1];
    let n = match mode {
        "shallow" => 8,
        "deep" => 192,
        "limit" => L,
        "over" => L + 8,
        "double" => 2 * L,
        "trailing" => 8,
        _ => panic!("case"),
    };
    let reject = matches!(mode, "over" | "double" | "trailing");
    let mut text = raw(n);
    if mode == "trailing" {
        text.push_str(" true");
    }
    let expected = if reject {
        "\"sentinel\"".into()
    } else {
        nested(n - 1)
    };
    match transport {
        "tcp" => tcp(&text, &expected, reject),
        #[cfg(feature = "zenoh")]
        "zenoh" => zenoh_case(&text, &expected, reject),
        "relay" => relay(&text, &expected, reject, false),
        "chunks" => relay(&text, &expected, reject, true),
        _ => panic!("transport"),
    }
}
#[test]
fn tcp_deep() {
    run("tcp:deep", false)
}
#[cfg(feature = "zenoh")]
#[test]
fn zenoh_deep() {
    run("zenoh:deep", false)
}
#[test]
fn relay_deep() {
    run("relay:deep", false)
}
#[test]
fn reassembled_deep() {
    run("chunks:deep", false)
}
#[test]
fn exact_limit_tcp() {
    run("tcp:limit", false)
}
#[test]
fn tcp_refusal_1032() {
    run("tcp:over", true)
}
#[test]
fn tcp_refusal_2048() {
    run("tcp:double", true)
}
#[cfg(feature = "zenoh")]
#[test]
fn exact_limit_zenoh() {
    run("zenoh:limit", false)
}
#[cfg(feature = "zenoh")]
#[test]
fn zenoh_refusal_1032() {
    run("zenoh:over", true)
}
#[cfg(feature = "zenoh")]
#[test]
fn zenoh_refusal_2048() {
    run("zenoh:double", true)
}
#[test]
fn relay_refusal_1032() {
    run("relay:over", true)
}
#[test]
fn relay_refusal_2048() {
    run("relay:double", true)
}
#[test]
fn chunks_refusal_1032() {
    run("chunks:over", true)
}
#[test]
fn chunks_refusal_2048() {
    run("chunks:double", true)
}
#[test]
fn ordinary_bytes_and_shallow_boundaries() {
    let fixtures = [
        (
            TransportMessage::Hello {
                id: "alice".into(),
                metadata: None,
            },
            r#"{"type":"Hello","id":"alice","metadata":null}"#,
        ),
        (
            TransportMessage::Ack {
                from: "alice".into(),
            },
            r#"{"type":"Ack","from":"alice"}"#,
        ),
        (
            TransportMessage::Goodbye { id: "alice".into() },
            r#"{"type":"Goodbye","id":"alice"}"#,
        ),
        (
            TransportMessage::Event {
                event: json!({"brackets":"[{}] \\\"", "v":[1,true,null]}),
            },
            r#"{"type":"Event","event":{"brackets":"[{}] \\\"","v":[1,true,null]}}"#,
        ),
    ];
    for (message, bytes) in fixtures {
        assert_eq!(serde_json::to_string(&message).unwrap(), bytes);
    }
    assert_eq!(
        depth(r#"{"[": ["\\\"{", {}]}"#),
        3,
        "scanner excludes quoted brackets"
    );
    for t in ["tcp", "relay", "chunks"] {
        run(&format!("{t}:shallow"), false);
        run(&format!("{t}:trailing"), false);
    }
    #[cfg(feature = "zenoh")]
    {
        run("zenoh:shallow", false);
        run("zenoh:trailing", false);
    }
}
