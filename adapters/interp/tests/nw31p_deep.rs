//! NW.31p oracle, part D (round 2, vault spec/items/NW.31p.md): a frame as
//! deep as the 1024 bound model_node's transports and the library's
//! decode_frame both accept (NW.27) is taken by the interpreted-model path as
//! model_node takes it, on a thread with Rust's default 2 MiB stack.
//!
//! The deep part is the plain read a `Cut` carries (a JSON value), nested
//! arrays as NW.27's cases are. ann writes the Install and the Cut on the
//! reference; bob takes both frames in each world. The reference's frames are
//! decoded as its transports decode them (world.rs reference_decode: a grown
//! stack); everything else runs on the 2 MiB thread in both worlds. A stack
//! overflow aborts the process, so the case runs in a child process of this
//! test binary and the parent reads its exit.

#[path = "nw31p/common.rs"]
mod common;
#[path = "nw31p/net.rs"]
mod net;
#[path = "nw31p/world.rs"]
mod world;

use common::{MEMBERS, open_op};
use moirai_interp::ModelOp;
use serde_json::{Value, json};
use world::{Candidate, Reference, World};

/// NW.27's bound, moirai-network's and moirai-netstack's MAX_JSON_DEPTH.
const BOUND: usize = 1024;
/// Rust's default stack for a spawned thread (and tokio's for a worker).
const STACK: usize = 2 << 20;
static PAIR: [(&str, &[&str]); 2] = [("ann", &MEMBERS), ("bob", &MEMBERS)];

/// A frame's nesting, counted as NW.27's oracle counts it (quoted brackets
/// are not structure).
fn depth(s: &str) -> usize {
    let (mut d, mut max, mut quoted, mut escape) = (0usize, 0, false, false);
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
                    max = max.max(d);
                }
                b']' | b'}' => d = d.saturating_sub(1),
                _ => (),
            }
        }
    }
    max
}

fn cut(plain: Value) -> ModelOp {
    ModelOp::Cut {
        migrated_to: "nw31p-next".to_string(),
        identified: Value::Null,
        plain,
    }
}

/// ann's Install and Cut frames (the Cut's plain read nested `n` arrays deep).
fn frames(n: usize) -> Vec<String> {
    let mut plain = json!(0);
    for _ in 0..n {
        plain = Value::Array(vec![plain]);
    }
    let mut r = Reference::with(&PAIR);
    r.apply(0, &open_op());
    let mut sent = r.out(0);
    r.apply(0, &cut(plain));
    sent.extend(r.out(0));
    assert_eq!(sent.len(), 2, "set-up: one frame per write: {}", sent.len());
    sent.into_iter().map(|(_, f)| f).collect()
}

/// bob takes `frames` from ann: what bob sends and reads.
fn take(w: &mut dyn World, frames: &[String]) -> (Vec<(String, String)>, Value) {
    for frame in frames {
        w.handle(1, "ann", frame);
    }
    (w.out(1), w.reads(1))
}

fn on_stack<T: Send>(f: impl FnOnce() -> T + Send) -> T {
    std::thread::scope(|s| {
        std::thread::Builder::new()
            .stack_size(STACK)
            .spawn_scoped(s, f)
            .expect("a thread")
            .join()
            .unwrap_or_else(|_| panic!("the thread panicked"))
    })
}

#[test]
fn nw31p_deep_child() {
    if std::env::var_os("NW31P_DEEP_CHILD").is_none() {
        return;
    }
    let (frames, want) = on_stack(|| {
        // How deep the plain read sits, measured past every other path.
        let probe = 64;
        let sits = depth(&frames(probe)[1]) - probe;
        let frames = frames(BOUND - sits);
        let mut r = Reference::with(&PAIR);
        let want = take(&mut r, &frames);
        assert!(
            r.dropped.is_empty(),
            "set-up: the reference drops {:?}",
            r.dropped
        );
        (frames, want)
    });
    let deepest = frames.iter().map(|f| depth(f));
    assert_eq!(
        deepest.max(),
        Some(BOUND),
        "set-up: the frame is at the bound"
    );
    let got = on_stack(|| {
        let mut c = Candidate::with(moirai_netstack_interp::factory, &PAIR);
        take(&mut c, &frames)
    });
    assert!(got.0 == want.0, "bob's frames differ from model_node's");
    assert!(got.1 == want.1, "bob's reads differ from model_node's");
    println!("NW31P_DEEP_CHILD_OK");
}

#[test]
fn nw31p_deep_body_at_the_bound_is_taken() {
    let output = std::process::Command::new(std::env::current_exe().expect("this binary"))
        .args([
            "--exact",
            "nw31p_deep_child",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("NW31P_DEEP_CHILD", "1")
        .output()
        .expect("the child runs");
    let log = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let tail: String = log.lines().rev().take(12).collect::<Vec<_>>().join("\n");
    assert!(
        output.status.success() && log.contains("NW31P_DEEP_CHILD_OK"),
        "the child {}: {tail}",
        output.status
    );
}
