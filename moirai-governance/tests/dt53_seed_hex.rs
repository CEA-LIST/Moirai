//! DT.53 oracle, the decoded half of claim 2 (vault `spec/items/DT.53.md`):
//! `ReplicaKeypair::from_seed_hex`, the decoder `model_node`'s
//! `identity_from_env` hands the seed file's text to, leaves no copy of the
//! bytes it decoded behind it.
//!
//! - `dt53_refused_text_leaves_no_decoded_bytes_on_the_stack`: a text of 62
//!   lowercase hex characters and then `zz` is refused after 31 bytes were
//!   decoded. Decoded in a frame deep in a thread's stack, then the dead stack
//!   below the caller is read back: none of the 31 bytes' 8-byte pieces may be
//!   there. In the same run a known-bad decoder (the decoding loop as it was,
//!   into a plain array, on another text) must be found the same way, or the
//!   scan is blind and the test fails as such.
//! - `dt53_decoded_bytes_never_reach_the_heap_unwiped`: this binary's global
//!   allocator reads every block handed back, and no block may still hold a
//!   piece of the bytes decoded from a refused text or from an accepted one.
//!
//! The accepted text's stack is not read: the key it becomes copies the same
//! bytes through `SigningKey`'s construction and moves, which no change to
//! the decoder removes (spec section 3, the oracle's limits).
//!
//! ```bash
//! nice -n 10 cargo test -j 2 -p moirai-governance --test dt53_seed_hex -- --test-threads=1
//! ```
#![cfg(feature = "crypto")]

use std::alloc::{GlobalAlloc, Layout, System};
use std::hint::black_box;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

use moirai_governance::ReplicaKeypair;

/// Refused: 62 valid characters, then `zz`, so decoding stops at byte 32.
const TEXT_REFUSED: &str = "44775bec928f51920b5d75d512720fe0e24a0a19499adab2d18f8b7397746bzz";
/// The 31 bytes the first 62 characters of `TEXT_REFUSED` decode to, written
/// out by hand.
static DECODED_REFUSED: [u8; 31] = [
    0x44, 0x77, 0x5b, 0xec, 0x92, 0x8f, 0x51, 0x92, 0x0b, 0x5d, 0x75, 0xd5, 0x12, 0x72, 0x0f, 0xe0,
    0xe2, 0x4a, 0x0a, 0x19, 0x49, 0x9a, 0xda, 0xb2, 0xd1, 0x8f, 0x8b, 0x73, 0x97, 0x74, 0x6b,
];

/// Accepted: a test seed, nobody's key.
const TEXT_ACCEPTED: &str = "0d6fe5811bc1f1a419aaac99d604ec4867757cb90105de5a8e64926101441aed";
static DECODED_ACCEPTED: [u8; 32] = [
    0x0d, 0x6f, 0xe5, 0x81, 0x1b, 0xc1, 0xf1, 0xa4, 0x19, 0xaa, 0xac, 0x99, 0xd6, 0x04, 0xec, 0x48,
    0x67, 0x75, 0x7c, 0xb9, 0x01, 0x05, 0xde, 0x5a, 0x8e, 0x64, 0x92, 0x61, 0x01, 0x44, 0x1a, 0xed,
];

/// The known-bad decoder's text and bytes, distinct from the two above so
/// that what it leaves behind can never be taken for the decoder's.
const TEXT_CONTROL: &str = "9e1867de0e77ef1dde16c6376c3c685f363bc252ad35a81b1361b950ca3d8czz";
static DECODED_CONTROL: [u8; 31] = [
    0x9e, 0x18, 0x67, 0xde, 0x0e, 0x77, 0xef, 0x1d, 0xde, 0x16, 0xc6, 0x37, 0x6c, 0x3c, 0x68, 0x5f,
    0x36, 0x3b, 0xc2, 0x52, 0xad, 0x35, 0xa8, 0x1b, 0x13, 0x61, 0xb9, 0x50, 0xca, 0x3d, 0x8c,
];

/// A piece is 8 bytes: a copy of 15 contiguous bytes or more holds one whole.
const PIECE: usize = 8;
/// Frames of `PAD` bytes between the caller and the decoder, so that the
/// decoder's frame lies well below anything the scan itself pushes.
const DEPTH: usize = 8;
const PAD: usize = 4096;
/// The scan reads `[top - WINDOW, top - GAP)`, `top` being a local of the
/// scanning function; its own callees stay within `GAP`.
const WINDOW: usize = 512 * 1024;
const GAP: usize = 4096;
const STACK: usize = 8 * 1024 * 1024;

// -----------------------------------------------------------------------------
// The heap: every block handed back is read first
// -----------------------------------------------------------------------------

static HEAP_HITS: AtomicUsize = AtomicUsize::new(0);
static BLOCKS_READ: AtomicUsize = AtomicUsize::new(0);

/// The pieces of `pattern`: at 0, 8, 16, …, and one ending at its last byte.
fn piece_starts(len: usize) -> impl Iterator<Item = usize> {
    (0..len / PIECE)
        .map(|i| i * PIECE)
        .chain(std::iter::once(len - PIECE))
}

fn holds_piece(block: &[u8], pattern: &[u8]) -> bool {
    piece_starts(pattern.len()).any(|start| {
        let piece = &pattern[start..start + PIECE];
        block.windows(PIECE).any(|w| w == piece)
    })
}

/// Whether the block at `ptr` still holds a piece of a decoded seed.
///
/// # Safety
/// `ptr` is a live block of `size` bytes from this allocator.
unsafe fn holds_decoded(ptr: *const u8, size: usize) -> bool {
    BLOCKS_READ.fetch_add(1, Ordering::Relaxed);
    if size < PIECE {
        return false;
    }
    let block = unsafe { std::slice::from_raw_parts(ptr, size) };
    holds_piece(block, &DECODED_REFUSED) || holds_piece(block, &DECODED_ACCEPTED)
}

struct ReadBack;

unsafe impl GlobalAlloc for ReadBack {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        if unsafe { holds_decoded(ptr, layout.size()) } {
            HEAP_HITS.fetch_add(1, Ordering::SeqCst);
        }
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let held = unsafe { holds_decoded(ptr, layout.size()) };
        let moved = unsafe { System.realloc(ptr, layout, new_size) };
        if held && !moved.is_null() && moved != ptr {
            HEAP_HITS.fetch_add(1, Ordering::SeqCst);
        }
        moved
    }
}

#[global_allocator]
static GLOBAL: ReadBack = ReadBack;

// -----------------------------------------------------------------------------
// The stack: decode deep, read the dead frames back from above
// -----------------------------------------------------------------------------

/// Run `f` `depth` frames of `PAD` bytes below the caller.
#[inline(never)]
fn at_depth(depth: usize, f: &dyn Fn() -> bool) -> bool {
    let mut pad = [0u8; PAD];
    black_box(&mut pad);
    if depth == 0 {
        black_box(f())
    } else {
        black_box(at_depth(depth - 1, f))
    }
}

/// The address of the first piece of `pattern` in the dead stack below the
/// caller, if any. Reads only this thread's stack, inside its mapping.
#[inline(never)]
fn dead_stack_holds(pattern: &'static [u8]) -> Option<usize> {
    let marker = 0u8;
    let top = black_box(&marker) as *const u8 as usize;
    let lo = top - WINDOW;
    let hi = top - GAP;
    for start in piece_starts(pattern.len()) {
        let piece = &pattern[start..start + PIECE];
        let mut addr = lo;
        while addr + PIECE <= hi {
            let mut k = 0;
            // SAFETY: [lo, hi) is inside this thread's stack (STACK bytes,
            // and the scan starts a few frames from its top); the bytes are
            // dead frames, read as plain bytes.
            while k < PIECE && unsafe { std::ptr::read_volatile((addr + k) as *const u8) } == piece[k]
            {
                k += 1;
            }
            if k == PIECE {
                return Some(addr);
            }
            addr += 1;
        }
    }
    None
}

/// The known-bad decoder: the decoding loop `from_seed_hex` had before DT.53,
/// into a plain array that nothing wipes. Never a decoder anything ships.
#[inline(never)]
fn leaky_decode(text: &str) -> Option<usize> {
    fn nibble(byte: u8) -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            _ => None,
        }
    }
    let text = text.as_bytes();
    if text.len() != 64 {
        return None;
    }
    let mut seed = [0u8; 32];
    for (byte, pair) in seed.iter_mut().zip(text.chunks_exact(2)) {
        let [high, low] = pair else { return None };
        *byte = (nibble(*high)? << 4) | nibble(*low)?;
    }
    Some(black_box(&seed).len())
}

fn on_big_stack<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    thread::Builder::new()
        .name("dt53-stack".into())
        .stack_size(STACK)
        .spawn(f)
        .expect("a thread with an 8 MiB stack")
        .join()
        .expect("the stack thread does not panic")
}

#[test]
fn dt53_refused_text_leaves_no_decoded_bytes_on_the_stack() {
    let (refused, under_test, control_refused, control) = on_big_stack(|| {
        let refused = at_depth(DEPTH, &|| ReplicaKeypair::from_seed_hex(TEXT_REFUSED).is_none());
        let under_test = dead_stack_holds(&DECODED_REFUSED);
        let control_refused = at_depth(DEPTH, &|| leaky_decode(TEXT_CONTROL).is_none());
        let control = dead_stack_holds(&DECODED_CONTROL);
        (refused, under_test, control_refused, control)
    });
    println!(
        "DT.53 CHECK STACK-CONTROL {} the known-bad decoder refused its text ({control_refused}) and left a piece of its bytes in the dead stack ({})",
        if control_refused && control.is_some() { "PASS" } else { "FAIL" },
        control.map_or("not found".to_string(), |a| format!("found at {a:#x}")),
    );
    assert!(
        control_refused && control.is_some(),
        "the scan is blind: the known-bad decoder's bytes were not found in the dead stack, so no result of this test counts"
    );
    println!(
        "DT.53 CHECK STACK-REFUSED {} from_seed_hex refused the text ({refused}); a piece of the 31 bytes it decoded is in the dead stack: {}",
        if refused && under_test.is_none() { "PASS" } else { "FAIL" },
        under_test.map_or("no".to_string(), |a| format!("yes, at {a:#x}")),
    );
    assert!(refused, "from_seed_hex accepted a text ending in `zz`");
    assert!(
        under_test.is_none(),
        "from_seed_hex left the bytes it decoded from a refused text in its dead frame: the decoded seed is not wiped on the error path"
    );
}

#[test]
fn dt53_decoded_bytes_never_reach_the_heap_unwiped() {
    let before = HEAP_HITS.load(Ordering::SeqCst);
    let read_before = BLOCKS_READ.load(Ordering::Relaxed);
    let refused = black_box(ReplicaKeypair::from_seed_hex(black_box(TEXT_REFUSED))).is_none();
    let accepted = black_box(ReplicaKeypair::from_seed_hex(black_box(TEXT_ACCEPTED)));
    let accepted_ok = accepted.is_some();
    drop(accepted);
    // Blocks of this test's own (a String, a Vec) are allocated and freed
    // here so that the read-back is shown to run.
    let noise: Vec<String> = (0..64).map(|i| format!("block {i}")).collect();
    drop(black_box(noise));
    let hits = HEAP_HITS.load(Ordering::SeqCst) - before;
    let read = BLOCKS_READ.load(Ordering::Relaxed) - read_before;
    println!(
        "DT.53 CHECK HEAP-DECODED {} refused {refused}, accepted {accepted_ok}; {hits} block(s) handed back holding decoded bytes, {read} block(s) read",
        if refused && accepted_ok && hits == 0 && read >= 64 { "PASS" } else { "FAIL" },
    );
    assert!(read >= 64, "the allocator read back {read} blocks: the probe is not running");
    assert!(refused, "from_seed_hex accepted a text ending in `zz`");
    assert!(accepted_ok, "from_seed_hex refused 64 lowercase hex characters");
    assert_eq!(hits, 0, "a heap block holding decoded seed bytes was handed back unwiped");
}
