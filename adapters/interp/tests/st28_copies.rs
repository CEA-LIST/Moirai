//! ST.28 oracle (vault spec/items/ST.28.md): with no recorder set, a local edit makes no copy of its
//! event that only a recorder would need. Counted: the large allocations of one submit.

#[path = "nw31p/common.rs"]
mod nw31p;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use moirai_governance::{GenesisCertificate, Policy, Principal, ReplicaKeypair};
use moirai_netstack::{ReplicaFactory, ReplicaPort};
use moirai_netstack_governed::{governed, signed};
use moirai_netstack_interp::factory;
use nw31p::{LOG, json, open_op, put};

const LARGE: usize = 1 << 20;

thread_local!(static COUNT: Cell<usize> = const { Cell::new(0) });

struct Counting;

fn note(size: usize) {
    if size >= LARGE {
        let _ = COUNT.try_with(|count| count.set(count.get() + 1));
    }
}

// SAFETY: every call goes to System unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        // A buffer that grows is not a copy.
        unsafe { System.realloc(ptr, layout, size) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// The large allocations of one edit with a 1 MiB key.
fn copies(mode: &str) -> usize {
    let key = ReplicaKeypair::from_phrase("st28-a");
    let id = if mode == "signed" { key.public().display_id() } else { "a".to_string() };
    let mut f = match mode {
        "off" => governed(factory(), None),
        "lite" => governed(factory(), Some(GenesisCertificate::create_unsigned(Principal::new("a").expect("a principal"), "st28", Policy::default()))),
        _ => signed(factory(), GenesisCertificate::create(&key, "st28", Policy::default()), key),
    };
    let mut log = f.open(LOG, &id, &[id.clone(), "b".to_string()]);
    log.submit(json(&open_op())).expect("set-up: opened");
    let op = json(&put(&"k".repeat(LARGE), 'x'));
    COUNT.with(|count| count.set(0));
    log.submit(op).expect("taken");
    COUNT.with(Cell::get)
}

#[test]
fn st28_an_edit_makes_no_copy_for_a_recorder_that_is_not_set() {
    let got = ["off", "lite", "signed"].map(copies);
    println!("ST28 COPIES {got:?}");
    // 253660f makes 10, 11 and 11; one of each is the copy made for the recorder.
    let most = [9, 10, 10];
    assert!(got.iter().zip(most).all(|(got, most)| *got <= most), "{got:?}, at most {most:?}");
}
