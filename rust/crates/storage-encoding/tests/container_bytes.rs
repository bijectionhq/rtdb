//! What a claim of `container_bytes` pays for, against what the standard library asks of the allocator. The bounds are
//! an assumption about its private layouts, so a new toolchain is checked here.
#![allow(clippy::disallowed_types, reason = "the sizes of the containers themselves are measured")]

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    collections::{BTreeMap, BTreeSet, HashSet},
};

use rtdb_storage_encoding::container_bytes::{Claim, hash_table, ordered_tree, vector};

thread_local! {
    static HELD: Cell<usize> = const { Cell::new(0) };
    static MOST: Cell<usize> = const { Cell::new(0) };
}

/// The bytes that this thread holds, and the most it held.
struct Counting;

fn took(bytes: usize) {
    let _ = HELD.try_with(|held| {
        held.set(held.get().saturating_add(bytes));
        let _ = MOST.try_with(|most| most.set(most.get().max(held.get())));
    });
}

fn gave(bytes: usize) { let _ = HELD.try_with(|held| held.set(held.get().saturating_sub(bytes))); }

#[global_allocator]
static GLOBAL: Counting = Counting;

// GlobalAlloc's default realloc allocates before freeing, so the peak includes both buffers.
// SAFETY: The counters use destructor-free, const-initialized thread locals.
// System owns every block and receives the original layout on allocation and release.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        took(layout.size());
        // SAFETY: The caller supplied a valid nonzero layout.
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        gave(layout.size());
        // SAFETY: The caller returns a live System block with its original layout.
        unsafe { System.dealloc(at, layout) }
    }
}

/// Inserts `count` entries and checks before each that a claim made in time covers the most that is held through it.
fn covers(name: &str, count: usize, claim: impl Fn(usize) -> Option<Claim>, mut insert: impl FnMut(usize)) {
    let start = HELD.get();
    let mut paid = Claim { entries: 0, bytes: 0 };
    for index in 0..count {
        if index == paid.entries { paid = claim(index + 1).unwrap(); }
        MOST.set(HELD.get());
        insert(index);
        let most = MOST.get() - start;
        assert!(most <= paid.bytes, "{name}: {most} bytes at {} entries, {} claimed", index + 1, paid.bytes);
    }
}

fn mixed(index: usize) -> u64 { (index as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) }

#[test]
fn a_claim_covers_a_hash_table_and_the_one_it_moves_from() {
    let mut bytes = HashSet::new();
    covers("bytes", 256, |n| hash_table(n, 1), |index| { bytes.insert(index as u8); });
    let mut keys = HashSet::new();
    covers("keys", 20_000, |n| hash_table(n, size_of::<(i64, i32, i32)>()), |index| { keys.insert((mixed(index) as i64, 1, 2)); });
    let mut wide = HashSet::new();
    covers("wide", 5_000, |n| hash_table(n, 48), |index| { wide.insert([mixed(index); 6]); });
}

#[test]
fn a_claim_covers_a_tree_however_its_entries_come() {
    type Entry = ([u8; 16], i64, u64, u64);
    let entry = |value: u64| -> Entry { ([0; 16], value as i64, 0, 0) };
    let claim = |n| ordered_tree(n, size_of::<Entry>());
    let mut up = BTreeSet::new();
    covers("ascending", 20_000, claim, |index| { up.insert(entry(index as u64)); });
    let mut down = BTreeSet::new();
    covers("descending", 20_000, claim, |index| { down.insert(entry(20_000 - index as u64)); });
    let mut any = BTreeSet::new();
    covers("mixed", 20_000, claim, |index| { any.insert(entry(mixed(index) >> 1)); });
    let mut map = BTreeMap::new();
    covers("map", 20_000, |n| ordered_tree(n, size_of::<u8>() + size_of::<[u128; 3]>()), |index| { map.insert(index as u8, [0u128; 3]); });
}

#[test]
fn a_claim_is_refused_where_no_count_holds_it() {
    assert!(vector(usize::MAX, 2).is_none());
    assert!(hash_table(usize::MAX, 1).is_none());
    assert!(ordered_tree(usize::MAX, 8).is_none());
    assert_eq!(vector(3, 8), Some(Claim { entries: 3, bytes: 24 }));
    assert_eq!(ordered_tree(0, 8), Some(Claim { entries: 0, bytes: 0 }));
    // At 1,793 keys a table has 4,096 slots, and until they have moved the 2,048 before them.
    let claim = hash_table(1_793, 16).unwrap();
    assert_eq!((claim.entries, claim.bytes), (3_584, 6_144 * 17 + 64));
}
