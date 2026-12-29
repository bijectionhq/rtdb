//! The bytes to claim for a container of the standard library before it takes its entries.
//!
//! There is one function for each kind of container: [`vector`], [`hash_table`] and [`ordered_tree`]. Each answers a
//! [`Claim`], which pays for the container at every number of entries up to [`Claim::entries`]. A caller that grows a
//! container claims first and inserts then, which `rtdb_budget::paid` does for it.
//!
//! # What is assumed of the standard library
//!
//! The contracts say that a claim is at least the bound that stands here (`vector_bound`, `hash_table_bound`,
//! `ordered_tree_bound`). That the bound covers what the container asks of its allocator is no law: it is read off the
//! source of Rust 1.100, and `tests/container_bytes.rs` compares it with a counting allocator. After a change of the
//! toolchain that test decides. Assumed, for entries whose alignment is at most 16:
//!
//! - A `HashMap` or `HashSet` (hashbrown 0.17) has 4, 8, 16, 32, ... slots, of which seven eighths hold entries, with one
//!   byte beside each slot, one group of 16 such bytes at the end and less than 16 bytes of padding. It doubles when it is
//!   full, and until the entries have moved the old table is there too. Tables below 16 slots are paid for as 16.
//! - A `BTreeMap` or `BTreeSet` has 11 places in a node, at least 5 of them in use in each node but the root, and 12 links
//!   in a node that has children, which are at least 6 in each such node but the root.
//! - What the allocator adds to a request, such as a size class, is in no claim. No reservation counts it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The bytes that pay for up to so many entries.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Claim {
    pub entries: usize,
    pub bytes: usize,
}

const FEWEST_SLOTS: usize = 16;
/// The bytes of a hash table and of the one it moves from that are neither slots nor the bytes beside them.
const TABLE_ENDS: usize = 64;
/// The bytes of a tree node beside its places.
const NODE_HEAD: usize = 32;
const NODE_PLACES: usize = 11;
const NODE_LINKS: usize = 96;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn vector_bound(entries: int, entry: int) -> int { entries * entry }

pub open spec fn doublings_left(slots: int, entries: int) -> int {
    if slots < 2 * (entries + 8) { 2 * (entries + 8) - slots } else { 0 }
}

/// The first of `slots`, twice as many, and so on, of which seven eighths hold `entries`.
#[verifier::opaque]
pub open spec fn slots_from(slots: int, entries: int) -> int
    decreases doublings_left(slots, entries),
{
    if slots < 16 || slots / 8 * 7 >= entries { slots } else { slots_from(2 * slots, entries) }
}

/// A hash table at `entries`, with the table of half as many slots that it moves from.
pub open spec fn hash_table_bound(entries: int, entry: int) -> int {
    if entries <= 0 { 0 } else { (slots_from(16, entries) + slots_from(16, entries) / 2) * (entry + 1) + 64 }
}

/// The most nodes that a tree of `entries` has.
pub open spec fn tree_nodes(entries: int) -> int { 1 + entries / 5 }

pub open spec fn ordered_tree_bound(entries: int, entry: int) -> int {
    if entries <= 0 { 0 } else { tree_nodes(entries) * (11 * entry + 32) + (1 + tree_nodes(entries) / 6) * 96 }
}

pub proof fn slots_never_fall(slots: int, entries: int)
    ensures slots_from(slots, entries) >= slots,
    decreases doublings_left(slots, entries),
{
    reveal(slots_from);
    if !(slots < 16 || slots / 8 * 7 >= entries) { slots_never_fall(2 * slots, entries); }
}

pub proof fn fewer_entries_need_no_more_slots(slots: int, fewer: int, entries: int)
    requires fewer <= entries,
    ensures slots_from(slots, fewer) <= slots_from(slots, entries),
    decreases doublings_left(slots, entries),
{
    reveal(slots_from);
    if !(slots < 16 || slots / 8 * 7 >= entries) {
        if slots / 8 * 7 >= fewer {
            slots_never_fall(slots, entries);
        } else {
            fewer_entries_need_no_more_slots(2 * slots, fewer, entries);
        }
    }
}

proof fn a_table_pays_for_fewer_entries(fewer: int, entries: int, entry: int)
    requires fewer <= entries, 0 < entries, 0 <= entry,
    ensures hash_table_bound(fewer, entry) <= hash_table_bound(entries, entry),
{
    let few = slots_from(16, fewer);
    let all = slots_from(16, entries);
    fewer_entries_need_no_more_slots(16, fewer, entries);
    slots_never_fall(16, entries);
    assert((few + few / 2) * (entry + 1) <= (all + all / 2) * (entry + 1)) by (nonlinear_arith)
        requires few + few / 2 <= all + all / 2, 0 <= entry;
    assert(0 <= (all + all / 2) * (entry + 1)) by (nonlinear_arith)
        requires 0 <= all + all / 2, 0 <= entry;
}

proof fn a_tree_pays_for_fewer_entries(fewer: int, entries: int, entry: int)
    requires fewer <= entries, 0 < entries, 0 <= entry,
    ensures ordered_tree_bound(fewer, entry) <= ordered_tree_bound(entries, entry),
{
    let few = tree_nodes(fewer);
    let all = tree_nodes(entries);
    if fewer > 0 {
        assert(few * (11 * entry + 32) <= all * (11 * entry + 32)) by (nonlinear_arith)
            requires few <= all, 0 <= entry;
    } else {
        assert(0 <= all * (11 * entry + 32)) by (nonlinear_arith) requires 0 <= all, 0 <= entry;
    }
}

}

/// The claim for a vector with a capacity of `entries`, each of `entry` bytes. It pays for one buffer: while a vector
/// moves, it has two.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(claim) ==> claim.entries == entries && claim.bytes == vector_bound(entries as int, entry as int),
))]
pub fn vector(entries: usize, entry: usize) -> Option<Claim> {
    match entries.checked_mul(entry) {
        Some(bytes) => Some(Claim { entries, bytes }),
        None => None,
    }
}

/// The claim for a `HashMap` or `HashSet` that grows to at least `entries`, each of `entry` bytes, and for the table that
/// it moves from. It pays for as many entries as the table takes before it grows again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(claim) ==> claim.entries >= entries
        && forall|n: int| n <= claim.entries ==> claim.bytes >= #[trigger] hash_table_bound(n, entry as int),
))]
pub fn hash_table(entries: usize, entry: usize) -> Option<Claim> {
    let mut slots = FEWEST_SLOTS;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            slots >= 16,
            forall|n: int| entries <= n ==> #[trigger] slots_from(16, n) == slots_from(slots as int, n),
        decreases doublings_left(slots as int, entries as int),
    ))]
    while slots / 8 * 7 < entries {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|n: int| entries <= n implies
                #[trigger] slots_from(16, n) == slots_from(2 * slots, n) by {
                reveal(slots_from);
                assert(slots_from(16, n) == slots_from(slots as int, n));
            }
        }
        match slots.checked_mul(2) {
            Some(more) => slots = more,
            None => return None,
        }
    }
    let with_the_old = match slots.checked_add(slots / 2) { Some(both) => both, None => return None };
    let slot = match entry.checked_add(1) { Some(slot) => slot, None => return None };
    let tables = match with_the_old.checked_mul(slot) { Some(bytes) => bytes, None => return None };
    let bytes = match tables.checked_add(TABLE_ENDS) { Some(bytes) => bytes, None => return None };
    let claim = Claim { entries: slots / 8 * 7, bytes };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(slots_from(16, claim.entries as int) == slots) by { reveal(slots_from); }
        assert(claim.bytes == hash_table_bound(claim.entries as int, entry as int));
        assert forall|n: int| n <= claim.entries implies claim.bytes >= #[trigger] hash_table_bound(n, entry as int) by {
            a_table_pays_for_fewer_entries(n, claim.entries as int, entry as int);
        }
    }
    Some(claim)
}

/// The claim for a `BTreeMap` or `BTreeSet` of up to `entries`, each of `entry` bytes, however they came.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(claim) ==> claim.entries == entries
        && forall|n: int| n <= claim.entries ==> claim.bytes >= #[trigger] ordered_tree_bound(n, entry as int),
))]
pub fn ordered_tree(entries: usize, entry: usize) -> Option<Claim> {
    if entries == 0 { return Some(Claim { entries, bytes: 0 }); }
    let nodes = 1 + entries / 5;
    let places = match entry.checked_mul(NODE_PLACES) { Some(bytes) => bytes, None => return None };
    let node = match places.checked_add(NODE_HEAD) { Some(bytes) => bytes, None => return None };
    let all = match nodes.checked_mul(node) { Some(bytes) => bytes, None => return None };
    let links = match (1 + nodes / 6).checked_mul(NODE_LINKS) { Some(bytes) => bytes, None => return None };
    let bytes = match all.checked_add(links) { Some(bytes) => bytes, None => return None };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes == ordered_tree_bound(entries as int, entry as int));
        assert forall|n: int| n <= entries implies bytes >= #[trigger] ordered_tree_bound(n, entry as int) by {
            a_tree_pays_for_fewer_entries(n, entries as int, entry as int);
        }
    }
    Some(Claim { entries, bytes })
}
