//! Which superblock counts, which pages a transaction may take, and which it may retire.
//!
//! `verification/verus/w30_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The transaction IDs that a commit can take. The last value stands for a reader slot without a pin.
pub open spec fn committable(tx: int) -> bool { 0 <= tx < u64::MAX }

/// No snapshot that a reader can hold names a page that was retired so early.
pub open spec fn reusable(tx: int, freed: int, oldest: int) -> bool { freed + 2 <= tx && freed < oldest }

pub open spec fn earliest(held: u64, pin: u64) -> u64 { if pin < held { pin } else { held } }

}

/// The page that holds the superblock of a transaction. The two copies take turns.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out < 2, out == tx % 2))]
pub(super) fn superblock_slot(tx: u64) -> u64 {
    tx % 2
}

/// Whether the second copy is the newest. `None` where neither copy is valid.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> a is None && b is None,
    out == Some(true) <==> (b matches Some(second) && (a matches Some(first) ==> first <= second)),
))]
pub(super) fn newest_is_second(a: Option<u64>, b: Option<u64>) -> Option<bool> {
    match (a, b) {
        (None, None) => None,
        (Some(_), None) => Some(false),
        (None, Some(_)) => Some(true),
        (Some(first), Some(second)) => Some(first <= second),
    }
}

/// The transaction behind `last`. `None` where the IDs are used up.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> committable(last + 1),
    out matches Some(next) ==> next == last + 1,
))]
pub(super) fn next_tx(last: u64) -> Option<u64> {
    if last < u64::MAX - 1 { Some(last + 1) } else { None }
}

/// Whether the superblock that a reader copied is the one that was published throughout.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> before == after))]
pub(super) fn is_stable(before: u64, after: u64) -> bool {
    before == after
}

/// The earlier of two pins.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == earliest(held, pin)))]
pub(super) fn earlier_pin(held: u64, pin: u64) -> u64 {
    if pin < held { pin } else { held }
}

/// Whether transaction `tx` may write over a page that was retired in `freed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> reusable(tx as int, freed as int, oldest as int)))]
pub(super) fn is_reusable(tx: u64, freed: u64, oldest: u64) -> bool {
    freed <= tx && tx - freed >= 2 && freed < oldest
}

/// Whether a link names a page. Zero names none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> link > 0))]
pub(super) fn names_page(link: u64) -> bool {
    link != 0
}

/// Whether a page is the root, which a snapshot reads without its free list.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> id == root))]
pub(super) fn is_root(id: u64, root: u64) -> bool {
    id == root
}

/// The page count after one more page. `None` where no ID is left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> count < u64::MAX,
    out matches Some(more) ==> more == count + 1,
))]
pub(super) fn grown(count: u64) -> Option<u64> {
    if count < u64::MAX { Some(count + 1) } else { None }
}

/// Whether a transaction may retire a page: a committed one that is not retired already.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> contained && !written && !retired))]
pub(super) fn may_retire(contained: bool, written: bool, retired: bool) -> bool {
    contained && !written && !retired
}

/// Whether the free list needs another page of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> nodes < needed))]
pub(super) fn needs_node(nodes: usize, needed: usize) -> bool {
    nodes < needed
}
