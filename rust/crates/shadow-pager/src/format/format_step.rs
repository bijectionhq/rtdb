//! Which superblock, free-list node and retired page a pager accepts.
//!
//! `verification/verus/w30_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `id` is a page behind the two superblocks and below the end of the file.
pub open spec fn within(id: u64, count: u64) -> bool { 2 <= id && id < count }

/// Every byte is zero.
pub open spec fn blank(bytes: Seq<u8>) -> bool { forall|i: int| 0 <= i < bytes.len() ==> #[trigger] bytes[i] == 0u8 }

/// The root and the free list are two pages of the file, and the free list may be absent.
pub open spec fn linked(root: u64, list: u64, count: u64) -> bool {
    within(root, count) && root != list && (list == 0 || within(list, count))
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> within(id, count)))]
pub(super) fn holds(id: u64, count: u64) -> bool {
    2 <= id && id < count
}

/// Whether the padding behind a superblock is blank.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> blank(bytes@)))]
pub(super) fn is_blank(bytes: &[u8]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= bytes@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] bytes@[i] == 0u8,
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        if bytes[at] != 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(bytes@[at as int] != 0u8); }
            return false;
        }
        at += 1;
    }
    true
}

/// Whether a superblock is of this format and in the slot of its transaction. No transaction can follow the last number.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> magic && tx % 2 == slot && tx < u64::MAX))]
pub(super) fn is_in_slot(magic: bool, tx: u64, slot: u64) -> bool {
    magic && tx % 2 == slot && tx != u64::MAX
}

/// Whether what a superblock names can be read. Before the first transaction it names what an empty file has.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        tx == 0 ==> out == empty,
        tx > 0 ==> out == linked(root, list, count),
))]
pub(super) fn names_state(tx: u64, empty: bool, root: u64, list: u64, count: u64) -> bool {
    if tx == 0 {
        empty
    } else {
        holds(root, count) && (list == 0 || holds(list, count)) && root != list
    }
}

/// Whether a reader may find a page in use: the free list neither lies on it nor names it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> node || retired))]
pub(super) fn is_available(node: bool, retired: bool) -> bool {
    !node && !retired
}

/// Whether the free list may lie on a page or name it: it is of the file, is not the root and was not met before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> within(id, count) && id != root && unmet))]
pub(super) fn is_listable(id: u64, count: u64, root: u64, unmet: bool) -> bool {
    holds(id, count) && id != root && unmet
}

/// Whether a node is whole and was written by transaction `current` for the page `id`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> digest && magic && tx == current && written == id,
))]
pub(super) fn is_node(digest: bool, magic: bool, tx: u64, current: u64, written: u64, id: u64) -> bool {
    digest && magic && tx == current && written == id
}

/// Whether a node has room for the entries that it states.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> entries <= room))]
pub(super) fn has_room(entries: u64, room: usize) -> bool {
    entries <= room as u64
}

/// Whether a page was freed by a transaction up to `current`. The empty file freed none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 1 <= freed_in <= current))]
pub(super) fn is_past(freed_in: u64, current: u64) -> bool {
    1 <= freed_in && freed_in <= current
}

/// How many of the entries that are left go into one node.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <= left, out <= room, out == left || out == room))]
pub(super) fn taken(left: usize, room: usize) -> usize {
    if left < room { left } else { room }
}
