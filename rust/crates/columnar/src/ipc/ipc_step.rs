//! Which buffers of an Arrow message need an owner, who owns them, and what the parts of a schema are bounded by.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The bound for a text of `length` bytes.
pub(super) open spec fn text_bytes(length: int) -> int {
    length * 16
}

/// The bound for one entry of the metadata.
pub(super) open spec fn entry_bytes(key: int, value: int) -> int {
    512 + (key + value) * 16
}
}

/// What a decoder asks the budget for.
#[derive(Clone, Copy)]
pub(super) enum Request {
    /// An alignment that no block has.
    Misaligned,
    /// No bytes, so no block.
    Empty,
    /// Blocks for the bytes.
    Blocks,
}

/// What the allocator does with the request for `bytes` bytes. `aligned` says whether a block has the alignment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Misaligned <==> !aligned,
        out is Empty <==> (aligned && bytes == 0),
        out is Blocks <==> (aligned && bytes > 0),
))]
pub(super) fn request(aligned: bool, bytes: usize) -> Request {
    if !aligned {
        Request::Misaligned
    } else if bytes == 0 {
        Request::Empty
    } else {
        Request::Blocks
    }
}

/// Whether a buffer of this `capacity` holds memory that somebody has to own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> capacity == 0,
))]
pub(super) fn has_memory(capacity: usize) -> bool {
    capacity != 0
}

/// The address of an allocation, where it has memory.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        capacity == 0 ==> out is None,
        capacity != 0 ==> out == Some(address),
))]
pub(super) fn held_address(capacity: usize, address: usize) -> Option<usize> {
    if capacity == 0 { None } else { Some(address) }
}

/// Whether a buffer at `address` begins where the allocation at `held` does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> held == Some(address),
))]
pub(super) fn begins_at(held: Option<usize>, address: usize) -> bool {
    match held {
        Some(held) => held == address,
        None => false,
    }
}

/// The place of the first owner of the memory at `address`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(at) => at < owners@.len() && owners@[at as int].0 == address
            && forall|i: int| 0 <= i < at ==> (#[trigger] owners@[i]).0 != address,
        None => forall|i: int| 0 <= i < owners@.len() ==> (#[trigger] owners@[i]).0 != address,
    },
))]
pub(super) fn owner_at<T>(owners: &[(usize, T)], address: usize) -> Option<usize> {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= owners@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] owners@[i]).0 != address,
        decreases owners@.len() - at,
    ))]
    while at < owners.len() {
        if owners[at].0 == address { return Some(at); }
        at += 1;
    }
    None
}

/// Whether a type `depth` levels down lies below the deepest one that is admitted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> depth > deepest,
))]
pub(super) fn is_too_deep(depth: usize, deepest: usize) -> bool {
    depth > deepest
}

/// The level of what a type at `depth` holds. The last level that a count reaches stays the last.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        depth < usize::MAX ==> out == depth + 1,
        depth == usize::MAX ==> out == depth,
))]
pub(super) fn below(depth: usize) -> usize {
    if depth < usize::MAX { depth + 1 } else { depth }
}

/// The bound for a text of `length` bytes: 16 for each. `None` where no count holds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> text_bytes(length as int) <= usize::MAX,
        out matches Some(bytes) ==> bytes == text_bytes(length as int),
))]
pub(super) fn text_bound(length: usize) -> Option<usize> {
    if length > usize::MAX / 16 { None } else { Some(length * 16) }
}

/// The bound for one entry of the metadata: 512 bytes, and 16 for each byte of its key and value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> entry_bytes(key as int, value as int) <= usize::MAX,
        out matches Some(bytes) ==> bytes == entry_bytes(key as int, value as int),
))]
pub(super) fn entry_bound(key: usize, value: usize) -> Option<usize> {
    let most = (usize::MAX - 512) / 16;
    if key > most || value > most - key { None } else { Some(512 + (key + value) * 16) }
}

/// The bytes and dictionaries of two parts of a schema together. `None` where no count holds one of the sums.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (one.0 + other.0 <= usize::MAX && one.1 + other.1 <= usize::MAX),
        out matches Some(both) ==> both.0 == one.0 + other.0 && both.1 == one.1 + other.1,
))]
pub(super) fn together(one: (usize, usize), other: (usize, usize)) -> Option<(usize, usize)> {
    if other.0 > usize::MAX - one.0 || other.1 > usize::MAX - one.1 {
        None
    } else {
        Some((one.0 + other.0, one.1 + other.1))
    }
}
