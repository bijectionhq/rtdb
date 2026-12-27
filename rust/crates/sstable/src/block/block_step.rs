//! How a data block states its lengths, where its runs restart and what order its entries keep.
//!
//! `verification/verus/w30_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes of a length below 16384: seven low bits, whose top bit says that seven more follow.
pub(super) open spec fn stored(length: int) -> (u8, Option<u8>) {
    if length < 128 {
        (length as u8, None)
    } else {
        ((128 + length % 128) as u8, Some((length / 128) as u8))
    }
}

pub(super) open spec fn size_of(length: int) -> int {
    if length < 128 { 1 } else { 2 }
}

/// The length that one byte states, unless another byte follows it.
pub(super) open spec fn short(low: u8) -> Option<usize> {
    if low < 128 { Some(low as usize) } else { None }
}

/// The length that two bytes state. A second byte of zero repeats what one byte says, and one above 127 asks for a third.
pub(super) open spec fn long(low: u8, high: u8) -> Option<usize> {
    if 1 <= high && high < 128 { Some((low as int % 128 + high as int * 128) as usize) } else { None }
}

pub(super) open spec fn starts(count: int, interval: int) -> bool {
    count % interval == 0
}

}

/// How many bytes state `length`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == size_of(length as int)))]
pub(super) fn length_size(length: usize) -> usize {
    if length < 128 { 1 } else { 2 }
}

/// The one or two bytes that state `length`. No length in a block passes the size of the block.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires length < 16384,
    ensures out == stored(length as int),
))]
pub(super) fn length_bytes(length: usize) -> (u8, Option<u8>) {
    if length < 128 {
        (length as u8, None)
    } else {
        ((128 + length % 128) as u8, Some((length / 128) as u8))
    }
}

/// The length that the first byte states alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == short(low)))]
pub(super) fn short_length(low: u8) -> Option<usize> {
    if low < 128 { Some(low as usize) } else { None }
}

/// The length that both bytes state, or `None` where the second is not the canonical end of one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == long(low, high)))]
pub(super) fn long_length(low: u8, high: u8) -> Option<usize> {
    if high == 0 || high >= 128 { None } else { Some(low as usize % 128 + high as usize * 128) }
}

/// Whether the next entry begins a run, which states its whole key and has its place in the directory.
#[allow(clippy::manual_is_multiple_of, reason = "Verus has no contract for `is_multiple_of`.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires interval > 0,
    ensures out <==> starts(count as int, interval as int),
))]
pub(super) fn starts_run(count: usize, interval: usize) -> bool {
    count % interval == 0
}

/// Whether a key can follow what the block holds. The first key follows nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (empty || above)))]
pub(super) fn follows(empty: bool, above: bool) -> bool {
    empty || above
}

/// Whether a stored entry can stand where it does: a run begins with a whole key, and each key is above the one before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((begins ==> shared == 0) && (first || above)),
))]
pub(super) fn entry_stands(begins: bool, shared: usize, first: bool, above: bool) -> bool {
    (!begins || shared == 0) && (first || above)
}

/// What an entry adds to a block: its lengths, the rest of its key, its value and, at a run, one place in the directory.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires header <= 6, suffix <= 4096, value <= 4096,
    ensures out == header + suffix + value + (if begins { 4int } else { 0 }),
))]
pub(super) fn added_bytes(begins: bool, header: usize, suffix: usize, value: usize) -> usize {
    let entry = header + suffix + value;
    if begins { entry + 4 } else { entry }
}

/// Whether a block of `held` bytes takes `added` more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held + added <= limit))]
pub(super) fn entry_fits(held: usize, added: usize, limit: usize) -> bool {
    held <= limit && added <= limit - held
}

/// The size of a block with `restarts` runs: its entries, one place for each run, their count and the digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires data + (restarts + 1) * 4 + digest <= usize::MAX,
    ensures out == data + restarts * 4 + 4 + digest,
))]
pub(super) fn sealed_size(data: usize, restarts: usize, digest: usize) -> usize {
    data + (restarts + 1) * 4 + digest
}

/// Where the directory of `restarts` places begins in `body`, or `None` if the body is too short for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> restarts * 4 <= body,
    out matches Some(at) ==> at + restarts * 4 == body,
))]
pub(super) fn directory_start(body: usize, restarts: usize) -> Option<usize> {
    if restarts <= body / 4 { Some(body - restarts * 4) } else { None }
}

/// Whether the directory names the run that begins where `rest` of the `data` bytes are left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> offset + rest == data))]
pub(super) fn restart_agrees(offset: usize, data: usize, rest: usize) -> bool {
    rest <= data && offset == data - rest
}

/// The run that a search looks at next.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires low < high,
    ensures low <= out < high,
))]
pub(super) fn probe(low: usize, high: usize) -> usize {
    low + (high - low) / 2
}

/// The runs that are left once the one at `middle` begins at or below the target, or above it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires low <= middle < high,
    ensures
        reaches ==> out == (((middle + 1) as usize), high),
        !reaches ==> out == (low, middle),
        out.0 <= out.1,
        out.1 - out.0 < high - low,
))]
pub(super) fn narrowed(low: usize, high: usize, middle: usize, reaches: bool) -> (usize, usize) {
    if reaches { (middle + 1, high) } else { (low, middle) }
}
