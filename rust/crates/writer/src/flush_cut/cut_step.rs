//! When a live index is cut, which cuts come too late, and what a flush reserves.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes of live rows at which an index is cut: half of what may stay unpublished, and never none.
pub open spec fn half(unpublished: u64) -> int {
    if unpublished < 2 { 1 } else { unpublished as int / 2 }
}

/// An index with so many live bytes is cut, or one whose oldest batch has reached its age.
pub open spec fn due(live: u64, bytes: u64, aged: bool) -> bool { live >= bytes || aged }

/// The bytes that weighing so many rows takes.
pub open spec fn weighing(rows: int) -> int { rows * 64 + 1024 }

/// What is held of a table does not reach as far as the files that the table already has.
pub open spec fn behind(holds_rows: bool, flushed: Option<u64>, through: u64) -> bool {
    holds_rows && (flushed matches Some(at) && at > through)
}

}

/// The batch-time table is synthesized from the stream's batches alone.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Source<T> {
    Empty,
    Keyed(T),
    Reserved,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> frozen == Some(through),
))]
pub(super) fn at_cut(frozen: Option<u64>, through: u64) -> bool {
    match frozen { Some(at) => at == through, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Empty) <==> rows == 0,
    (out is Reserved) <==> (rows > 0 && local),
    rows > 0 && !local ==> out == Source::Keyed(table),
))]
pub(super) fn source<T>(rows: u32, local: bool, table: T) -> Source<T> {
    if rows == 0 { Source::Empty }
    else if local { Source::Reserved }
    else { Source::Keyed(table) }
}

/// The size at which a live index is cut under a budget of `unpublished` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == half(unpublished), out > 0))]
pub(super) fn cut_bytes(unpublished: u64) -> u64 {
    if unpublished < 2 { 1 } else { unpublished / 2 }
}

/// Whether the policy asks for a cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> due(live, bytes, aged)))]
pub(super) fn is_due(live: u64, bytes: u64, aged: bool) -> bool {
    live >= bytes || aged
}

/// Whether a cut through `through` comes before what the files of a table already hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> behind(holds_rows, flushed, through)))]
pub(super) fn precedes(holds_rows: bool, flushed: Option<u64>, through: u64) -> bool {
    match flushed {
        Some(at) => holds_rows && at > through,
        None => false,
    }
}

/// The bytes of the labels so far and of one more with its value, or none where no memory holds them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(sum) ==> sum == total + label + value,
        out is None ==> total + label + value > usize::MAX,
))]
pub(super) fn with_label(total: usize, label: usize, value: usize) -> Option<usize> {
    if label > usize::MAX - total || value > usize::MAX - total - label {
        None
    } else {
        Some(total + label + value)
    }
}

/// The bytes to reserve for weighing `rows` rows. The greatest size stands for every greater one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        weighing(rows as int) <= usize::MAX ==> out == weighing(rows as int),
        weighing(rows as int) > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn weighing_bytes(rows: usize) -> usize {
    if rows > (usize::MAX - 1024) / 64 { usize::MAX } else { rows * 64 + 1024 }
}

/// Only an empty leaf takes the single empty page without weighing its rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is None) <==> rows == 0,
    out matches Some(bytes) ==> bytes as int == if weighing(rows as int) > usize::MAX {
        usize::MAX as int
    } else { weighing(rows as int) },
))]
pub(super) fn leaf_budget(rows: usize) -> Option<usize> {
    if rows == 0 { None } else { Some(weighing_bytes(rows)) }
}

/// Whether no more files are prepared until one is done.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> pending >= most))]
pub(super) fn is_full(pending: usize, most: usize) -> bool {
    pending >= most
}

/// The bytes that both parts of a file's metadata take, or none where no memory holds them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(sum) ==> sum == metadata + directory,
        out is None ==> metadata + directory > usize::MAX,
))]
pub(super) fn both_bytes(metadata: usize, directory: usize) -> Option<usize> {
    if directory > usize::MAX - metadata { None } else { Some(metadata + directory) }
}
