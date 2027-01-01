//! What a write changed of a read set, and what of the set is brought forward without another read.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the key of a written row stands.
pub(crate) enum KeySource {
    /// The row was put into a batch of binary ids.
    Binary,
    /// The row was put, and its stored event names the id.
    Stored,
    /// The row was deleted, erased or redacted.
    Nowhere,
}

/// What becomes of a written row that a range does not hold yet.
pub(crate) enum Entering {
    /// It enters under its key.
    Keyed,
    /// It enters under its iid, since the range is the whole table.
    Unkeyed,
    StaysOut,
    /// Its key has no order, so nothing says whether the range holds it.
    Refused,
}

#[cfg(verus_keep_ghost)]
verus! {
pub closed spec fn receipt_is(anchor: bool, namespace: bool, key: bool) -> bool {
    anchor && namespace && key
}

/// Whether the transaction numbered `tx` stands at `position` or before it. A negative number is no position.
pub open spec fn stands_through(tx: i64, position: u64) -> bool {
    tx >= 0 && tx <= position
}
}

/// A write that changes an index or renews a table may have changed every read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (index_changes > 0 || renews),
))]
pub(super) fn changes_everything(index_changes: usize, renews: bool) -> bool {
    index_changes != 0 || renews
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nowhere <==> !put,
        out is Binary <==> (put && binary),
        out is Stored <==> (put && !binary),
))]
pub(super) fn key_source(put: bool, binary: bool) -> KeySource {
    if !put {
        KeySource::Nowhere
    } else if binary {
        KeySource::Binary
    } else {
        KeySource::Stored
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (entries > slack)))]
pub(super) fn prunes(entries: usize, slack: usize) -> bool {
    entries > slack
}

/// A time read at a position above the snapshot is moved by any write.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (snapshot < position)))]
pub(super) fn is_above(position: u64, snapshot: u64) -> bool {
    position > snapshot
}

/// A count at the time of its cut is moved by every write, and one at a named time by a write of its table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (timed && !table_touched),
))]
pub(super) fn count_moves(timed: bool, table_touched: bool) -> bool {
    !timed || table_touched
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> receipt_is(anchor, namespace, key)))]
pub(super) fn is_receipt(anchor: bool, namespace: bool, key: bool) -> bool {
    anchor && namespace && key
}

/// Only a set with one receipt is advanced in place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (receipts == 1)))]
pub(super) fn is_sole(receipts: usize) -> bool {
    receipts == 1
}

/// Whether each event of a table has one reader, so that it can be moved instead of copied.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (by_entity && !receipts),
))]
pub(super) fn has_single_owners(by_entity: bool, receipts: bool) -> bool {
    by_entity && !receipts
}

/// Whether the believed versions of a row that nothing settled still give its whole history to the ranges.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (was_whole && shared),
))]
pub(super) fn gives_whole(was_whole: bool, shared: bool) -> bool {
    was_whole && shared
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stands_through(tx, position)))]
pub(super) fn stands_at(tx: i64, position: u64) -> bool {
    tx >= 0 && tx as u64 <= position
}

/// Whether a range has to judge a written row: it neither holds the row nor took it already.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!held && !entered),
))]
pub(super) fn is_unjudged(held: bool, entered: bool) -> bool {
    !held && !entered
}

/// Judges a written row by its key: `inside` says whether the range holds the key, where the key has an order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Keyed <==> inside == Some(true),
        out is StaysOut <==> inside == Some(false),
        out is Unkeyed <==> (inside is None && low == 0 && high == 0),
        out is Refused <==> (inside is None && !(low == 0 && high == 0)),
))]
pub(super) fn entering(inside: Option<bool>, low: usize, high: usize) -> Entering {
    match inside {
        Some(true) => Entering::Keyed,
        Some(false) => Entering::StaysOut,
        None => if low == 0 && high == 0 { Entering::Unkeyed } else { Entering::Refused },
    }
}
