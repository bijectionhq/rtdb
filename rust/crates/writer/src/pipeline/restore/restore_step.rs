//! What a restore hands over, what it leaves to give up, and which receipts and answers it stands by.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The time that a fence holds a restore above. Without a reader or without a fence it holds it above nothing.
pub open spec fn fenced_at(read: Option<Option<i64>>) -> i64 {
    match read { Some(Some(time)) => time, _ => i64::MIN }
}

}

/// What is done with a restore that is prepared.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Hand {
    /// The record of an earlier writer is taken.
    Take,
    /// The record made here is sent.
    Send,
    /// There is no record.
    Nothing,
}

/// What is done with a prepared restore. A record that a fence found goes before one made here, so none is sent twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Take <==> recovered,
        out is Send <==> !recovered && pending,
        out is Nothing <==> !recovered && !pending,
))]
pub(super) fn hand(recovered: bool, pending: bool) -> Hand {
    if recovered {
        Hand::Take
    } else if pending {
        Hand::Send
    } else {
        Hand::Nothing
    }
}

/// The time of the census fence. The outer none has no reader, and the inner one no fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == fenced_at(read),
))]
pub(super) fn fence_time(read: Option<Option<i64>>) -> i64 {
    match read {
        Some(Some(time)) => time,
        Some(None) | None => i64::MIN,
    }
}

/// Whether a decoded record can hold the marker of a stamp, which is an unmasked beacon.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !masking && beacon,
))]
pub(super) fn can_mark(masking: bool, beacon: bool) -> bool {
    !masking && beacon
}

/// Whether a refused order leaves nothing to give up. `standing` is none without scoped heads, which hold no mark, and else says whether a restore stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> standing != Some(false),
))]
pub(super) fn leaves_nothing(standing: Option<bool>) -> bool {
    match standing {
        Some(standing) => standing,
        None => true,
    }
}

/// Whether this build knows the format of what a key holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !out <==> !rewind && !stamp && !given_up,
))]
pub(super) fn knows_format(rewind: bool, stamp: bool, given_up: bool) -> bool {
    rewind || stamp || given_up
}

/// Whether a log owes its head no restore. `scoped` is none without a seat, and else says whether a register keeps the head.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> scoped != Some(true),
))]
pub(super) fn owes_none(scoped: Option<bool>) -> bool {
    match scoped {
        Some(scoped) => !scoped,
        None => true,
    }
}

/// Whether a floor ends any answer. The first version ends none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> floor != 0,
))]
pub(super) fn ends_answers(floor: u64) -> bool {
    floor > 0
}

/// The time that a cold restore reports: that of its record, or the one asked for where nothing was undone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        recorded matches Some(cap) ==> out == cap,
        recorded is None ==> out == asked,
))]
pub(super) fn shown_cap(recorded: Option<i64>, asked: i64) -> i64 {
    match recorded {
        Some(cap) => cap,
        None => asked,
    }
}

/// Whether a head moved since the caller of a cold restore read it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> found != expected,
))]
pub(super) fn has_moved(found: u64, expected: u64) -> bool {
    found != expected
}

/// Whether a receipt agrees with its key, its log, the seal of its marker and the cut that the marker names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> identity && same_log && sealed && names_cut,
))]
pub(super) fn is_consistent(identity: bool, same_log: bool, sealed: bool, names_cut: bool) -> bool {
    identity && same_log && sealed && names_cut
}
