//! Which versions and rows a witness judges since its cut, and which position a change of its answer is named by.
//!
//! `verification/verus/w16_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a member of an optional restriction is admitted: each one is, where nothing restricts them.
pub open spec fn admitted(restriction: Option<bool>) -> bool {
    match restriction { Some(within) => within, None => true }
}

}

/// Where a commit without a position stands, for a witness at `since`: at the judged head, and never at or before the witness.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= latest,
        since < u64::MAX ==> out > since,
        out == latest || out == since || out == since + 1,
        latest > since ==> out == latest,
))]
pub(super) fn unplaced_at(latest: u64, since: u64) -> u64 {
    if latest > since { latest } else if since < u64::MAX { since + 1 } else { since }
}

/// Where a commit stands: at its position, or at `unplaced`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        position is Some ==> position == Some(out),
        position is None ==> out == unplaced,
))]
pub(super) fn commit_at(position: Option<u64>, unplaced: u64) -> u64 {
    match position { Some(position) => position, None => unplaced }
}

/// The expiry that a part judges. A part that saw a conflict judges none, because the conflict already ends the witness.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures conflicted ==> out is None, !conflicted ==> out == expiry))]
pub(super) fn unconflicted(conflicted: bool, expiry: Option<i64>) -> Option<i64> { if conflicted { None } else { expiry } }

/// The earlier of two times, of which each can be missing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> held is None && next is None,
        out is Some ==> out == held || out == next,
        held is Some && out is Some ==> out->0 <= held->0,
        next is Some && out is Some ==> out->0 <= next->0,
))]
pub(super) fn earlier(held: Option<i64>, next: Option<i64>) -> Option<i64> {
    match (held, next) {
        (Some(a), Some(b)) => if b < a { Some(b) } else { Some(a) },
        (Some(a), None) => Some(a),
        (None, other) => other,
    }
}

/// Whether an erase at `at` came after the witness read at `since`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> at <= since))]
pub(super) fn is_later(at: u64, since: u64) -> bool { at > since }

/// Whether an erased row is one that a predicate can take: one of the rows that it pins, at one of the places that it names.
/// `None` for a predicate that pins no row, or names no place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (admitted(pinned) && admitted(placed))))]
pub(super) fn in_selection(pinned: Option<bool>, placed: Option<bool>) -> bool {
    match (pinned, placed) {
        (Some(false), _) => false,
        (_, Some(within)) => within,
        (_, None) => true,
    }
}

/// The commit of an erase that names the labels it took from readers: only a commit of this history does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures own ==> out == at, !own ==> out is None))]
pub(super) fn own_commit(own: bool, at: Option<u64>) -> Option<u64> { if own { at } else { None } }

/// Whether a commit is judged by its rows, where the answer ended at `until`. The rows from there on can follow another
/// definition. A commit without a position is judged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> position is Some && until is Some && position->0 >= until->0,
))]
pub(super) fn is_judged(position: Option<u64>, until: Option<u64>) -> bool {
    match (position, until) {
        (Some(position), Some(until)) => position < until,
        _ => true,
    }
}

/// Whether a witness ends before its rows are read: where a mask is not resolved, or where a guard already has a cause.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        unresolved ==> out,
        !unresolved ==> (out <==> guard && caused),
))]
pub(super) fn ends_now(unresolved: bool, guard: bool, caused: bool) -> bool { unresolved || (guard && caused) }

/// The position that a change is named by. A guard names the judged head as its competitor, and a feed the earliest `cause`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures guard ==> out == latest, !guard ==> out == cause))]
pub(super) fn named_at(guard: bool, cause: u64, latest: u64) -> u64 { if guard { latest } else { cause } }
