//! A damaged cell follows its exact put and only blocks a reader of that column.

#![allow(unexpected_cfgs)]

use {rtdb_reclaim::row_fate::{RowFate, RowRead, row_fate}, rtdb_storage_encoding::time::EventOp};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::unread_cell::evidence;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (at, transaction, ordinal),
))]
pub(super) fn version_name<T>(at: T, transaction: u64, ordinal: u64) -> (T, u64, u64) {
    (at, transaction, ordinal)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> first is Some,
))]
pub(super) fn is_marked<T>(first: Option<&T>) -> bool {
    first.is_some()
}

/// A tombstone or a redaction at the same coordinate no longer holds the document.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if op is Put { Some(version) } else { None },
))]
pub(super) fn may_lack<V>(version: V, op: EventOp) -> Option<V> {
    if evidence::keeps_mark(Some(op)) { Some(version) } else { None }
}

/// A reader that supplied no projection requests every column.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> requested != Some(false),
))]
pub(super) fn is_shown(requested: Option<bool>) -> bool {
    match requested { Some(included) => included, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !included,
))]
pub(super) fn is_cut(included: bool) -> bool {
    !is_shown(Some(included))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match columns { Some(missing) => Some((iid, missing)), None => None },
))]
pub(super) fn lacking<I, C>(iid: I, columns: Option<C>) -> Option<(I, C)> {
    match columns { Some(mark) => Some((iid, mark)), None => None }
}

/// A failed retry and an empty projection both preserve the original refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> (retry matches Some((_, columns)) && columns@.len() > 0),
        out matches Ok((row, marks)) ==> (retry matches Some((event, columns)) && row == event && marks@ == columns@),
        out matches Err(original) ==> original == refusal,
))]
pub(super) fn set_aside<T, C, E>(refusal: E, retry: Option<(T, Vec<C>)>) -> Result<(T, Vec<C>), E> {
    let marked = match retry {
        Some((event, unread)) => Some((event, evidence::projected(unread))),
        None => None,
    };
    match evidence::recover(refusal, marked) {
        Ok((event, columns, _)) => Ok((event, columns)),
        Err(original) => Err(original),
    }
}

/// A whole-row request exposes the first missing cell, even if later rows are intact.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Taken <==> first is None,
        first matches Some(place) ==> out == RowFate::<P, E>::Refused(place),
))]
pub(super) fn settled<P, E>(first: Option<P>) -> RowFate<P, E> {
    let read = match first { Some(place) => RowRead::Unread(place), None => RowRead::Whole };
    row_fate(read, true)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_recovered_put_needs_evidence_in_the_requested_columns() {
        assert!(is_shown(None));
        for requested in [false, true] {
            assert_ne!(is_shown(Some(requested)), is_cut(requested));
        }
        assert_eq!(set_aside::<u8, u8, _>("bad", None), Err("bad"));
        assert_eq!(set_aside("bad", Some((4, Vec::<u8>::new()))), Err("bad"));
        assert_eq!(set_aside("bad", Some((4, vec![7, 3]))), Ok((4, vec![7, 3])));
    }

    #[test]
    fn only_a_put_with_the_exact_version_can_mark_the_whole_row() {
        let version = version_name(5, 6, 9);
        assert_eq!(may_lack(version, EventOp::Put), Some((5, 6, 9)));
        for op in [EventOp::Delete, EventOp::Erase, EventOp::Redacted] {
            assert_eq!(may_lack(version, op), None);
        }
        assert_eq!(settled::<_, ()>(lacking(4, Some(7))), RowFate::Refused((4, 7)));
        assert_eq!(settled::<_, ()>(lacking(4, None::<u8>)), RowFate::Taken);
    }
}
