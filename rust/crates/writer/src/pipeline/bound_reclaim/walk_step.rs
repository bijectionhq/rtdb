//! How the writer's walks over the ended bounds and the unfinished seeds go on after a page that held no work.
//!
//! A walk is not durable and starts anywhere, so only one that read every key from the first may say that there is no work.
//! `verification/verus/bound_walk` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a walk goes after a page without work.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Walked {
    /// Behind the last key of the page.
    On,
    /// To the first key. It found work or began past it, so work may stand before the page.
    Again,
    /// Nowhere. It read every key and found no work, and the commit that makes some arms it.
    Over,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: bound_walk = RTDB.Writer.BoundWalk.mustRead
pub open spec fn must_read_spec(resident: bool, flushed: bool) -> bool { resident || flushed }

// lean-link: bound_walk = RTDB.Writer.BoundWalk.allowed
pub open spec fn allowed(armed: bool, writer: bool) -> bool { armed && writer }

// lean-link: bound_walk = RTDB.Writer.BoundWalk.room
pub open spec fn room(read: usize, limit: usize) -> bool { read + 1 < limit }

// lean-link: bound_walk = RTDB.Writer.BoundWalk.cursor
pub open spec fn cursor<K>(last: Option<K>, rows: usize, requested: usize) -> Option<K> {
    if requested == rows { last } else { None }
}

// lean-link: bound_walk = RTDB.Writer.BoundWalk.complete
pub open spec fn complete(visited: usize, ledgers: usize) -> bool { visited == ledgers }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (put_in_marker_table == Some(true)),
))]
pub(crate) fn writes_marker(put_in_marker_table: Option<bool>) -> bool {
    matches!(put_in_marker_table, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 && !out.1,
))]
pub(crate) fn armed_walk() -> (bool, bool) {
    (true, false)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> must_read_spec(resident, flushed),
))]
pub(crate) fn must_read(resident: bool, flushed: bool) -> bool {
    resident || flushed
}

/// The first possible key strictly beyond a complete stored key, including a tombstone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == key@.push(0u8)))]
pub(crate) fn after(key: &[u8]) -> Vec<u8> {
    let mut next = Vec::with_capacity(key.len().saturating_add(1));
    next.extend_from_slice(key);
    #[cfg(verus_keep_ghost)]
    proof! { assert(next@ =~= key@); }
    next.push(0);
    next
}

/// What happened to the rows selected for one page, including its end marker if complete.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Page<E> {
    Empty,
    Applied,
    Validated,
    Rejected(E),
}

/// Publish the proposed cursor only after the page is decided.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        page matches Page::Rejected(error) ==> out == Err(error),
        !(page is Rejected) ==> out == Ok((if complete { None } else { Some(proposed) }, page is Applied)),
))]
pub(super) fn settle<W, E>(page: Page<E>, complete: bool, proposed: W) -> Result<(Option<W>, bool), E> {
    let appended = match page {
        Page::Empty | Page::Validated => false,
        Page::Applied => true,
        Page::Rejected(error) => return Err(error),
    };
    let next = if complete { None } else { Some(proposed) };
    Ok((next, appended))
}

/// Only an armed walk on a writer asks for admission.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> allowed(armed, writer)))]
pub(crate) fn may_walk(armed: bool, writer: bool) -> bool {
    armed && writer
}

/// A sweep reserves one row for the generation end, including when a page spans several ledgers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> room(read, limit),
    out matches Some(wanted) ==> wanted > 0 && read + wanted + 1 == limit,
))]
pub(crate) fn page_room(read: usize, limit: usize) -> Option<usize> {
    if read < limit && limit - read > 1 { Some(limit - read - 1) } else { None }
}

/// A full page must be resumed after its last key, even if every row on the page was deleted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == cursor(last, rows, requested)))]
pub(crate) fn resume<K>(last: Option<K>, rows: usize, requested: usize) -> Option<K> {
    if rows == requested { last } else { None }
}

/// A sweep may remove the end row only together with the last rows of the last ledger.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> complete(visited, ledgers)))]
pub(crate) fn remove_end(visited: usize, ledgers: usize) -> bool {
    visited == ledgers
}

/// Whether the walk, with the page it reads now, has read every key from the first one without work. `start` says that the page
/// begins at the first key, `clean` that the walk had so before the page and that no commit has made work since.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> start || clean))]
pub(crate) fn reads_on(start: bool, clean: bool) -> bool { start || clean }

/// `full` says that the page held as many keys as it may, `first` is the answer of [`reads_on`] for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is On <==> full,
    out is Over <==> !full && first,
))]
pub(crate) fn walked(full: bool, first: bool) -> Walked {
    match (full, first) {
        (true, _) => Walked::On,
        (false, true) => Walked::Over,
        (false, false) => Walked::Again,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_full_sweep_keeps_one_slot_and_resumes_even_at_the_last_ledger() {
        assert_eq!(page_room(0, 0), None);
        assert_eq!(page_room(usize::MAX, usize::MAX), None);
        assert_eq!(page_room(2, 4), Some(1));
        assert_eq!(page_room(3, 4), None);
        assert_eq!(resume(Some(7), 1, 1), Some(7));
        assert_eq!(resume(Some(7), 1, 2), None);
        assert_eq!(resume::<u8>(None, 0, 1), None);
        assert!(!remove_end(3, 4));
        assert!(remove_end(4, 4));
    }

    #[test]
    fn eviction_does_not_make_a_flushed_ledger_empty() {
        assert!(must_read(false, true));
        assert!(must_read(true, false));
        assert!(!must_read(false, false));
        assert_eq!(armed_walk(), (true, false));
        assert!(!writes_marker(None));
        assert!(!writes_marker(Some(false)));
        assert!(writes_marker(Some(true)));
    }

    #[test]
    fn a_failed_page_cannot_publish_its_proposed_cursor() {
        let next = after(&[0xff, 0]);
        assert_eq!(next, [0xff, 0, 0]);
        for complete in [false, true] {
            let cursor = (!complete).then_some(next.clone());
            assert_eq!(settle(Page::Rejected(7), complete, next.clone()), Err(7));
            assert_eq!(settle(Page::<u8>::Applied, complete, next.clone()), Ok((cursor.clone(), true)));
            assert_eq!(settle(Page::<u8>::Validated, complete, next.clone()), Ok((cursor, false)));
        }
        assert_eq!(settle(Page::<u8>::Empty, false, 5), Ok((Some(5), false)));
    }

    #[test]
    fn a_follower_never_asks_to_walk() {
        assert!(!may_walk(true, false));
        assert!(!may_walk(false, true));
        assert!(may_walk(true, true));
    }

    #[test]
    fn a_walk_of_several_pages_without_work_is_over() {
        let first = reads_on(true, false);
        assert_eq!(walked(true, first), Walked::On);
        assert_eq!(walked(false, reads_on(false, first)), Walked::Over);
        assert_eq!(walked(false, reads_on(false, false)), Walked::Again);
    }

    #[test]
    fn only_a_walk_from_the_first_key_to_the_last_is_over() {
        assert_eq!((walked(false, true), walked(false, false)), (Walked::Over, Walked::Again));
        assert_eq!((walked(true, true), walked(true, false)), (Walked::On, Walked::On));
    }
}
