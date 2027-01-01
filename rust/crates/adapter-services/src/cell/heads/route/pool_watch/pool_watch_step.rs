//! Pure decisions for pool watch.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TransportFailure<T> {
    Internal,
    Item(T),
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Applied {
    Consumed,
    PageFull,
}

/// A resumed head must name the requested place and the cursor's database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (scope == Some((true, true, Some(true)))),
))]
pub(super) fn resume_scope(scope: Option<(bool, bool, Option<bool>)>) -> bool {
    matches!(scope, Some((true, true, Some(true))))
}

/// Only the committed cut may be absent. Each present cut must belong to the database and decode.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (head == Some((true, true))
        && (committed == None || committed == Some((true, true)))),
))]
pub(super) fn resume_cuts(head: Option<(bool, bool)>, committed: Option<(bool, bool)>) -> bool {
    matches!(head, Some((true, true)))
        && matches!(committed, None | Some((true, true)))
}

/// The first item fits or is refused. A spill can only follow a nonempty prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) <==> (0 < index < limit),
        out matches Some(smaller) ==> smaller == index && 0 < smaller < limit,
))]
pub(super) fn retry_limit(index: usize, limit: usize) -> Option<usize> {
    if index == 0 || index >= limit { return None; }
    Some(index)
}

/// A change under the head that is held can still tell a commit. An older head tells nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match held { None => true, Some(before) => before <= version },
))]
pub(super) fn head_stands(held: Option<u64>, version: u64) -> bool {
    match held {
        None => true,
        Some(before) => before <= version,
    }
}

/// A request-supplied cursor does not prove membership. A prior change on this page does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (held != Some(true) && !listed),
))]
pub(super) fn needs_audience(held: Option<bool>, listed: bool) -> bool {
    !listed && !matches!(held, Some(true))
}

/// Only a declared loss can move the committed cursor back.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match prior { None => true, Some(old) => old < at || (lost && old != at) },
))]
pub(super) fn takes_cut(prior: Option<u64>, at: u64, lost: bool) -> bool {
    match prior {
        None => true,
        Some(old) => old < at || (lost && at < old),
    }
}

/// An undelivered prior advance takes precedence even over a missing observation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if overdue { Err(incomplete) } else { Ok(change) },
))]
pub(super) fn observe_head<T, E>(overdue: bool, change: Option<T>, incomplete: E) -> Result<Option<T>, E> {
    if overdue { Err(incomplete) } else { Ok(change) }
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn fits(length: usize, limit: usize) -> bool { length <= limit }
pub(crate) open spec fn failure<T>(first: Option<T>) -> TransportFailure<T> {
    match first {
        Some(item) => TransportFailure::Item(item),
        None => TransportFailure::Internal,
    }
}
}

/// A cursor never lowers the starting cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match observed {
        Some(position) => if floor < position { position } else { floor },
        None => floor,
    },
))]
// lean-link: watch_opening = RTDB.Read.WatchOpening.headProgress
pub(crate) fn head_progress(floor: u64, observed: Option<u64>) -> u64 {
    if let Some(position) = observed {
        if position > floor { return position; }
    }
    floor
}

/// An unseen live head is news only when requested by id. An unseen end is always news.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if by_id || ended { 0u64 } else { version },
))]
// lean-link: watch_opening = RTDB.Read.WatchOpening.unheldVersion
pub(crate) fn unheld_version(by_id: bool, ended: bool, version: u64) -> u64 {
    if ended || by_id { 0 } else { version }
}

/// A stated version, including zero, takes precedence over the unheld policy.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match known { Some(version) => version, None => unheld },
))]
// lean-link: watch_opening = RTDB.Read.WatchOpening.heldVersion
pub(crate) fn held_version(known: Option<u64>, unheld: u64) -> u64 {
    match known {
        Some(version) => version,
        None => unheld,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(length, limit),
))]
pub(crate) fn transport_fits(length: usize, limit: usize) -> bool {
    length <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == failure(first),
))]
pub(crate) fn transport_failure<T>(first: Option<T>) -> TransportFailure<T> {
    match first { Some(item) => TransportFailure::Item(item), None => TransportFailure::Internal }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match *result { Ok(allowed) => Some(allowed), Err(_) => None },
))]
pub(crate) fn read_grant<E>(result: &Result<bool, E>) -> Option<bool> {
    match result { Ok(allowed) => Some(*allowed), Err(_) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if forked { fork } else { ordinary },
))]
pub(crate) fn lifecycle<T>(forked: bool, ordinary: T, fork: T) -> T {
    if forked { fork } else { ordinary }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_cell && covered),
))]
pub(crate) fn resume_allowed(same_cell: bool, covered: bool) -> bool {
    same_cell && covered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 0),
))]
pub(crate) fn ranges_present(count: usize) -> bool {
    count > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (follow_count == 0),
))]
pub(super) fn poll_supported(follow_count: usize) -> bool {
    follow_count == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (database is None),
))]
pub(super) fn needs_page_signature<D>(database: Option<D>) -> bool {
    database.is_none()
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn directory_polls_follow_no_head_and_sign_their_own_page() {
        assert!(poll_supported(0));
        assert!(!poll_supported(1));
        assert!(needs_page_signature(None::<u128>));
        assert!(!needs_page_signature(Some(1u128)));
    }

    #[test]
    fn disclosure_requires_membership() {
        assert!(needs_audience(None, false));
        assert!(needs_audience(Some(false), false));
        assert!(!needs_audience(Some(false), true));
        assert!(!needs_audience(Some(true), false));
    }

    #[test]
    fn only_a_loss_lowers_the_cut() {
        assert!(takes_cut(None, 0, false));
        assert!(takes_cut(Some(7), 8, false));
        assert!(!takes_cut(Some(7), 6, false));
        assert!(takes_cut(Some(7), 6, true));
        for lost in [false, true] { assert!(!takes_cut(Some(7), 7, lost)); }
    }

    #[test]
    fn only_an_older_head_is_passed_over() {
        assert!(head_stands(None, 0));
        assert!(head_stands(Some(3), 3));
        assert!(head_stands(Some(3), 4));
        assert!(!head_stands(Some(3), 2));
    }

    #[test]
    fn a_full_page_only_retries_a_strict_prefix() {
        assert_eq!(retry_limit(0, 64), None);
        assert_eq!(retry_limit(64, 64), None);
        assert_eq!(retry_limit(63, 64), Some(63));
        assert_eq!(retry_limit(1, 2), Some(1));
    }

    #[test]
    fn an_overdue_advance_is_told_before_a_new_head() {
        for change in [None, Some(41)] {
            assert_eq!(observe_head(true, change, 9), Err(9));
            assert_eq!(observe_head(false, change, 9), Ok(change));
        }
    }

    #[test]
    fn a_cursor_only_advances_the_point() {
        assert_eq!(head_progress(7, None), 7);
        assert_eq!(head_progress(7, Some(0)), 7);
        assert_eq!(head_progress(7, Some(7)), 7);
        assert_eq!(head_progress(7, Some(u64::MAX)), u64::MAX);
        assert_eq!(head_progress(u64::MAX, Some(7)), u64::MAX);
    }

    #[test]
    fn a_held_version_overrides_the_live_and_terminal_defaults() {
        for by_id in [false, true] {
            for ended in [false, true] {
                let fallback = unheld_version(by_id, ended, 42);
                assert_eq!(held_version(None, fallback), if by_id || ended { 0 } else { 42 });
                assert_eq!(held_version(Some(0), fallback), 0);
                assert_eq!(held_version(Some(41), fallback), 41);
            }
        }
    }
}

/// A pool poll takes every database. A subscription takes only its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (selected == None || selected == Some(database)),
))]
// lean-link: watch_opening = RTDB.Read.WatchOpening.includesDatabase
pub(super) fn includes_database(selected: Option<u128>, database: u128) -> bool {
    match selected { None => true, Some(id) => id == database }
}

/// A spill must strictly reduce the requested prefix, and cannot discard the entire page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match spill {
        None => out == Ok::<Option<usize>, ()>(None),
        Some(i) => out == if 0 < i && i < limit { Ok::<Option<usize>, ()>(Some(i)) } else { Err::<Option<usize>, ()>(()) },
    },
))]
pub(super) fn page_prefix(spill: Option<usize>, limit: usize) -> Result<Option<usize>, ()> {
    match spill {
        None => Ok(None),
        Some(at) => match retry_limit(at, limit) { Some(n) => Ok(Some(n)), None => Err(()) },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if same_cell && covered { Ok::<Option<T>, ()>(cursor) } else { Err::<Option<T>, ()>(()) },
))]
pub(super) fn resume_position<T>(same_cell: bool, covered: bool, cursor: Option<T>) -> Result<Option<T>, ()> {
    if resume_allowed(same_cell, covered) { Ok(cursor) } else { Err(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (readable && !excluded),
))]
pub(super) fn considers_change(readable: bool, excluded: bool) -> bool {
    readable && !excluded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match applied {
        Ok(_) => out is Ok,
        Err(reason) => out == if transient { Ok::<(), E>(()) } else { Err::<(), E>(reason) },
    },
))]
pub(super) fn head_delivery<T, E>(applied: Result<T, E>, transient: bool) -> Result<(), E> {
    match applied {
        Ok(_) => Ok(()),
        Err(reason) => if transient { Ok(()) } else { Err(reason) },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match prior { Some(charge) => charge, None => (0usize, 0usize) },
))]
pub(super) fn prior_charge(prior: Option<(usize, usize)>) -> (usize, usize) {
    match prior { Some(bytes) => bytes, None => (0, 0) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn page_retry_and_resume_preserve_coverage() {
    assert_eq!(page_prefix(None, 4), Ok(None));
    assert_eq!(page_prefix(Some(0), 4), Err(()));
    assert_eq!(page_prefix(Some(2), 4), Ok(Some(2)));
    assert_eq!(page_prefix(Some(4), 4), Err(()));
    assert_eq!(resume_position(true, false, Some(7)), Err(()));
    assert_eq!(prior_charge(Some((1, 7))), (1, 7));
    assert!(!considers_change(true, true));
    assert_eq!(head_delivery::<(), _>(Err(9), false), Err(9));
    assert_eq!(head_delivery::<(), _>(Err(9), true), Ok(()));
}
