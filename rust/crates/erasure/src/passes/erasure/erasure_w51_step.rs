//! A pass may yield only after completing work that reached a member.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn made_progress_spec(earlier: bool, complete: bool, reached: bool) -> bool {
    if complete && reached { true } else { earlier }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == made_progress_spec(earlier, complete, reached),
))]
pub(super) fn made_progress(earlier: bool, complete: bool, reached: bool) -> bool {
    earlier || (complete && reached)
}

/// The first outstanding obligation determines the reported refusal.
pub(super) enum First {
    Primary,
    Secondary,
    Remaining,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Primary <==> primary != 0,
        out is Secondary <==> primary == 0 && secondary != 0,
        out is Remaining <==> primary == 0 && secondary == 0,
))]
pub(super) fn first(primary: usize, secondary: usize) -> First {
    if primary > 0 { First::Primary }
    else if secondary > 0 { First::Secondary }
    else { First::Remaining }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> earlier != 0 || relative,
))]
pub(super) fn needs_window(earlier: usize, relative: bool) -> bool {
    earlier > 0 || relative
}

/// Retired erases are never paged. All other failed reads have an unknown deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match read {
        Ok(deadline) => Some(deadline),
        Err(retired) => if retired { None } else { Some(None) },
    }),
))]
pub(super) fn outstanding_deadline(read: Result<Option<i64>, bool>) -> Option<Option<i64>> {
    match read {
        Ok(deadline) => Some(deadline),
        Err(true) => None,
        Err(false) => Some(None),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn refusal_priority_and_unread_deadlines() {
    assert!(matches!(first(1, 1), First::Primary));
    assert!(matches!(first(0, 1), First::Secondary));
    assert!(matches!(first(0, 0), First::Remaining));
    assert_eq!(outstanding_deadline(Err(true)), None);
    assert_eq!(outstanding_deadline(Err(false)), Some(None));
    assert_eq!(outstanding_deadline(Ok(Some(7))), Some(Some(7)));
    assert!(needs_window(1, false));
    assert!(needs_window(0, true));
    assert!(!needs_window(0, false));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !carries && !payload,
))]
pub(super) fn staging_blocks(carries: bool, payload: bool) -> bool {
    carries || payload
}

/// Only retirement turns a refused ledger read into a completed archive visit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> retired,
        !retired ==> out == Some(error),
))]
pub(super) fn archive_refusal<E>(error: E, retired: bool) -> Option<E> {
    if retired { None } else { Some(error) }
}

/// The descendant list in an incident is bounded even when the count is not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= 32, out <= count, out == count || out == 32,
))]
pub(super) fn named_descendants(count: usize) -> usize {
    if count > 32 { 32 } else { count }
}
