//! Which registry versions a typed read reaches and what a column added later supplies to older rows.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> valid_name && registry))]
pub(super) fn can_define(valid_name: bool, registry: bool) -> bool {
    valid_name && registry
}

/// Never replace a memo by a history with the same or a shorter horizon.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> held is None || (held matches Some(at) && at < read),
))]
pub(super) fn replace_history(held: Option<u64>, read: u64) -> bool {
    match held {
        None => true,
        Some(at) => !covers(at, read),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> earlier < shown))]
pub(super) fn prior_generation(earlier: u64, shown: u64) -> bool {
    earlier < shown
}

/// Lower a version to an optional cap.
/// Memo lookup uses the newest change as that cap, since a later cut adds no definitions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= through,
    match cap {
        None => out == through,
        Some(at) => out <= at && (out == through || out == at),
    },
))]
pub(super) fn bounded(through: u64, cap: Option<u64>) -> u64 {
    match cap {
        Some(at) if at < through => at,
        _ => through,
    }
}

/// A memo that already answers at this version never gives way to a shorter history.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held >= through))]
pub(super) fn covers(held: u64, through: u64) -> bool { through <= held }

/// The version and system time limits are inclusive and independent.
/// An untimed entry predates every time limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> position <= through && match (set, cap) {
        (Some(at), Some(limit)) => at <= limit,
        _ => true,
    },
))]
pub(super) fn reached(position: u64, set: Option<i64>, through: u64, cap: Option<i64>) -> bool {
    if position > through { return false; }
    match (set, cap) {
        (Some(at), Some(limit)) => at <= limit,
        _ => true,
    }
}

/// The stored column can be absent on old rows even when the current definition requires it.
/// Only a non-null backfill on a later addition supplies such rows.
pub(super) struct Column<T> {
    pub(super) may_be_absent: bool,
    pub(super) backfill: Option<(u64, T, bool)>,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.may_be_absent <==> nullable || added is Some,
    out.backfill == match (added, supplied) {
        (Some(at), Some((value, false))) => Some((at, value, !nullable)),
        _ => None,
    },
))]
pub(super) fn column<T>(nullable: bool, added: Option<u64>, supplied: Option<(T, bool)>) -> Column<T> {
    let may_be_absent = nullable || added.is_some();
    let backfill = match (added, supplied) {
        (Some(at), Some((value, is_null))) if !is_null => Some((at, value, !nullable)),
        _ => None,
    };
    Column { may_be_absent, backfill }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_registry_and_the_name_are_both_needed() {
        assert!(can_define(true, true));
        assert!(!can_define(true, false));
        assert!(!can_define(false, true));
        assert!(!can_define(false, false));
    }

    #[test]
    fn equal_versions_preserve_the_memo_and_equal_generations_do_not_retype() {
        assert!(replace_history(None, 0));
        assert!(replace_history(Some(2), 3));
        assert!(!replace_history(Some(3), 3));
        assert!(!replace_history(Some(4), 3));
        assert!(prior_generation(2, 3));
        assert!(!prior_generation(3, 3));
        assert!(!prior_generation(4, 3));
    }

    #[test]
    fn only_a_history_through_the_last_needed_change_can_answer() {
        assert_eq!(bounded(5, None), 5);
        assert_eq!(bounded(5, Some(8)), 5);
        assert_eq!(bounded(5, Some(3)), 3);
        assert!(covers(3, bounded(5, Some(3))));
        assert!(!covers(2, bounded(5, Some(3))));
    }

    #[test]
    fn both_bounds_apply_including_the_cut_itself() {
        assert!(reached(3, Some(-2), 3, Some(-2)));
        assert!(!reached(3, Some(-2), 2, Some(-2)));
        assert!(!reached(3, Some(-2), 3, Some(-3)));
        assert!(reached(3, None, 3, Some(i64::MIN)));
        assert!(reached(3, Some(i64::MAX), 3, None));
    }

    #[test]
    fn an_added_column_can_be_absent_even_when_its_backfill_is_required() {
        let late = column(false, Some(7), Some((3, false)));
        assert!(late.may_be_absent);
        assert_eq!(late.backfill, Some((7, 3, true)));
        assert_eq!(column(true, Some(7), Some((3, false))).backfill, Some((7, 3, false)));
        assert_eq!(column(false, Some(7), Some((3, true))).backfill, None);
        let first = column(false, None, Some((3, false)));
        assert!(!first.may_be_absent && first.backfill.is_none());
    }
}
