//! What the row of a database's log retirement lets a reader conclude.
//!
//! `verification/verus/log_retirement_row` mounts this file and `rust/crates/reclaim-ledger` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// At capacity the newest lease takes over the one before it.
pub(super) const MAX_KEY_LEASES: usize = 16;

/// No positive record is covered without a lease.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    last is None ==> out == 0,
    last matches Some(through) ==> out == through,
))]
pub(super) fn lease_frontier(last: Option<u64>) -> u64 {
    match last { Some(through) => through, None => 0 }
}

/// Start at the newest expired lease and keep as many entries as fit before appending the new lease.
/// The returned pair counts entries to drain from the front and entries to retain after draining.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 <= count,
    expired is None ==> out.0 == 0,
    expired matches Some(i) ==> out.0 == if i < count { i } else { count },
    out.0 + out.1 <= count,
    out.1 < MAX_KEY_LEASES,
    out.0 + out.1 == count || out.1 + 1 == MAX_KEY_LEASES,
    expired matches Some(i) ==> (i < count ==> out.1 > 0),
))]
pub(super) fn lease_window(count: usize, expired: Option<usize>) -> (usize, usize) {
    let first = match expired { Some(index) => index.min(count), None => 0 };
    let remaining = count - first;
    (first, remaining.min(MAX_KEY_LEASES - 1))
}

/// Only the first observation installs an end and its outstanding copies.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum EndEdit {
    Record(u64),
    Replay,
    Conflict,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == EndEdit::Record(proposed) <==> stored is None,
    out is Replay <==> stored == Some(proposed),
    out is Conflict <==> (stored is Some && stored != Some(proposed)),
))]
pub(super) fn end_edit(stored: Option<u64>, proposed: u64) -> EndEdit {
    match stored {
        None => EndEdit::Record(proposed),
        Some(end) if end == proposed => EndEdit::Replay,
        Some(_) => EndEdit::Conflict,
    }
}

/// A whole-log key deadline is usable once every recovery copy has gone.
/// The separate disposal receipt can still be outstanding.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match ended {
        Some((end, Some(until))) => out == if copies == 0 { Some((end, until)) } else { None },
        Some((_, None)) | None => out is None,
    },
))]
pub(super) fn whole_log<D>(ended: Option<(u64, Option<D>)>, copies: usize) -> Option<(u64, D)> {
    match ended {
        Some((end, Some(until))) if copies == 0 => Some((end, until)),
        Some(_) | None => None,
    }
}

/// In an ascending lease list the last frontier bounds every earlier one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (format_ok && ascends && count <= MAX_KEY_LEASES && gone <= through && trimmed <= through),
))]
pub(super) fn valid_row(format_ok: bool, ascends: bool, count: usize, gone: u64, trimmed: u64, through: u64) -> bool {
    if !format_ok || !ascends || count > MAX_KEY_LEASES { return false; }
    gone <= through && trimmed <= through
}

/// An absent row starts from the empty retirement and must be created.
/// A replacement must compare against the tag that supplied the edited row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match observed {
        None => out == (empty, None),
        Some((row, tag)) => out == (row, Some(tag)),
    },
))]
pub(super) fn observation_step<R, T>(observed: Option<(R, T)>, empty: R) -> (R, Option<T>) {
    match observed {
        Some((row, tag)) => (row, Some(tag)),
        None => (empty, None),
    }
}

/// Only an edit that changes the observed row attempts a tagged write.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Edit {
    Unchanged,
    CompareAndSet(bool),
}

/// A lost comparison discards the proposal. The caller must edit the winner afresh.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if outcome == Edit::CompareAndSet(false) { None } else { Some(next) },
))]
pub(super) fn finish_edit<R>(outcome: Edit, next: R) -> Option<R> {
    match outcome {
        Edit::Unchanged | Edit::CompareAndSet(true) => Some(next),
        Edit::CompareAndSet(false) => None,
    }
}

/// Only a complete receipt justifies advancing the trim frontier, and only through the requested cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if complete { Some(through) } else { None },
))]
pub(super) fn completed_trim(through: u64, complete: bool) -> Option<u64> {
    if complete { Some(through) } else { None }
}

/// A racing edit may already have covered the cut, even between shredding and trimming.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if gone < through { Some(through) } else { None },
))]
pub(super) fn uncovered_cut_step(gone: u64, through: u64) -> Option<u64> {
    if gone >= through { return None; }
    Some(through)
}

/// Where a live log is given up to: the newest segment end at or below the cut, or what an earlier pass recorded, if that is
/// higher. What was given up stays given up.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= recorded,
        out == recorded || newest_end == Some(out),
        newest_end matches Some(end) ==> out >= end,
))]
pub(super) fn given_up_through(recorded: u64, newest_end: Option<u64>) -> u64 {
    match newest_end {
        Some(end) if end > recorded => end,
        _ => recorded,
    }
}

/// Only a witnessed expiry of the whole-log lease supersedes the earlier trim leases.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (ended matches Some((_, Some(true)))),
    out matches Some(end) ==> ended == Some((end, Some(true))),
))]
pub(super) fn expired_end(ended: Option<(u64, Option<bool>)>) -> Option<u64> {
    match ended {
        Some((end, Some(over))) if over => Some(end),
        Some(_) | None => None,
    }
}

/// The last position below which every key and every copy is gone. `keys` is where the newest key lease that has passed
/// reaches, and `copy` the first position of the oldest copy that is still owed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= keys,
        copy matches Some(first) ==> out < first || out == 0,
        copy matches Some(first) ==> out == keys || out + 1 == first || (first == 0 && out == 0),
        copy is None ==> out == keys,
))]
pub(super) fn frontier(keys: u64, copy: Option<u64>) -> u64 {
    match copy {
        Some(first) if first <= keys => first.saturating_sub(1),
        _ => keys,
    }
}

/// Whether a segment that ends at `end` lost its key, where the keys through `gone` are retired, or all of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (whole || end <= gone)))]
pub(super) fn key_is_gone(end: u64, gone: u64, whole: bool) -> bool { whole || end <= gone }

/// Recording the end alone does not release copies beyond the retired prefix.
/// A whole-log key deadline is evidence of shredding even before the lease expires.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (end <= gone || (ended matches Some(Some(_)))),
))]
pub(super) fn copy_due_step<D>(end: u64, gone: u64, ended: Option<Option<D>>) -> bool {
    let whole = match ended {
        Some(Some(_)) => true,
        Some(None) | None => false,
    };
    key_is_gone(end, gone, whole)
}

pub(super) const COPY_WINDOWS_PER_PASS: usize = 16;

/// Charge one window per request, including requests that leave the same copy unfinished.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> used < COPY_WINDOWS_PER_PASS,
    out matches Some(next) ==> next == used + 1 && next <= COPY_WINDOWS_PER_PASS,
))]
pub(super) fn copy_window_step(used: usize) -> Option<usize> {
    if used >= COPY_WINDOWS_PER_PASS { return None; }
    Some(used + 1)
}

/// Whether nobody reads the record at `at` again, where that holds through `unreadable`. Records start at one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (at <= unreadable)))]
pub(super) fn is_unreadable(at: u64, unreadable: u64) -> bool { at <= unreadable }

/// Why a record can still be read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Held {
    /// Nothing gave it up.
    Kept,
    /// It was given up, and its key or its copy in the recovery history is not confirmed to be gone.
    Retiring,
    /// Its key is gone, and a lease on that is not over.
    Leased,
}

/// A live log gives up only its prefix. An ending gives up every position, even beyond the last trim.
/// A record still readable after its key lease expires waits for a copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Kept <==> !ended && through < at,
        out is Leased <==> (ended || at <= through) && lease_over == Some(false),
        out is Retiring <==> (ended || at <= through) && lease_over != Some(false),
))]
pub(super) fn held(at: u64, through: u64, ended: bool, lease_over: Option<bool>) -> Held {
    let given_up = ended || at <= through;
    match (given_up, lease_over) {
        (false, _) => Held::Kept,
        (true, Some(false)) => Held::Leased,
        (true, Some(true) | None) => Held::Retiring,
    }
}

/// Whether an ended log is gone: Logkeeper owes none of it, and the recovery history has no copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (disposed && copies == 0)))]
pub(super) fn is_gone(disposed: bool, copies: usize) -> bool { disposed && copies == 0 }

/// An ended log owes disposal in place of its live trim. Both kinds of log owe every remaining copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (copies > 0 || ended == Some(false) || (ended is None && trimmed < through)),
))]
pub(super) fn is_owed(ended: Option<bool>, copies: usize, trimmed: u64, through: u64) -> bool {
    match ended {
        Some(disposed) => !is_gone(disposed, copies),
        None => trimmed < through || copies != 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lease_coverage_starts_at_zero_and_reaches_the_last_receipt() {
        assert_eq!(lease_frontier(None), 0);
        assert_eq!(lease_frontier(Some(u64::MAX)), u64::MAX);
    }

    #[test]
    fn a_full_row_makes_room_after_retaining_the_latest_expiry() {
        assert_eq!(lease_window(0, None), (0, 0));
        assert_eq!(lease_window(15, None), (0, 15));
        assert_eq!(lease_window(16, None), (0, 15));
        assert_eq!(lease_window(16, Some(0)), (0, 15));
        assert_eq!(lease_window(16, Some(1)), (1, 15));
        assert_eq!(lease_window(16, Some(15)), (15, 1));
    }

    #[test]
    fn replay_never_reinstalls_the_ending() {
        assert!(matches!(end_edit(None, 0), EndEdit::Record(0)));
        assert!(matches!(end_edit(Some(7), 7), EndEdit::Replay));
        assert!(matches!(end_edit(Some(7), 8), EndEdit::Conflict));
        assert!(matches!(end_edit(Some(7), 6), EndEdit::Conflict));
    }

    #[test]
    fn the_whole_log_needs_its_own_deadline_and_no_copies() {
        assert_eq!(whole_log::<i64>(None, 0), None);
        assert_eq!(whole_log::<i64>(Some((7, None)), 0), None);
        assert_eq!(whole_log(Some((7, Some(-1))), 1), None);
        assert_eq!(whole_log(Some((7, Some(-1))), 0), Some((7, -1)));
    }

    #[test]
    fn an_existing_empty_row_still_requires_its_tag() {
        assert_eq!(observation_step(None::<(u64, u64)>, 0), (0, None));
        assert_eq!(observation_step(Some((0, 7)), 0), (0, Some(7)));
        assert_eq!(observation_step(Some((9, 8)), 0), (9, Some(8)));
    }

    #[test]
    fn a_lost_comparison_discards_the_proposed_row() {
        assert_eq!(finish_edit(Edit::Unchanged, 7), Some(7));
        assert_eq!(finish_edit(Edit::CompareAndSet(true), 8), Some(8));
        assert_eq!(finish_edit(Edit::CompareAndSet(false), 8), None);
    }

    #[test]
    fn only_a_complete_receipt_covers_the_requested_trim() {
        assert_eq!(completed_trim(9, false), None);
        assert_eq!(completed_trim(9, true), Some(9));
        assert_eq!(completed_trim(0, true), Some(0));
    }

    #[test]
    fn key_work_stops_at_the_observed_cut() {
        assert_eq!(uncovered_cut_step(8, 9), Some(9));
        assert_eq!(uncovered_cut_step(9, 9), None);
        assert_eq!(uncovered_cut_step(10, 9), None);
    }

    #[test]
    fn a_lower_cut_takes_nothing_back() {
        assert_eq!(given_up_through(0, None), 0);
        assert_eq!(given_up_through(5, Some(9)), 9);
        assert_eq!(given_up_through(9, Some(5)), 9);
        assert_eq!(given_up_through(9, None), 9);
    }

    #[test]
    fn a_copy_that_is_still_there_holds_the_frontier_below_its_first_position() {
        assert_eq!(frontier(9, None), 9);
        assert_eq!(frontier(9, Some(10)), 9);
        assert_eq!(frontier(9, Some(4)), 3);
        assert_eq!(frontier(9, Some(1)), 0);
        assert_eq!(frontier(9, Some(0)), 0);
        assert_eq!(frontier(u64::MAX, Some(u64::MAX)), u64::MAX - 1);
    }

    #[test]
    fn an_end_without_shredding_releases_only_the_retired_prefix() {
        assert!(copy_due_step::<i64>(7, 7, None));
        assert!(!copy_due_step::<i64>(8, 7, None));
        assert!(copy_due_step::<i64>(7, 7, Some(None)));
        assert!(!copy_due_step::<i64>(8, 7, Some(None)));
        assert!(copy_due_step(8, 7, Some(Some(i64::MAX))));
    }

    #[test]
    fn a_pass_can_request_exactly_sixteen_windows() {
        assert_eq!(copy_window_step(0), Some(1));
        assert_eq!(copy_window_step(15), Some(16));
        assert_eq!(copy_window_step(16), None);
        assert_eq!(copy_window_step(usize::MAX), None);
    }

    #[test]
    fn an_ended_log_is_gone_only_with_its_last_copy() {
        assert!(is_gone(true, 0));
        assert!(!is_gone(true, 1) && !is_gone(false, 0));
        assert!(key_is_gone(7, 7, false) && !key_is_gone(8, 7, false) && key_is_gone(8, 7, true));
    }
}
