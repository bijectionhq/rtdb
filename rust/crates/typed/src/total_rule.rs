//! What a signed total counts. The read that answers a total and the replay that judges the answer at a commit ask the same
//! functions, so the two count alike. The Verus area is `total_rule`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a total still counts of the rows that left it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
pub(crate) enum Carry {
    Nothing,
    /// One count for each place.
    Count,
    /// A count and the sums of each group.
    Groups,
}

/// `folds` says that a total counts a row after its expiry, `keeps_erased` that it counts one after its erase, and `measured`
/// that it has a group or a sum.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nothing <==> !folds && !keeps_erased,
        out is Groups <==> (folds || keeps_erased) && measured,
))]
pub(crate) fn carry(folds: bool, keeps_erased: bool, measured: bool) -> Carry {
    match (folds || keeps_erased, measured) {
        (false, _) => Carry::Nothing,
        (true, false) => Carry::Count,
        (true, true) => Carry::Groups,
    }
}

/// Whether a total counts the rows at a place. A carry has no label but its place, so a total that folds expiry counts
/// nothing at a place whose carry the reader may not see: the count would otherwise fall when a sweep moves a row there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (folds ==> admits_carry)))]
pub(crate) fn reaches(folds: bool, admits_carry: bool) -> bool { !folds || admits_carry }

/// Whether a total counts a stored row at `live_at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        folds && live_at < i64::MAX ==> out,
        !folds && expires is Some ==> out == (live_at < expires->0),
        !folds && expires is None && live_at < i64::MAX ==> out,
        live_at == i64::MAX ==> !out,
))]
pub(crate) fn counts(folds: bool, expires: Option<i64>, live_at: i64) -> bool {
    match expires {
        Some(end) => if folds { live_at < i64::MAX } else { live_at < end },
        None => live_at < i64::MAX,
    }
}

/// Whether the record of an erase at `ended_at` carries the row for a total: only a row that is alive then. The issuer folds one
/// that had expired by itself, in a record of its own, so no row is counted by both.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (keeps_erased && (expires is None || ended_at < expires->0)),
))]
pub(crate) fn counts_erased(keeps_erased: bool, expires: Option<i64>, ended_at: i64) -> bool {
    match expires {
        Some(end) => keeps_erased && ended_at < end,
        None => keeps_erased,
    }
}

/// Whether a total goes on counting a row that an erase ends at `ended_at`. A row alive then stays where erased rows are kept,
/// and one that had expired by then stays where expired rows are folded. The database that issues the erase and each fork
/// that inherits it ask here, so their totals agree.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        expires is None || ended_at < expires->0 ==> out == keeps_erased,
        expires is Some && expires->0 <= ended_at ==> out == folds,
))]
pub(crate) fn counts_ended(folds: bool, keeps_erased: bool, expires: Option<i64>, ended_at: i64) -> bool {
    match expires {
        Some(end) if end <= ended_at => folds,
        _ => counts_erased(keeps_erased, expires, ended_at),
    }
}

/// The valid instant that a moving total reads at `ordered_at`: as far after `start` as `ordered_at` is after `read_at`, and
/// at most the greatest instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        ordered_at <= read_at ==> out == start,
        ordered_at > read_at ==> out == if start + (ordered_at - read_at) < i64::MAX { start + (ordered_at - read_at) } else { i64::MAX as int },
))]
pub(crate) fn moved(start: i64, read_at: i64, ordered_at: i64) -> i64 {
    if ordered_at <= read_at { return start; }
    let instant = start as i128 + (ordered_at as i128 - read_at as i128);
    if instant < i64::MAX as i128 { instant as i64 } else { i64::MAX }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_folding_total_reaches_only_the_places_whose_carry_the_reader_sees() {
        assert!(!reaches(true, false));
        assert!(reaches(true, true));
        assert!(reaches(false, false));
    }

    #[test]
    fn only_a_folding_total_counts_an_expired_row() {
        assert!(counts(true, Some(5), 9));
        assert!(!counts(false, Some(5), 5));
        assert!(counts(false, Some(5), 4));
        assert!(counts(false, None, 9));
    }

    #[test]
    fn an_erased_row_stays_in_a_total_by_whether_it_was_alive_at_the_erase() {
        assert!(!counts_erased(true, Some(5), 5), "the issuer folds this row in a record of its own");
        assert!(counts_erased(true, Some(6), 5) && counts_erased(true, None, 5) && !counts_erased(false, None, 5));
        assert!(counts_ended(false, true, None, 5));
        assert!(counts_ended(false, true, Some(6), 5));
        assert!(!counts_ended(false, true, Some(5), 5));
        assert!(counts_ended(true, false, Some(5), 5));
        assert!(!counts_ended(true, false, Some(6), 5));
    }

    #[test]
    fn a_moving_instant_keeps_its_distance_and_stops_at_the_greatest() {
        assert_eq!(moved(3, 10, 14), 7);
        assert_eq!(moved(3, 10, 10), 3);
        assert_eq!(moved(i64::MIN, i64::MIN, i64::MAX), i64::MAX);
        assert_eq!(moved(i64::MAX - 1, 0, 9), i64::MAX);
    }

    #[test]
    fn a_total_carries_groups_only_where_it_has_one() {
        assert_eq!(carry(false, false, true), Carry::Nothing);
        assert_eq!(carry(true, false, false), Carry::Count);
        assert_eq!(carry(false, true, true), Carry::Groups);
    }
}
