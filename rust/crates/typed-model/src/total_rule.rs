//! Which rows an index total retains after an erasure.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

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

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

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
}
