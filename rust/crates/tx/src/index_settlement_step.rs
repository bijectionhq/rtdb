//! What the settlement of index entries reads, clears and refuses.
//!
//! `verification/verus/w21_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What decides whether a write reads the committed vector routers.
pub enum RouterRead {
    /// None are stored.
    Skip,
    Load,
    /// Only if the write reaches a vector index that SQL declares.
    IfSqlRoutes,
}

/// Only a record size refusal may be explained in terms of an index's waiting rows.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum CountFailure<E> {
    TooLarge(E),
    Other(E),
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn router_rule(stored: bool, typed: bool) -> RouterRead {
    if !stored { RouterRead::Skip } else if typed { RouterRead::Load } else { RouterRead::IfSqlRoutes }
}

/// Whether the routers are read, once it is known what SQL declares.
pub open spec fn reads_routers(read: RouterRead, sql: bool) -> bool {
    match read {
        RouterRead::Skip => false,
        RouterRead::Load => true,
        RouterRead::IfSqlRoutes => sql,
    }
}

/// The bytes that the first write after a definition leaves in a record.
pub open spec fn left_beside(stored: usize, first: usize) -> int {
    if first <= stored { stored - first } else { 0 }
}

/// What a record holds that counts waiting rows. The rows count twice, since it can hold the request too.
pub open spec fn record_bytes(rows: int, counts: int, beside: int) -> int {
    2 * rows + counts + beside
}

}

/// The routers that a write reads: none where the database stores none, and without a look at SQL where it writes a typed table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == router_rule(stored, typed),
))]
pub(crate) fn router_read(stored: bool, typed: bool) -> RouterRead {
    match (stored, typed) {
        (false, _) => RouterRead::Skip,
        (true, true) => RouterRead::Load,
        (true, false) => RouterRead::IfSqlRoutes,
    }
}

/// Whether a write to a table can change an index of it: it writes rows, and the table stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rows && !dropped,
))]
pub(crate) fn changes_indexes(rows: bool, dropped: bool) -> bool {
    rows && !dropped
}

/// The table whose epochs an erase clears whole. An erase that names a place has its counts published again instead.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if placed { None::<T> } else { table },
))]
pub(crate) fn cleared_table<T>(placed: bool, table: Option<T>) -> Option<T> {
    if placed { None } else { table }
}

/// The rows whose counts a write has to record, unless there are none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> rows == 0,
        out matches Some(waiting) ==> waiting == rows,
))]
pub(crate) fn waiting_rows(rows: usize) -> Option<usize> {
    if rows > 0 { Some(rows) } else { None }
}

/// Keep the index name with its count, taking the last index on a tie.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.1 >= prior.1 && out.1 >= next.1,
        out == if prior.1 > next.1 { prior } else { next },
))]
pub(crate) fn larger_count<K>(prior: (K, usize), next: (K, usize)) -> (K, usize) {
    if next.1 >= prior.1 { next } else { prior }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        oversized ==> out == CountFailure::TooLarge(error),
        !oversized ==> out == CountFailure::Other(error),
))]
pub(crate) fn count_failure<E>(oversized: bool, error: E) -> CountFailure<E> {
    if oversized { CountFailure::TooLarge(error) } else { CountFailure::Other(error) }
}

/// The bytes of several batches, at most the largest number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures bytes + more <= usize::MAX ==> out == bytes + more,
        bytes + more > usize::MAX ==> out == usize::MAX,
))]
pub(crate) fn grown(bytes: usize, more: usize) -> usize {
    if more > usize::MAX - bytes { usize::MAX } else { bytes + more }
}

/// Whether rows, their counts and what stands beside them go into one record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> record_bytes(rows as int, counts as int, beside as int) <= stored,
))]
pub(crate) fn fits_record(rows: usize, counts: usize, beside: usize, stored: usize) -> bool {
    if beside > stored || counts > stored - beside {
        false
    } else {
        rows <= (stored - beside - counts) / 2
    }
}

/// The room for the counts of one row, where they are larger than that room.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> bytes > left_beside(stored, first),
        out matches Some(room) ==> room == left_beside(stored, first),
))]
pub(crate) fn exceeded_room(bytes: usize, stored: usize, first: usize) -> Option<usize> {
    let room = if first <= stored { stored - first } else { 0 };
    if bytes > room { Some(room) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_tied_count_names_the_last_projection_and_an_unrelated_error_survives() {
        let rows = [("typed", 4), ("sql", 4), ("another", 3)];
        assert_eq!(rows.into_iter().reduce(larger_count), Some(("sql", 4)));
        assert_eq!(count_failure(false, 7), CountFailure::Other(7));
        assert_eq!(count_failure(true, 12), CountFailure::TooLarge(12));
    }

    #[test]
    fn a_record_is_full_at_its_last_byte() {
        assert!(fits_record(10, 20, 30, 70));
        assert!(!fits_record(10, 20, 30, 69));
        assert!(!fits_record(11, 20, 30, 71));
        assert!(!fits_record(usize::MAX, 0, 0, 70));
        assert!(!fits_record(0, usize::MAX, 1, 70));
    }

    #[test]
    fn only_counts_above_their_room_are_refused() {
        assert_eq!(exceeded_room(60, 100, 40), None);
        assert_eq!(exceeded_room(61, 100, 40), Some(60));
    }
}
