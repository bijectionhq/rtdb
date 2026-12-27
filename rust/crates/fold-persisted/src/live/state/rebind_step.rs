//! Whether a staged write can move to a later position without a new decision.
//!
//! A rebind builds the write again from its tables, so what the write carries beside them is lost unless the rebind hands it
//! on. A write that carries anything else is decided afresh. The Verus area `staged_write` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a staged write carries beside its tables, or what a rebind hands on. Each field is one of `StagedWrite`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Beside {
    pub(super) labels: bool,
    pub(super) renewed: bool,
    pub(super) index_changes: bool,
    pub(super) sql_tables: bool,
    pub(super) index: bool,
    pub(super) automatic_expiries: bool,
    pub(super) erased_series: bool,
    pub(super) emptied_rows: bool,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) const NOTHING: Beside = Beside {
    labels: false, renewed: false, index_changes: false, sql_tables: false, index: false, automatic_expiries: false,
    erased_series: false, emptied_rows: false,
};

#[cfg(verus_keep_ghost)]
verus! {

/// Everything that the write carries is handed on.
pub(super) open spec fn kept(carried: Beside, handed_on: Beside) -> bool {
    &&& carried.labels ==> handed_on.labels
    &&& carried.renewed ==> handed_on.renewed
    &&& carried.index_changes ==> handed_on.index_changes
    &&& carried.sql_tables ==> handed_on.sql_tables
    &&& carried.index ==> handed_on.index
    &&& carried.automatic_expiries ==> handed_on.automatic_expiries
    &&& carried.erased_series ==> handed_on.erased_series
    &&& carried.emptied_rows ==> handed_on.emptied_rows
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == kept(carried, handed_on)))]
pub(super) fn loses_nothing(carried: Beside, handed_on: Beside) -> bool {
    (!carried.labels || handed_on.labels) && (!carried.renewed || handed_on.renewed)
        && (!carried.index_changes || handed_on.index_changes) && (!carried.sql_tables || handed_on.sql_tables)
        && (!carried.index || handed_on.index) && (!carried.automatic_expiries || handed_on.automatic_expiries)
        && (!carried.erased_series || handed_on.erased_series) && (!carried.emptied_rows || handed_on.emptied_rows)
}

/// Whether the event at place `at` of a table has the ordinal `at` in its own transaction. `ordinal` is `None` for an event
/// that states no position or one of another transaction. A rebind numbers the events by their places, so only then does it
/// keep their order across the tables.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (ordinal == Some(at))))]
pub(super) fn stands_at(ordinal: Option<u64>, at: u64) -> bool {
    match ordinal { Some(ordinal) => ordinal == at, None => false }
}

/// Whether a write to a table changes the table catalog: the table is new to it, or the write places it under another class.
/// A write that declares no class (`home`) leaves the one that the table has.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!listed || (!home && !same_class))))]
pub(super) fn changes_catalog(listed: bool, home: bool, same_class: bool) -> bool { !listed || (!home && !same_class) }

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_write_that_carries_what_a_rebind_drops_is_not_rebound() {
        let handed_on = Beside { labels: true, index: true, ..NOTHING };
        assert!(loses_nothing(NOTHING, NOTHING) && loses_nothing(handed_on, handed_on));
        for carried in [
            Beside { renewed: true, ..NOTHING }, Beside { index_changes: true, ..NOTHING },
            Beside { sql_tables: true, ..NOTHING }, Beside { automatic_expiries: true, ..NOTHING },
            Beside { erased_series: true, ..NOTHING }, Beside { emptied_rows: true, ..NOTHING },
        ] {
            assert!(!loses_nothing(carried, handed_on), "{carried:?}");
        }
        assert!(!loses_nothing(handed_on, NOTHING));
    }
}
