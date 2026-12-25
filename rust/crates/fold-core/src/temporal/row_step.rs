//! How a walk over the versions of rows, newest first, goes from one event to the next.
//!
//! An erase of a row takes every older version of it, so the walk remembers that it met one until the next row begins. An event
//! out of order is refused, since a newer version that comes late would show what it replaced.
//!
//! Verus area `row_events`.
#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::event_step::{Admission, Horizon, admit_at, applies};
use super::order_step::follows;

/// Which events a read takes.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Reads {
    /// Those below the end of the system window, where it has one. The events of a row come by their time alone.
    Below(Option<i64>),
    /// Those of a basis. The events of a row come by their whole place.
    Basis { horizon: Horizon, cap: i64 },
}

/// The last event of the row that the walk stands in, and whether an erase took the rest of the row.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Row { pub(super) last: (i64, u128, u64), pub(super) erased: bool }

/// What an event does. `row` is what the walk knows after it.
pub(super) struct Met { pub(super) same_row: bool, pub(super) applies: bool, pub(super) row: Row }

#[cfg(verus_keep_ghost)]
verus! {

/// The event may come after `last` within one row.
pub(super) open spec fn in_order(reads: Reads, at: (i64, u128, u64), last: (i64, u128, u64)) -> bool {
    match reads {
        Reads::Below(_) => at.0 <= last.0,
        Reads::Basis { .. } => at.0 < last.0 || (at.0 == last.0 && (at.1 < last.1 || (at.1 == last.1 && at.2 < last.2))),
    }
}

/// A read takes the event, where `erased` says whether a newer erase took the row.
pub(super) open spec fn taken(reads: Reads, time: i64, erase: bool, erased: bool) -> bool {
    match reads {
        Reads::Below(upper) => !erased && (erase || (upper matches Some(upper) ==> time < upper)),
        Reads::Basis { horizon: Horizon::Genesis { seen }, .. } => erase && (seen matches Some(head) && time <= head),
        Reads::Basis { horizon: Horizon::Applied { cut, seen }, cap } =>
            time <= seen && !erased && (erase || (time <= cut && time < cap)),
    }
}

/// The walk stands in the row of the event, and an erase took the rest of it.
pub(super) open spec fn was_erased(held: Option<(Ordering, Row)>) -> bool {
    held matches Some((Ordering::Equal, row)) && row.erased
}

}

/// Takes the event at `at`. `held` is the row that the walk stands in, with how the row of the event compares to it. `None` where
/// the event comes out of order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (held matches Some((order, row))
        && (order is Less || (order is Equal && !in_order(reads, at, row.last)))),
    out matches Some(met) ==> {
        &&& met.same_row == (held matches Some((Ordering::Equal, _)))
        &&& met.applies == taken(reads, at.0, erase, was_erased(held))
        &&& met.row.last == at
        &&& met.row.erased == (was_erased(held) || (met.applies && erase))
    },
))]
pub(super) fn meet(held: Option<(Ordering, Row)>, at: (i64, u128, u64), erase: bool, reads: Reads) -> Option<Met> {
    let (same_row, erased) = match held {
        None => (false, false),
        Some((Ordering::Less, _)) => return None,
        Some((Ordering::Greater, _)) => (false, false),
        Some((Ordering::Equal, row)) => {
            let ordered = match reads {
                Reads::Below(_) => at.0 <= row.last.0,
                Reads::Basis { .. } => follows(at, row.last),
            };
            if !ordered { return None; }
            (true, row.erased)
        }
    };
    let takes = match reads {
        Reads::Below(upper) => applies(erased, erase, at.0, upper),
        Reads::Basis { horizon, cap } => match admit_at(horizon, cap, at.0, erase, erased) {
            Admission::Apply => true,
            Admission::Skip => false,
        },
    };
    Some(Met { same_row, applies: takes, row: Row { last: at, erased: erased || (takes && erase) } })
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_erase_takes_the_rest_of_its_row_and_nothing_of_the_next() {
        let reads = Reads::Below(None);
        let erase = meet(None, (9, 0, 0), true, reads).unwrap();
        assert!(erase.applies && erase.row.erased && !erase.same_row);
        let older = meet(Some((Ordering::Equal, erase.row)), (9, 0, 0), false, reads).unwrap();
        assert!(!older.applies && older.row.erased);
        assert!(meet(Some((Ordering::Equal, older.row)), (10, 0, 0), false, reads).is_none(), "a newer version came late");
        assert!(meet(Some((Ordering::Less, older.row)), (1, 0, 0), false, reads).is_none(), "an earlier row came late");
        let next = meet(Some((Ordering::Greater, older.row)), (10, 0, 0), false, reads).unwrap();
        assert!(next.applies && !next.same_row && !next.row.erased);
    }
}
