//! Pure history-floor read-capture check (Pass D §3.6, Verus `reclaim_kernel`).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(not(verus_keep_ghost))]
use std::collections::BTreeMap;

#[cfg(not(verus_keep_ghost))]
use rtdb_budget::kernel::{HistoryFloor, Time};
#[cfg(not(verus_keep_ghost))]
use rtdb_value::id::TableRef;

/// Read refusal returned by [`check_history_floor`].
#[cfg(not(verus_keep_ghost))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Refusal {
    BelowFloor { floor: u64 },
    UnknownHistoryFloor,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn history_floor_refuses(
    cut: u64, floor: u64, cap: Option<int>, floor_time: int,
) -> bool {
    cut < floor || (match cap {
        Some(time) => time < floor_time,
        None => false,
    })
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == history_floor_refuses(cut, floor, (match cap {
        Some(time) => Some(time as int),
        None => None,
    }), floor_time as int),
))]
pub(crate) fn below_history_floor(cut: u64, floor: u64, cap: Option<i64>, floor_time: i64) -> bool {
    cut < floor
        || match cap {
            Some(time) => time < floor_time,
            None => false,
        }
}

/// Checks every table the read can touch against its floors in the same applied database.
/// An unavailable map returns `UnknownHistoryFloor` when the read touches tables.
/// Within a complete map, an absent table has no floor.
/// An absent cap leaves only the cut restriction.
/// `BelowFloor` identifies the greatest violated floor position.
#[cfg(not(verus_keep_ghost))]
pub fn check_history_floor<'a>(
    floors: Option<&BTreeMap<TableRef, HistoryFloor>>,
    tables: impl IntoIterator<Item = &'a TableRef>,
    cut: u64,
    cap: Option<Time>,
) -> Result<(), Refusal> {
    let mut tables = tables.into_iter();
    let Some(floors) = floors else {
        return if tables.next().is_none() {
            Ok(())
        } else {
            Err(Refusal::UnknownHistoryFloor)
        };
    };
    let retired = tables
        .filter_map(|table| floors.get(table))
        .filter(|floor| {
            below_history_floor(
                cut,
                floor.position,
                cap.map(|time| time.0),
                floor.system_time.0,
            )
        })
        .map(|floor| floor.position)
        .max();
    if let Some(floor) = retired {
        return Err(Refusal::BelowFloor { floor });
    }
    Ok(())
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use rtdb_value::timestamp::Timestamp;

    use super::*;

    #[test]
    fn check_history_floor_refuses_below_position_or_time_cap_and_reports_max_floor() {
        let a = TableRef::new("public", "a");
        let b = TableRef::new("public", "b");
        let c = TableRef::new("public", "c");
        let floors = BTreeMap::from([
            (a.clone(), HistoryFloor { position: 10, system_time: Timestamp(100) }),
            (b.clone(), HistoryFloor { position: 20, system_time: Timestamp(200) }),
        ]);

        assert_eq!(check_history_floor(None, [], 5, None), Ok(()));
        assert_eq!(check_history_floor(None, [&a], 5, None), Err(Refusal::UnknownHistoryFloor));
        assert_eq!(check_history_floor(Some(&floors), [&c], 5, None), Ok(()));
        assert_eq!(
            check_history_floor(Some(&floors), [&a, &b], 9, None),
            Err(Refusal::BelowFloor { floor: 20 }),
        );
        assert_eq!(
            check_history_floor(Some(&floors), [&a, &b], 20, Some(Timestamp(199))),
            Err(Refusal::BelowFloor { floor: 20 }),
        );
        assert_eq!(check_history_floor(Some(&floors), [&a, &b], 20, Some(Timestamp(200))), Ok(()));
    }
}
