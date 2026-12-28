//! History-floor admission, checkpoint replacement and collection progress (Pass D §3.6, Verus `reclaim_kernel`).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use std::collections::BTreeMap;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use {
    rtdb_storage_encoding::coord::HistoryFloor,
    rtdb_storage_encoding::id::TableRef,
    rtdb_value::timestamp::Timestamp,
};

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[path = "history_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod history_step;

/// Read refusal returned by [`check_history_floor`].
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: reclaim_kernel
pub enum Refusal {
    BelowFloor { floor: u64 },
    UnknownHistoryFloor,
}

/// An unavailable map can tell us only whether the read selected any tables.
/// A checked map supplies the greatest violated position, if any.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: reclaim_kernel
pub(crate) enum FloorCheck {
    Unavailable { selected: bool },
    Checked(Option<u64>),
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: reclaim_kernel = RTDB.Reclaim.belowHistoryFloor
pub open spec fn history_floor_refuses(
    cut: u64, floor: u64, cap: Option<int>, floor_time: int,
) -> bool {
    cut < floor || (match cap {
        Some(time) => time < floor_time,
        None => false,
    })
}

/// A hold starts at or above the floor that collection may already have reached, in position and in time.
pub open spec fn hold_admitted(cut: u64, time: int, floor: u64, read_floor: int) -> bool {
    floor <= cut && read_floor <= time
}

// lean-link: reclaim_kernel = RTDB.Reclaim.historyVerdict
pub(crate) open spec fn history_verdict_spec(check: FloorCheck) -> Result<(), Refusal> {
    match check {
        FloorCheck::Unavailable { selected } =>
            if selected { Err(Refusal::UnknownHistoryFloor) } else { Ok(()) },
        FloorCheck::Checked(greatest) => match greatest {
            Some(floor) => Err(Refusal::BelowFloor { floor }),
            None => Ok(()),
        },
    }
}

}

/// A logical cut and its optional time cap must both reach the floor.
/// Reads may omit a cap. A replacement checkpoint always supplies its lease.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == history_floor_refuses(cut, floor, (match cap {
        Some(time) => Some(time as int),
        None => None,
    }), floor_time as int),
))]
pub fn below_history_floor(cut: u64, floor: u64, cap: Option<i64>, floor_time: i64) -> bool {
    cut < floor
        || match cap {
            Some(time) => time < floor_time,
            None => false,
        }
}

/// Whether a new hold on the history from version `cut` and time `time` may start. The caller relies on this to keep
/// that history: a root written before the hold does not carry it, so collection may rank the roots without it, and it
/// keeps the root that serves `floor` and every root above (`RTDB.Reclaim.HoldAdmission.held_history_stands`).
/// `floor` is the restorable position on the head, and `read_floor` the read floor that the writer folded.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == hold_admitted(cut, time as int, floor, read_floor as int),
))]
pub fn admits_hold(cut: u64, time: i64, floor: u64, read_floor: i64) -> bool {
    !below_history_floor(cut, floor, Some(time), read_floor)
}

/// The same checked logical position must be used for the pruned image
/// and its archived floor seal. A local checkpoint cannot discharge a
/// placed database's obligations, and the annex must carry an actual time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (!placed && (annex matches Some(t) && raised_time <= t)
            && !(pin matches Some(t) && t < raised_time) && !(hold matches Some(t) && t < raised_time)),
        out matches Some(v) ==> v <= raised && v <= committed && (v == raised || v == committed),
))]
pub fn replacement_version(
    raised: u64, raised_time: i64, placed: bool, committed: u64,
    annex: Option<i64>, pin: Option<i64>, hold: Option<i64>,
) -> Option<u64> {
    let time = annex?;
    if placed || time < raised_time
        || matches!(hold, Some(held) if held < raised_time)
        || matches!(pin, Some(held) if held < raised_time)
    {
        return None;
    }
    Some(raised.min(committed))
}

/// A logical receipt advances only once the settled physical prefix reaches
/// the archive bound. Version and log positions are compared only in pairs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (previous < candidate && archive_bound <= settled_lsn),
        out matches Some(v) ==> v == candidate,
))]
pub fn certified_history_version(
    candidate: u64, previous: u64, settled_lsn: u64, archive_bound: u64,
) -> Option<u64> {
    if settled_lsn >= archive_bound && candidate > previous { Some(candidate) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == history_verdict_spec(check),
))]
fn history_verdict(check: FloorCheck) -> Result<(), Refusal> {
    match check {
        FloorCheck::Unavailable { selected: true } => Err(Refusal::UnknownHistoryFloor),
        FloorCheck::Checked(Some(floor)) => Err(Refusal::BelowFloor { floor }),
        FloorCheck::Unavailable { selected: false } | FloorCheck::Checked(None) => Ok(()),
    }
}

/// Checks every table the read can touch against its floors in the same applied database.
/// An unavailable map returns `UnknownHistoryFloor` when the read touches tables.
/// Within a complete map, an absent table has no floor.
/// An absent cap leaves only the cut restriction.
/// `BelowFloor` identifies the greatest violated floor position.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
pub fn check_history_floor<'a>(
    floors: Option<&BTreeMap<TableRef, HistoryFloor>>,
    tables: impl IntoIterator<Item = &'a TableRef>,
    cut: u64,
    cap: Option<Timestamp>,
) -> Result<(), Refusal> {
    let mut tables = tables.into_iter();
    let Some(floors) = floors else {
        return history_verdict(FloorCheck::Unavailable { selected: tables.next().is_some() });
    };
    let retired = tables
        .filter_map(|table| floors.get(table))
        .fold(None, |held, floor| {
            let refused = below_history_floor(cut, floor.position, cap.map(|time| time.0), floor.system_time.0);
            history_step::greatest_refused(held, refused, floor.position)
        });
    history_verdict(FloorCheck::Checked(retired))
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use rtdb_value::timestamp::Timestamp;

    use super::*;

    #[test]
    fn replacement_requires_an_aligned_committed_raise_below_every_live_bound() {
        assert_eq!(replacement_version(60, 12, false, 50, Some(12), Some(12), Some(12)), Some(50));
        assert_eq!(replacement_version(35, 12, false, 50, Some(15), None, None), Some(35));
        assert_eq!(replacement_version(60, 12, true, 50, Some(12), None, None), None);
        assert_eq!(replacement_version(60, i64::MIN, false, 50, None, None, None), None);
        assert_eq!(replacement_version(60, 12, false, 50, Some(11), None, None), None);
        assert_eq!(replacement_version(60, 12, false, 50, Some(12), Some(11), None), None);
        assert_eq!(replacement_version(60, 12, false, 50, Some(12), None, Some(11)), None);
        assert!(below_history_floor(49, 50, Some(12), 12));
        assert!(below_history_floor(50, 50, Some(11), 12));
        assert!(!below_history_floor(50, 50, Some(12), 12));
    }

    #[test]
    fn a_hold_starts_at_or_above_the_floor_in_position_and_in_time() {
        assert!(admits_hold(50, 12, 50, 12));
        assert!(!admits_hold(49, 12, 50, 12));
        assert!(!admits_hold(50, 11, 50, 12));
        assert!(admits_hold(0, i64::MIN, 0, i64::MIN));
    }

    #[test]
    fn a_zero_position_refusal_is_distinct_from_an_unknown_or_unrestricted_floor() {
        let table = TableRef::new("public", "t");
        let floors = BTreeMap::from([(table.clone(), HistoryFloor { position: 0, system_time: Timestamp(1) })]);
        let cap = Some(Timestamp(0));
        assert_eq!(check_history_floor(None, [&table], 0, cap), Err(Refusal::UnknownHistoryFloor));
        assert_eq!(check_history_floor(Some(&BTreeMap::new()), [&table], 0, cap), Ok(()));
        assert_eq!(check_history_floor(Some(&floors), [&table], 0, cap), Err(Refusal::BelowFloor { floor: 0 }));
    }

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
