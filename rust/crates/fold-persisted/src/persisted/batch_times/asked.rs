//! Which position a question for an applied transaction may be looked up at. The Verus area is `batch_asked`.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::logical::TimeUnit;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: batch_clock = RTDB.System.Compose.WriterClock.looksUp
pub(super) open spec fn asked_spec(
    staged: bool, position: i64, time: i64, cap: Option<i64>, head: Option<i64>,
) -> bool {
    !staged && 0 <= position
        && (match cap { Some(limit) => time <= limit, None => true })
        && (match head { Some(newest) => position <= newest, None => true })
}

// lean-link: batch_clock = RTDB.System.Compose.WriterClock.confirmsTime
pub(super) closed spec fn confirms_spec(recorded: Option<i64>, requested: i64) -> bool {
    match recorded { Some(stamp) => stamp == requested, None => false }
}

}

/// The position of the transaction `(position, time)`, where a snapshot can record it. A snapshot with staged writes answers for
/// none, and none is recorded above the snapshot's cap or its newest transaction `head`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> asked_spec(staged, position, time, cap, head),
    out is Some <==> !staged && position >= 0 && (cap matches Some(cap) ==> time <= cap) && (head matches Some(head) ==> position <= head),
    out matches Some(at) ==> at == position,
))]
pub(super) fn asked(staged: bool, position: i64, time: i64, cap: Option<i64>, head: Option<i64>) -> Option<u64> {
    if staged || position < 0 { return None; }
    if let Some(cap) = cap { if time > cap { return None; } }
    if let Some(head) = head { if position > head { return None; } }
    Some(position as u64)
}

/// Only positions representable in a stored event can be written to the batch table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> at <= i64::MAX,
    out matches Some(position) ==> position == at,
))]
pub(super) fn event_position(at: u64) -> Option<i64> {
    if at > i64::MAX as u64 { None } else { Some(at as i64) }
}

/// A batch row uses the same position in its header and key, and the system time in microseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> at <= i64::MAX,
    out matches Some((position, ticks, unit)) ==> position == at && ticks == time && unit is Microsecond,
))]
pub(super) fn event_fields(at: u64, time: i64) -> Option<(i64, i64, TimeUnit)> {
    match event_position(at) {
        Some(position) => Some((position, time, TimeUnit::Microsecond)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if unit is Microsecond { Some(ticks) } else { None },
))]
pub(super) fn recorded_time(ticks: i64, unit: TimeUnit) -> Option<i64> {
    match unit {
        TimeUnit::Microsecond => Some(ticks),
        TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Nanosecond => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> confirms_spec(recorded, requested),
    out <==> recorded == Some(requested),
))]
pub(super) fn confirms(recorded: Option<i64>, requested: i64) -> bool {
    match recorded { Some(time) => time == requested, None => false }
}

/// A predecessor with the right time is evidence only for its own full batch id.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (found@ == target@)))]
pub(super) fn exact_row(found: &[u8; 16], target: &[u8; 16]) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { broadcast use vstd::laws_eq::group_laws_eq; }
    let same = *found == *target;
    #[cfg(verus_keep_ghost)]
    proof! {
        if found@ == target@ { assert(*found =~= *target); }
        if same { assert(found@ =~= target@); }
    }
    same
}

/// A row without a usable time is still a hit. It must not expose an older source.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Evidence {
    Missing,
    Row(Option<i64>),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match live { None => None, Some(time) => Some(time == requested) },
))]
pub(super) fn after_live(live: Option<i64>, requested: i64) -> Option<bool> {
    match live {
        None => None,
        Some(time) => Some(confirms(Some(time), requested)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match found { Evidence::Missing => None, Evidence::Row(time) => Some(time == Some(requested)) },
))]
pub(super) fn after_segments(found: Evidence, requested: i64) -> Option<bool> {
    match found {
        Evidence::Missing => None,
        Evidence::Row(time) => Some(confirms(time, requested)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> found == Evidence::Row(Some(requested)),
))]
pub(super) fn after_files(found: Evidence, requested: i64) -> bool {
    match after_segments(found, requested) {
        Some(answer) => answer,
        None => false,
    }
}

/// Version zero is the empty history bound, even though transaction zero can be looked up by key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> version > 0))]
pub(super) fn has_predecessor_range(version: u64) -> bool {
    version != 0
}

/// The time and position bounds for sharing raw durable predecessors.
/// A negative transaction id precedes every durable position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match basis {
        None => cap is None,
        Some(pair) => cap == Some(pair.1) && pair.0 <= through,
    },
))]
pub(super) fn shares_stream(cap: Option<i64>, basis: Option<(i64, i64)>, through: u64) -> bool {
    match (cap, basis) {
        (None, None) => true,
        (Some(time), Some((position, recorded))) => {
            time == recorded && (position < 0 || position as u64 <= through)
        }
        _ => false,
    }
}

/// A private predecessor or a different durable stream must never populate the shared index.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !overlays && !staged && match basis {
        None => cap is None,
        Some(pair) => cap == Some(pair.1) && pair.0 <= through,
    },
))]
pub(super) fn shared_basis(
    overlays: bool, staged: bool, cap: Option<i64>, basis: Option<(i64, i64)>, through: u64,
) -> bool {
    !overlays && !staged && shares_stream(cap, basis, through)
}

/// An indexed absence survives a restore.
/// A cached row taken back by a restore becomes a cache miss, so the preceding row can be found.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if (cached matches Some(Some(_))) && undone is Some { None } else { cached },
))]
pub(super) fn cached_answer<T>(cached: Option<Option<T>>, undone: Option<u64>) -> Option<Option<T>> {
    match (cached, undone) {
        (Some(Some(_)), Some(_)) => None,
        (answer, _) => answer,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match first { Some(position) => position, None => cut },
))]
pub(crate) fn written_at(first: Option<u64>, cut: u64) -> u64 {
    match first { Some(at) => at, None => cut }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_tied_predecessor_cannot_supply_another_rows_time() {
        let target = [0; 16];
        assert!(exact_row(&target, &target));
        for offset in 0..16 {
            let other = std::array::from_fn(|i| u8::from(i == offset));
            assert!(!exact_row(&other, &target));
        }
    }

    #[test]
    fn only_a_missing_row_leaves_an_older_source_to_try() {
        assert_eq!(after_live(Some(41), 42), Some(false));
        assert_eq!(after_live(None, 42), None);
        assert_eq!(after_segments(Evidence::Row(None), 42), Some(false));
        assert_eq!(after_segments(Evidence::Missing, 42), None);
        assert!(!after_files(Evidence::Missing, 42));
        assert!(!after_files(Evidence::Row(None), 42));
        assert!(after_files(Evidence::Row(Some(42)), 42));
    }

    #[test]
    fn a_stored_batch_only_confirms_its_own_microsecond() {
        let (position, ticks, unit) = event_fields(i64::MAX as u64, i64::MIN).unwrap();
        assert_eq!(position, i64::MAX);
        assert!(confirms(recorded_time(ticks, unit), i64::MIN));
        assert!(!confirms(recorded_time(ticks, unit), 0));
        for other in [TimeUnit::Second, TimeUnit::Millisecond, TimeUnit::Nanosecond] {
            assert!(!confirms(recorded_time(ticks, other), ticks));
        }
        assert_eq!(event_fields(i64::MAX as u64 + 1, 0), None);
    }

    #[test]
    fn a_restore_reopens_the_lookup_instead_of_returning_a_negative_hit() {
        assert!(!has_predecessor_range(0));
        assert!(has_predecessor_range(1));
        assert!(shared_basis(false, false, Some(1), Some((2, 1)), 2));
        assert!(!shared_basis(true, false, Some(1), Some((2, 1)), 2));
        assert!(!shared_basis(false, true, Some(1), Some((2, 1)), 2));
        assert_eq!(cached_answer(Some(Some(8)), Some(0)), None);
        assert_eq!(cached_answer(Some(Some(8)), None), Some(Some(8)));
        assert_eq!(cached_answer::<u8>(Some(None), None), Some(None));
        assert_eq!(cached_answer::<u8>(None, None), None);
        assert_eq!(written_at(Some(4), 9), 4);
        assert_eq!(written_at(None, 9), 9);
    }

    #[test]
    fn a_transaction_above_the_cap_or_the_head_is_not_looked_up() {
        assert_eq!((asked(false, 3, 7, Some(7), Some(3)), asked(false, 3, 7, None, None)), (Some(3), Some(3)));
        assert_eq!((asked(true, 3, 7, None, None), asked(false, -1, 7, None, None)), (None, None));
        assert_eq!((asked(false, 3, 8, Some(7), None), asked(false, 4, 7, None, Some(3))), (None, None));
    }

    #[test]
    fn stored_positions_do_not_wrap_into_negative_transactions() {
        assert_eq!(event_position(i64::MAX as u64), Some(i64::MAX));
        assert_eq!(event_position(i64::MAX as u64 + 1), None);
        assert_eq!(event_position(u64::MAX), None);
    }

    #[test]
    fn shared_predecessors_require_the_same_time_cap_and_no_future_batch() {
        assert!(shares_stream(None, None, 0));
        assert!(!shares_stream(Some(0), None, 0));
        assert!(!shares_stream(None, Some((0, 0)), 0));
        assert!(!shares_stream(Some(1), Some((0, 0)), 0));
        assert!(shares_stream(Some(1), Some((-1, 1)), 0));
        assert!(shares_stream(Some(1), Some((2, 1)), 2));
        assert!(!shares_stream(Some(1), Some((3, 1)), 2));
        assert!(shares_stream(Some(1), Some((i64::MAX, 1)), u64::MAX));
    }
}
