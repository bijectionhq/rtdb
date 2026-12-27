//! Pure verified decision steps for `memory/source.rs`.
//!
//! Covers memory read-budget arithmetic and headroom clamping,
//! row visibility prechecks, key-page
//! limits, and primary-walk overflow handling.
//!
//! `verification/verus/w7_typed_mem_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One successful step spends exactly one poll or one cooperative yield.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is None) == (remaining == 0),
    out matches Some(left) ==> left + 1 == remaining,
))]
pub(crate) fn take_read_turn(remaining: u16) -> Option<u16> {
    if remaining == 0 { None } else { Some(remaining - 1) }
}

/// The successor of a seek past the last series can belong to the next table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == same_table,
    same_table ==> out == Some(candidate),
))]
pub(super) fn series_candidate<T>(same_table: bool, candidate: T) -> Option<T> {
    if same_table { Some(candidate) } else { None }
}

/// Reset at the yield boundary, keeping the counter below 128 on every call.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out < 128,
    out == 0 <==> previous >= 127,
    previous < 127 ==> out == previous + 1,
))]
pub(super) fn window_step(previous: u8) -> u8 {
    if previous >= 127 { 0 } else { previous + 1 }
}

/// Only an atemporal table whose last event covers all valid time can skip the history walk.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match last {
        Some((event, true)) if !temporal => Some(event),
        _ => None,
    },
))]
pub(super) fn latest_step<T>(temporal: bool, last: Option<(T, bool)>) -> Option<T> {
    if temporal { return None; }
    match last {
        Some((event, true)) => Some(event),
        _ => None,
    }
}

/// Whether to close a page when its history allowance runs out.
/// A restricted first key must still be filtered because the charge includes invisible versions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    ended ==> out == Ok(true),
    !ended && restricted ==> out == Ok(false),
    !ended && !restricted ==> out == Err(error),
))]
pub(super) fn history_overflow_step<E>(ended: bool, restricted: bool, error: E) -> Result<bool, E> {
    if ended { return Ok(true); }
    if restricted { Ok(false) } else { Err(error) }
}

/// Overflow-checked addition of `charged + bytes`, narrowed to `usize` for `MemoryBudget`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (total as int == charged as int + bytes as int),
        (charged as int + bytes as int <= u64::MAX as int && charged as int + bytes as int <= usize::MAX as int)
            ==> out is Some,
        (charged as int + bytes as int > u64::MAX as int || charged as int + bytes as int > usize::MAX as int)
            ==> out is None,
))]
pub fn budget_checked_total(charged: u64, bytes: u64) -> Option<usize> {
    if charged <= u64::MAX - bytes {
        let sum = charged + bytes;
        if sum <= usize::MAX as u64 {
            Some(sum as usize)
        } else {
            None
        }
    } else {
        None
    }
}

/// Computes the remaining reserved bytes after releasing `bytes` from `held` (saturating at 0).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        bytes <= held as u64 ==> out as int == held as int - bytes as int,
        bytes > held as u64 ==> out == 0usize,
        out <= held,
))]
pub fn budget_release_keep(held: usize, bytes: u64) -> usize {
    if bytes <= held as u64 {
        held - (bytes as usize)
    } else {
        0
    }
}

/// Computes effective read-budget headroom clamped by an optional per-operator `ceiling`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= room,
        ceiling is None ==> out == room,
        ceiling matches Some(c) ==> (
            (c <= charged ==> out == 0u64)
            && (c > charged && (c - charged) <= room ==> out == c - charged)
            && (c > charged && (c - charged) > room ==> out == room)
        ),
))]
pub fn budget_headroom(room: u64, ceiling: Option<u64>, charged: u64) -> u64 {
    match ceiling {
        None => room,
        Some(c) => {
            let cap = if c > charged { c - charged } else { 0 };
            if room <= cap { room } else { cap }
        }
    }
}

/// Precheck before cloning a row event in `MemorySections::admitted`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (live_ok && !is_erased && !is_hidden),
))]
pub fn row_admit_precheck(live_ok: bool, is_erased: bool, is_hidden: bool) -> bool {
    live_ok && !is_erased && !is_hidden
}

/// Checks whether a place-key directory scan has hit its page window cap `wanted`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> match wanted {
            Some(limit) => entries_len >= limit,
            None => false,
        },
))]
pub fn place_keys_at_limit(entries_len: usize, wanted: Option<usize>) -> bool {
    match wanted {
        Some(limit) => entries_len >= limit,
        None => false,
    }
}

/// Checks whether an erase mask lookup is needed for a section read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !erased_empty,
))]
pub fn section_mask_needed(erased_empty: bool) -> bool {
    !erased_empty
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_turns_stop_at_zero_and_a_seek_stops_at_the_table_boundary() {
        assert_eq!(take_read_turn(0), None);
        assert_eq!(take_read_turn(1), Some(0));
        assert_eq!(take_read_turn(u16::MAX), Some(u16::MAX - 1));
        assert_eq!(series_candidate(true, (4, 9)), Some((4, 9)));
        assert_eq!(series_candidate(false, (4, 9)), None);
    }

    #[test]
    fn primary_window_yields_on_the_128th_call() {
        assert_eq!(window_step(0), 1);
        assert_eq!(window_step(126), 127);
        assert_eq!(window_step(127), 0);
    }

    #[test]
    fn only_a_timeless_tail_can_stand_for_the_whole_history() {
        assert_eq!(latest_step(false, None::<(u8, bool)>), None);
        assert_eq!(latest_step(false, Some((3, false))), None);
        assert_eq!(latest_step(true, Some((3, true))), None);
        assert_eq!(latest_step(false, Some((3, true))), Some(3));
    }

    #[test]
    fn a_prefix_ends_before_overflow_even_for_restricted_readers() {
        assert_eq!(history_overflow_step(true, true, 7), Ok(true));
        assert_eq!(history_overflow_step(true, false, 7), Ok(true));
        assert_eq!(history_overflow_step(false, true, 7), Ok(false));
        assert_eq!(history_overflow_step(false, false, 7), Err(7));
    }
}
