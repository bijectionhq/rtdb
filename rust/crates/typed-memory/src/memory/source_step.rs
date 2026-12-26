//! Pure verified decision steps for `memory/source.rs`.
//!
//! Covers memory read-budget arithmetic and headroom clamping, empty-range history
//! admission, restore-interval overlap detection, row visibility prechecks, key-page
//! limits, and primary-walk overflow handling.
//!
//! `verification/verus/w7_typed_mem_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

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

/// Checks whether a restore `(cap, marker)` intervenes in an empty-range history window `(after, latest]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (marker > after && cap < latest),
))]
pub fn restore_intervenes(cap: u64, marker: u64, after: u64, latest: u64) -> bool {
    marker > after && cap < latest
}

/// Checks whether an empty hash-interval history proof is complete and uncorrupted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            gen_matches
            && erased_empty
            && !has_intervening_restore
            && !has_wholesale_change
        ),
))]
pub fn empty_range_history_admitted(
    gen_matches: bool,
    erased_empty: bool,
    has_intervening_restore: bool,
    has_wholesale_change: bool,
) -> bool {
    gen_matches && erased_empty && !has_intervening_restore && !has_wholesale_change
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
