//! The history horizon, read basis and accumulated charges of a prefetch round.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn least(held: int, asked: int) -> int {
    if held <= asked { held } else { asked }
}

pub(super) open spec fn told(bytes: int) -> int {
    if bytes <= usize::MAX { bytes } else { usize::MAX as int }
}
}

/// A read of any history cannot use the cut time to discard older runs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if history { i64::MIN } else { cut },
))]
pub(super) fn history_from(history: bool, cut: i64) -> i64 {
    if history { i64::MIN } else { cut }
}

/// Each count can extend the requested history, never shorten it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == least(held as int, asked as int),
        out <= held && out <= asked,
        out == held || out == asked,
))]
pub(super) fn earlier(held: i64, asked: i64) -> i64 {
    if asked < held { asked } else { held }
}

/// Only a different read basis needs the undo check. It is the requested position that must still exist.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if same_cut { None } else { Some(requested) },
))]
pub(super) fn checks_undone(same_cut: bool, requested: u64) -> Option<u64> {
    if same_cut { None } else { Some(requested) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (missing == 0)))]
pub(super) fn is_resident(missing: usize) -> bool {
    missing == 0
}

/// The first question per row reaches furthest back. Later questions reuse that row's answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_row != Some(true))))]
pub(super) fn asked(same_row: Option<bool>) -> bool {
    !matches!(same_row, Some(true))
}

/// Charge one more item only after admission has accepted it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == told(held + more)))]
pub(super) fn with_more(held: usize, more: usize) -> usize {
    held.saturating_add(more)
}

/// Ask for no batch later than the request or beyond the read basis.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if requested < through { requested } else { through },
))]
pub(super) fn within_cut(requested: u64, through: u64) -> u64 {
    requested.min(through)
}

/// The section identity and coverage are held twice, plus both parts of the table name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == told(2 * entry + schema + table),
        out == if 2 * entry + schema + table <= usize::MAX {
            2 * entry + schema + table
        } else { usize::MAX as int },
))]
pub(super) fn coverage_bytes(entry: usize, schema: usize, table: usize) -> usize {
    entry.saturating_mul(2).saturating_add(schema).saturating_add(table)
}

/// Whether a kept range also answers a read at this cut: neither coordinate lies before the one it was read at.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> position >= read_position && time >= read_time,
))]
pub(super) fn answers_cut(read_position: u64, read_time: i64, position: u64, time: i64) -> bool {
    position >= read_position && time >= read_time
}

/// Whether an entry stays beside a new one. An entry of a closed store goes, and so does the one that the new entry replaces.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> live && !(same_database && same_store),
))]
pub(super) fn stays_kept(live: bool, same_database: bool, same_store: bool) -> bool {
    live && !(same_database && same_store)
}

/// Whether the oldest entry must go before one more is kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> held >= capacity,
))]
pub(super) fn makes_room(held: usize, capacity: usize) -> bool {
    held >= capacity
}
