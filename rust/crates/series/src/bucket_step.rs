//! Which samples and panes a series window takes, and the bytes that its fold charges.
//!
//! `verification/verus/w14_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The scale of the widest decimal, and the first magnitude that has more digits.
pub(super) const DECIMAL_DIGITS: u8 = 38;
const DECIMAL_END: u128 = 100_000_000_000_000_000_000_000_000_000_000_000_000;

#[cfg(verus_keep_ghost)]
verus! {
/// Windows of `span` panes that a range of `count` panes holds whole.
pub open spec fn whole_windows(count: int, span: int) -> int {
    if span <= count + 1 { count + 1 - span } else { 0 }
}

/// Pane `index` belongs to the window of `span` panes that starts at `start`.
pub open spec fn in_window(index: int, start: int, span: int) -> bool {
    start <= index < start + span
}

/// One field holds decimals or binary numbers, and never both.
pub open spec fn mixed(seen: Option<bool>, decimal: Option<bool>) -> bool {
    seen is Some && decimal is Some && seen != decimal
}
}

/// Whether windows may span `span` of `count` panes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (1 <= span && (span <= count || (count == 0 && span == 1))),
))]
pub(super) fn span_fits(span: usize, count: usize) -> bool {
    let most = if count == 0 { 1 } else { count };
    span != 0 && span <= most
}

/// The windows that `count` panes hold whole.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count < usize::MAX,
    ensures
        out == whole_windows(count as int, span as int),
        1 <= span <= count ==> 1 <= out <= count,
))]
pub(super) fn window_count(count: usize, span: usize) -> usize {
    let ends = count + 1;
    if span <= ends { ends - span } else { 0 }
}

/// Whether a decimal has a scale and a magnitude that a sum of decimals takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (scale <= 38 && magnitude < 100_000_000_000_000_000_000_000_000_000_000_000_000u128),
))]
pub(super) fn decimal_fits(scale: u8, magnitude: u128) -> bool {
    scale <= DECIMAL_DIGITS && magnitude < DECIMAL_END
}

/// Whether a sample at `at` comes after every sample that the fold has taken.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (latest matches Some(before) ==> before < at),
))]
// lean-link: series_axis = RTDB.Read.SeriesInstant.Sampling.advances
pub(crate) fn follows(latest: Option<i64>, at: i64) -> bool {
    match latest {
        Some(before) => before < at,
        None => true,
    }
}

/// Whether a sample's number is of the other kind than those that its field held before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == mixed(seen, decimal)))]
pub(super) fn mixes(seen: Option<bool>, decimal: Option<bool>) -> bool {
    match (seen, decimal) {
        (Some(before), Some(now)) => before != now,
        (None, _) | (_, None) => false,
    }
}

/// Whether the sample of pane `index` is the first of its pane. `last` is the last pane that holds a sample.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (last != Some(index))))]
pub(super) fn opens_pane(last: Option<usize>, index: usize) -> bool {
    match last {
        Some(open) => open != index,
        None => true,
    }
}

/// Whether a number takes the place of the extremum. `beats` says whether it is strictly beyond the one held, so the earliest of
/// equal numbers stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (beats != Some(false))))]
pub(super) fn takes_extremum(beats: Option<bool>) -> bool {
    match beats {
        Some(beyond) => beyond,
        None => true,
    }
}

/// The bytes that a sum of `held` heap bytes takes on, where it gets `bytes` only while it holds none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        held == 0 ==> out == bytes,
        held != 0 ==> out == 0,
))]
pub(super) fn first_bytes(held: usize, bytes: usize) -> usize {
    if held == 0 { bytes } else { 0 }
}

/// What a new pane is charged: itself, its terms, and what the first sample makes them hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires terms * term + growth <= usize::MAX, pane + terms * term + growth <= u64::MAX,
    ensures out == pane + terms * term + growth,
))]
pub(super) fn pane_charge(pane: u64, terms: usize, term: usize, growth: usize) -> u64 {
    pane + (terms * term + growth) as u64
}

/// Whether a pane that waits enters the window that starts at `start`. Every pane before it has entered.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start + span <= usize::MAX,
    ensures
        out == (index < start + span),
        start <= index ==> out == in_window(index as int, start as int, span as int),
))]
pub(super) fn enters(index: usize, start: usize, span: usize) -> bool { index < start + span }

/// Whether the oldest pane that is held lies before the window that starts at `start`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (oldest matches Some(index) && index < start),
))]
pub(super) fn left_behind(oldest: Option<usize>, start: usize) -> bool {
    match oldest {
        Some(index) => index < start,
        None => false,
    }
}

/// What the two stacks of a rolling fold are charged for `panes` panes each.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 2 * panes <= u64::MAX, 2 * panes * pane <= u64::MAX,
    ensures out == 2 * panes * pane,
))]
pub(super) fn stacks_charge(panes: usize, pane: u64) -> u64 { 2 * panes as u64 * pane }

/// What an answered window is charged before its texts are built: itself, its values, and the texts at their bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bucket + values * value + texts <= usize::MAX, bucket + values * value + texts <= u64::MAX,
    ensures out == bucket + values * value + texts,
))]
pub(super) fn answer_charge(bucket: usize, values: usize, value: usize, texts: usize) -> u64 {
    (bucket + values * value + texts) as u64
}

/// What an answered window gives back: the state that it was made from, and the part of the bound that its texts left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires written <= bound, held + bound <= u64::MAX,
    ensures out == held + (bound - written), out >= held,
))]
pub(super) fn answer_release(held: u64, bound: usize, written: usize) -> u64 { held + (bound - written) as u64 }

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Selection { Min, Max, First, Last }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (selection is Last || (selection is Min && less) || (selection is Max && greater)),
))]
pub(super) fn selects_later(selection: Selection, less: bool, greater: bool) -> bool {
    match selection {
        Selection::Min => less,
        Selection::Max => greater,
        Selection::First => false,
        Selection::Last => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if seen is Some { seen } else { incoming },
))]
pub(super) fn observed_kind(seen: Option<bool>, incoming: Option<bool>) -> Option<bool> {
    match seen { Some(kind) => Some(kind), None => incoming }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if nan { None } else { Some(value) },
))]
pub(super) fn float_sample<T>(value: T, nan: bool) -> Option<T> {
    if nan { None } else { Some(value) }
}

pub(super) enum Accumulation { Count, Present, Sum, Squares, Select(Selection) }
