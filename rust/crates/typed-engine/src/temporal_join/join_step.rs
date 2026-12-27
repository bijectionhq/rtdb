//! Where an interval join goes on, which slices it emits and what it charges for them.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_typed_model::model::ValidTime;

#[cfg(verus_keep_ghost)]
verus! {
/// What ends at `end` has ended by `at`. An open end never does.
pub(super) open spec fn over(end: Option<i64>, at: i64) -> bool {
    match end { Some(end) => end <= at, None => false }
}

pub(super) open spec fn capped(sum: int) -> int {
    if sum <= u64::MAX { sum } else { u64::MAX as int }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> over(end, at)))]
pub(super) fn is_over(end: Option<i64>, at: i64) -> bool {
    match end { Some(end) => end <= at, None => false }
}

/// Whether a window holds an instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !over(window.to, window.from)))]
pub(super) fn is_window(window: ValidTime) -> bool {
    !is_over(window.to, window.from)
}

/// A held read with a finite end never admits an open-ended probe.
/// Both intervals are independently checked for nonemptiness by overlap.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> held.from <= probe.from && match held.to {
        None => true,
        Some(end) => match probe.to { Some(stop) => stop <= end, None => false },
    },
))]
pub(super) fn inside(held: ValidTime, probe: ValidTime) -> bool {
    held.from <= probe.from && match (held.to, probe.to) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(end), Some(stop)) => stop <= end,
    }
}

/// The first right version from `start` on that has not ended by `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    start <= out,
    out <= spans@.len() || out == start,
    forall|i: int| start <= i < out ==> over((#[trigger] spans@[i]).to, at),
    out < spans@.len() ==> !over(spans@[out as int].to, at),
))]
pub(super) fn first_open(spans: &[ValidTime], start: usize, at: i64) -> usize {
    let mut next = start;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start <= next,
            next <= spans@.len() || next == start,
            forall|i: int| start <= i < next ==> over((#[trigger] spans@[i]).to, at),
        decreases spans@.len() - next,
    ))]
    while next < spans.len() {
        if !is_over(spans[next].to, at) { return next; }
        next += 1;
    }
    next
}

/// Whether a slice goes on where the last one ended, so that both are one. Only a mode that keeps the matched part of a left row
/// without its right rows `merges` them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> merges && same_left && !paired && end == Some(from),
))]
pub(super) fn goes_on(merges: bool, same_left: bool, paired: bool, end: Option<i64>, from: i64) -> bool {
    match end {
        Some(end) => merges && same_left && !paired && end == from,
        None => false,
    }
}

/// The last slice with the one that goes on behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.from == held.from, out.to == next.to))]
pub(super) fn lengthened(held: ValidTime, next: ValidTime) -> ValidTime {
    ValidTime { from: held.from, to: next.to }
}

/// What a refusal gives back after one more slice was charged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(charged + unit)))]
pub(super) fn total_charge(charged: u64, unit: u64) -> u64 {
    if charged <= u64::MAX - unit { charged + unit } else { u64::MAX }
}

/// Whether the instants of both sides are emitted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !shows_right && !keeps_matched))]
pub(super) fn emits_met(shows_right: bool, keeps_matched: bool) -> bool {
    shows_right || keeps_matched
}

/// The right row that a matched slice names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> shows_right,
    out matches Some(offset) ==> offset == at,
))]
pub(super) fn right_offset(shows_right: bool, at: usize) -> Option<usize> {
    if shows_right { Some(at) } else { None }
}

/// The right row behind `at`. No timeline has a row at the last number.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    at < usize::MAX ==> out == at + 1,
    at == usize::MAX ==> out == at,
))]
pub(super) fn next_offset(at: usize) -> usize {
    if at < usize::MAX { at + 1 } else { at }
}

/// The union contains this slice exactly when some probe through this start still covers it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == if through < end { end } else { through },
        out.1 <==> (index < through || index < end),
))]
pub(super) fn probe_frontier(index: usize, through: usize, end: usize) -> (usize, bool) {
    let next = if end > through { end } else { through };
    (next, index < next)
}

/// Contiguous probes keep their width in the compact output. Empty probes name no slice.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if width == 0 {
        Some((0usize, 0usize))
    } else {
        match first {
            Some(rank) if rank + width <= usize::MAX => Some((rank, (rank + width) as usize)),
            _ => None,
        }
    },
))]
pub(super) fn compact_probe(first: Option<usize>, width: usize) -> Option<(usize, usize)> {
    if width == 0 { return Some((0, 0)); }
    match first {
        Some(rank) if rank <= usize::MAX - width => Some((rank, rank + width)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn span(from: i64, to: Option<i64>) -> ValidTime { ValidTime { from, to } }

    #[test]
    fn the_cursor_passes_only_ended_versions_and_never_goes_back() {
        let spans = [span(0, Some(3)), span(3, Some(5)), span(7, None)];
        assert_eq!(first_open(&spans, 0, 2), 0);
        assert_eq!(first_open(&spans, 0, 3), 1);
        assert_eq!(first_open(&spans, 0, i64::MAX), 2);
        assert_eq!(first_open(&spans, 2, 0), 2);
        assert_eq!(first_open(&spans[..2], 0, 5), 2);
        assert_eq!(first_open(&spans, 4, 5), 4);
    }

    #[test]
    fn charges_stop_at_the_last_number() {
        assert_eq!(total_charge(3, 4), 7);
        assert_eq!(total_charge(u64::MAX - 4, 4), u64::MAX);
        assert_eq!(total_charge(u64::MAX - 3, 4), u64::MAX);
    }
}
