//! Which version of a key is in force at an instant, and how two timelines share out their instants.
//!
//! `verification/verus/time_spans` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use rtdb_typed_model::model::valid_time::{holds, part_holds};
use rtdb_typed_model::model::ValidTime;

/// What one right version does to the rest of a left one.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Met {
    /// The instants before the right version.
    pub alone: Option<ValidTime>,
    /// The instants of both.
    pub both: Option<ValidTime>,
    /// Where the instants start that a later right version decides.
    pub rest: Option<i64>,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn lasts(span: ValidTime) -> bool { span.to matches Some(end) ==> span.from < end }

/// The first version has ended where the second starts.
pub open spec fn ends_by(earlier: ValidTime, later: ValidTime) -> bool { earlier.to matches Some(end) && end <= later.from }

/// Versions of one key: none is empty, and each has ended where a later one starts.
pub open spec fn laid_out(spans: Seq<ValidTime>) -> bool {
    &&& forall|i: int| 0 <= i < spans.len() ==> lasts(#[trigger] spans[i])
    &&& forall|i: int, j: int| 0 <= i < j < spans.len() ==> ends_by(#[trigger] spans[i], #[trigger] spans[j])
}

pub open spec fn started(span: ValidTime, at: i64, inclusive: bool) -> bool { span.from < at || (inclusive && span.from == at) }

pub open spec fn ended(span: ValidTime, at: i64) -> bool { span.to matches Some(end) && end <= at }

/// The two share an instant.
pub open spec fn touches(span: ValidTime, window: ValidTime) -> bool {
    !ended(span, window.from) && (window.to matches Some(end) ==> span.from < end)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == laid_out(spans@)))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sums in range.")]
pub(super) fn ordered(spans: &[ValidTime]) -> bool {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant next <= spans@.len(), laid_out(spans@.take(next as int)),
        decreases spans@.len() - next,
    ))]
    while next < spans.len() {
        let span = spans[next];
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(spans@[next as int] == span);
            assert forall|i: int| 0 <= i < next implies #[trigger] spans@.take(next as int)[i] == spans@[i] by {}
        }
        if let Some(end) = span.to {
            if end <= span.from {
                #[cfg(verus_keep_ghost)]
                proof! { assert(!lasts(spans@[next as int])); }
                return false;
            }
        }
        if next > 0 {
            let follows = match spans[next - 1].to { Some(end) => end <= span.from, None => false };
            if !follows {
                #[cfg(verus_keep_ghost)]
                proof! { assert(!ends_by(spans@[next - 1], spans@[next as int])); }
                return false;
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let (old, new) = (spans@.take(next as int), spans@.take(next + 1));
            assert forall|i: int| 0 <= i < next implies #[trigger] new[i] == old[i] by {}
            assert(new[next as int] == span);
            assert forall|i: int, j: int| 0 <= i < j < new.len() implies ends_by(#[trigger] new[i], #[trigger] new[j]) by {
                if j < next {
                    assert(ends_by(old[i], old[j]));
                } else if i < next - 1 {
                    assert(ends_by(old[i], old[next - 1]));
                    assert(lasts(old[next - 1]));
                }
            }
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(spans@.take(next as int) =~= spans@); }
    true
}

/// How many versions have started before `at`, or at it where that counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires laid_out(spans@),
    ensures out <= spans@.len(), forall|i: int| 0 <= i < spans@.len() ==> (i < out) == started(#[trigger] spans@[i], at, inclusive),
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sums in range.")]
fn begun(spans: &[ValidTime], at: i64, inclusive: bool) -> usize {
    let mut low: usize = 0;
    let mut high = spans.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            laid_out(spans@), low <= high <= spans@.len(),
            forall|i: int| 0 <= i < low ==> started(#[trigger] spans@[i], at, inclusive),
            forall|i: int| high <= i < spans@.len() ==> !started(#[trigger] spans@[i], at, inclusive),
        decreases high - low,
    ))]
    while low < high {
        let mid = low + (high - low) / 2;
        let from = spans[mid].from;
        #[cfg(verus_keep_ghost)]
        proof! {
            let here = spans@[mid as int];
            assert forall|i: int| 0 <= i < mid implies (#[trigger] spans@[i]).from < here.from by {
                assert(ends_by(spans@[i], here) && lasts(spans@[i]));
            }
            assert forall|i: int| mid < i < spans@.len() implies here.from < (#[trigger] spans@[i]).from by {
                assert(ends_by(here, spans@[i]) && lasts(here));
            }
        }
        if from < at || (inclusive && from == at) { low = mid + 1; } else { high = mid; }
    }
    low
}

/// How many versions have ended at `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires laid_out(spans@),
    ensures out <= spans@.len(), forall|i: int| 0 <= i < spans@.len() ==> (i < out) == ended(#[trigger] spans@[i], at),
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sums in range.")]
fn over(spans: &[ValidTime], at: i64) -> usize {
    let mut low: usize = 0;
    let mut high = spans.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            laid_out(spans@), low <= high <= spans@.len(),
            forall|i: int| 0 <= i < low ==> ended(#[trigger] spans@[i], at),
            forall|i: int| high <= i < spans@.len() ==> !ended(#[trigger] spans@[i], at),
        decreases high - low,
    ))]
    while low < high {
        let mid = low + (high - low) / 2;
        let gone = match spans[mid].to { Some(end) => end <= at, None => false };
        #[cfg(verus_keep_ghost)]
        proof! {
            let here = spans@[mid as int];
            assert(gone == ended(here, at));
            assert(lasts(here));
            assert forall|i: int| 0 <= i < mid && gone implies ended(#[trigger] spans@[i], at) by { assert(ends_by(spans@[i], here)); }
            assert forall|i: int| mid < i < spans@.len() && !gone implies !ended(#[trigger] spans@[i], at) by {
                assert(ends_by(here, spans@[i]) && lasts(spans@[i]));
            }
        }
        if gone { low = mid + 1; } else { high = mid; }
    }
    low
}

/// The last version that has started at `at`, even one that has ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires laid_out(spans@),
    ensures match out {
        Some(index) => index < spans@.len() && spans@[index as int].from <= at
            && forall|i: int| index < i < spans@.len() ==> at < (#[trigger] spans@[i]).from,
        None => forall|i: int| 0 <= i < spans@.len() ==> at < (#[trigger] spans@[i]).from,
    },
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the difference in range.")]
pub(super) fn predecessor(spans: &[ValidTime], at: i64) -> Option<usize> {
    let count = begun(spans, at, true);
    if count == 0 { None } else { Some(count - 1) }
}

/// The version in force at `at`. One that has ended does not stand in for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires laid_out(spans@),
    ensures match out {
        Some(index) => index < spans@.len() && holds(spans@[index as int], at),
        None => forall|i: int| 0 <= i < spans@.len() ==> !holds(#[trigger] spans@[i], at),
    },
))]
pub(super) fn as_of(spans: &[ValidTime], at: i64) -> Option<usize> {
    let index = match predecessor(spans, at) { Some(index) => index, None => return None };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < index implies !holds(#[trigger] spans@[i], at) by {
            assert(ends_by(spans@[i], spans@[index as int]));
        }
    }
    let stands = match spans[index].to { Some(end) => at < end, None => true };
    if stands { Some(index) } else { None }
}

/// The versions that share an instant with `window`, as the first of them and the one behind the last.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires laid_out(spans@), lasts(window),
    ensures
        out.0 <= out.1 <= spans@.len(),
        forall|i: int| 0 <= i < spans@.len() ==> (out.0 <= i < out.1) == touches(#[trigger] spans@[i], window),
))]
pub(super) fn overlap(spans: &[ValidTime], window: ValidTime) -> (usize, usize) {
    let first = over(spans, window.from);
    let end = match window.to { Some(to) => begun(spans, to, false), None => spans.len() };
    #[cfg(verus_keep_ghost)]
    proof! {
        if end < first {
            // It has ended by the start of the window, so it started before its end.
            let span = spans@[end as int];
            assert(ended(span, window.from) && lasts(span));
        }
    }
    (first, end)
}

/// Shares out `left` from `from` on with the next right version that has not ended there. Behind the last one all of it is alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        left matches Some(end) ==> from < end,
        right matches Some(right) ==> lasts(right) && !ended(right, from),
    ensures
        out.rest matches Some(rest) ==> from < rest && (left matches Some(end) ==> rest < end) && right is Some && right->0.to == Some(rest),
        forall|at: i64| #![trigger part_holds(out.alone, at)] #![trigger part_holds(out.both, at)] {
            let mine = from <= at && (left matches Some(end) ==> at < end);
            &&& part_holds(out.alone, at) == (mine && (right matches Some(right) ==> at < right.from))
            &&& part_holds(out.both, at) == (mine && right is Some && holds(right->0, at))
            // What neither has is left for a later version, and nothing else is.
            &&& mine ==> (part_holds(out.alone, at) || part_holds(out.both, at)) == !(out.rest matches Some(rest) && rest <= at)
        },
))]
pub(super) fn meet(from: i64, left: Option<i64>, right: Option<ValidTime>) -> Met {
    let whole = Met { alone: Some(ValidTime { from, to: left }), both: None, rest: None };
    let right = match right { Some(right) => right, None => return whole };
    if let Some(end) = left {
        if right.from >= end { return whole; }
    }
    let late = right.from > from;
    let (to, rest) = match (left, right.to) {
        (Some(end), Some(gone)) => if gone < end { (Some(gone), Some(gone)) } else { (Some(end), None) },
        (Some(end), None) => (Some(end), None),
        (None, gone) => (gone, gone),
    };
    Met {
        alone: if late { Some(ValidTime { from, to: Some(right.from) }) } else { None },
        both: Some(ValidTime { from: if late { right.from } else { from }, to }),
        rest,
    }
}
