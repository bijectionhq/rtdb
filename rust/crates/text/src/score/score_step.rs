//! BM25 term admission and frequency accumulation. Weights travel as their exact bit patterns.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: text_scoring
pub open spec fn counted(previous: u32) -> nat {
    if previous < u32::MAX { previous as nat + 1 } else { previous as nat }
}

// lean-link: text_scoring = RTDB.Query.TextScoring.initial
pub open spec fn weighted(scores: bool, bits: u64) -> u64 {
    if scores { bits } else { 0 }
}

// lean-link: text_scoring = RTDB.Query.TextScoring.expanded
pub open spec fn known_or(found: Option<u64>, absent: u64) -> u64 {
    match found { None => absent, Some(bits) => bits }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if scores { Some(frequency) } else { None },
))]
pub(crate) fn posting_frequency(scores: bool, frequency: i128) -> Option<i128> {
    if scores { Some(frequency) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == weighted(scores, absent),
))]
pub(crate) fn initial_weight(scores: bool, absent: u64) -> u64 {
    if scores { absent } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match operand {
        Some((index, true)) => Some(index),
        Some((_, false)) | None => None,
    },
))]
pub(crate) fn scored_operand(operand: Option<(usize, bool)>) -> Option<usize> {
    match operand {
        Some((index, scores)) => if scores { Some(index) } else { None },
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == known_or(found, absent),
))]
pub(crate) fn expanded_weight(found: Option<u64>, absent: u64) -> u64 {
    match found { Some(bits) => bits, None => absent }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == counted(previous),
))]
// lean-link: text_scoring = RTDB.Query.TextScoring.occurrences
pub(crate) fn increment(previous: u32) -> u32 {
    if previous == u32::MAX { previous } else { previous + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if scores { Some(1u32) } else { None },
))]
// lean-link: text_scoring = RTDB.Query.TextScoring.firstMatch
pub(crate) fn first_match(scores: bool) -> Option<u32> {
    if scores { Some(1) } else { None }
}

/// One token changes only its own slot. A token outside the query changes none.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires operand matches Some(index) ==> index < old(frequencies)@.len(),
    ensures final(frequencies)@ =~= match operand {
        Some(index) => old(frequencies)@.update(index as int, counted(old(frequencies)@[index as int]) as u32),
        None => old(frequencies)@,
    },
))]
pub(crate) fn exact_count(frequencies: &mut Vec<u32>, operand: Option<usize>) {
    if let Some(index) = operand {
        let previous = frequencies[index];
        frequencies[index] = increment(previous);
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@.len() == terms,
        forall|i: int| 0 <= i < terms ==> #[trigger] out@[i] == 0,
))]
pub(crate) fn empty_counts(terms: usize) -> Vec<u32> {
    vec![0u32; terms]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> patterns,
    out matches Some(value) ==> value == empty,
))]
pub(super) fn expansion_table<T>(patterns: bool, empty: T) -> Option<T> {
    if patterns { Some(empty) } else { None }
}
