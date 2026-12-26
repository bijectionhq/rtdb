//! Exact BM25 frequencies for queries that fit in eight stack slots.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::score_step::increment;
#[cfg(verus_keep_ghost)]
use super::score_step::counted;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn selected(width: usize, operand: Option<usize>) -> Option<usize> {
    match operand {
        Some(i) => if i < width && i < 8 { Some(i) } else { None },
        None => None,
    }
}

pub open spec fn tallied(held: Seq<u32>, operand: Option<usize>) -> Seq<u32> {
    match operand {
        Some(term) => held.update(term as int, counted(held[term as int]) as u32),
        None => held,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if width <= 8 { width } else { 8usize }))]
pub(super) fn bounded_width(width: usize) -> usize {
    if width > 8 { 8 } else { width }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if terms <= 8 { Some(terms) } else { None }))]
pub(super) fn inline_width(terms: usize) -> Option<usize> {
    if terms == bounded_width(terms) { Some(terms) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures forall|i: int| 0 <= i < 8 ==> #[trigger] out@[i] == 0))]
pub(super) fn empty() -> [u32; 8] {
    [0u32; 8]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == selected(width, operand)))]
pub(super) fn slot(width: usize, operand: Option<usize>) -> Option<usize> {
    match operand {
        Some(i) => if i < bounded_width(width) { Some(i) } else { None },
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires i < 8,
    ensures out == counted(counts@[i as int]),
))]
#[allow(clippy::indexing_slicing, reason = "The selected slot is below eight.")]
pub(super) fn next_frequency(counts: &[u32; 8], i: usize) -> u32 {
    increment(counts[i])
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires i < 8,
    ensures final(counts)@ =~= tallied(old(counts)@, Some(i)),
))]
#[allow(clippy::indexing_slicing, reason = "The selected slot is below eight.")]
pub(super) fn count_at(counts: &mut [u32; 8], i: usize) {
    let next = next_frequency(counts, i);
    counts[i] = next;
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(counts)@ =~= tallied(old(counts)@, selected(width, operand)),
))]
pub(super) fn tally(counts: &mut [u32; 8], width: usize, operand: Option<usize>) {
    if let Some(i) = slot(width, operand) {
        count_at(counts, i);
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires width <= 8,
    ensures out@ == counts@.subrange(0, width as int),
))]
#[allow(clippy::indexing_slicing, reason = "inline_width admits only widths up to eight.")]
pub(super) fn frequencies(counts: &[u32; 8], width: usize) -> &[u32] {
    &counts[..width]
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_token_moves_only_its_active_slot_up_to_saturation() {
    let mut counts = empty();
    counts[1] = u32::MAX;
    let mut exact = vec![0, u32::MAX];
    for operand in [Some(0), None, Some(1), Some(0)] {
        tally(&mut counts, 2, operand);
        super::score_step::exact_count(&mut exact, operand);
        assert_eq!(frequencies(&counts, 2), exact.as_slice());
    }
    tally(&mut counts, 2, Some(2));
    assert_eq!(counts, [2, u32::MAX, 0, 0, 0, 0, 0, 0]);
}
