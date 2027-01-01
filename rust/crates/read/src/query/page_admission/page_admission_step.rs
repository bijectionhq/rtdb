//! What the evidence of a page must say before the page is admitted.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// `(examined, beyond)`, where a leg without a report has examined nothing.
pub open spec fn examined_by(report: Option<(u64, u64)>) -> (u64, u64) {
    match report { Some(counts) => counts, None => (0u64, 0u64) }
}

/// What a page holds once it takes `size` more pairs. A page that ended inside a probe takes none.
pub open spec fn grown(ended: bool, pairs: int, size: int, limit: int) -> Option<int> {
    if !ended && pairs + size <= limit { Some(pairs + size) } else { None }
}
}

/// Whether a fusion joins at least two legs, no more than `most`, and has one report slot for each.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 2 <= legs <= most && reports == legs))]
pub(super) fn fused_width(legs: usize, reports: usize, most: usize) -> bool {
    legs >= 2 && legs <= most && reports == legs
}

/// Whether some leg ranked the hit.
#[allow(clippy::indexing_slicing, reason = "The loop condition bounds the index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> exists|i: int| 0 <= i < ranks@.len() && (#[trigger] ranks@[i]) is Some,
))]
pub(super) fn any_ranked(ranks: &[Option<u32>]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= ranks@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] ranks@[i]) is None,
        decreases ranks@.len() - at,
    ))]
    while at < ranks.len() {
        if ranks[at].is_some() { return true; }
        at += 1;
    }
    false
}

/// Whether a hit is a new version with a usable score and one rank slot for each leg.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> scored && fresh && ranked && slots == legs,
))]
pub(super) fn hit_shape(scored: bool, fresh: bool, ranked: bool, slots: usize, legs: usize) -> bool {
    scored && fresh && ranked && slots == legs
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == examined_by(report)))]
pub(super) fn population(report: Option<(u64, u64)>) -> (u64, u64) {
    match report {
        Some(counts) => counts,
        None => (0, 0),
    }
}

/// A leg ranks only rows of its own table, gives each rank once, and ranks inside its window.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_table && unused && in_reach))]
pub(super) fn rank_admitted(same_table: bool, unused: bool, in_reach: bool) -> bool {
    same_table && unused && in_reach
}

/// A vector leg owes a report that answers it, and a text leg has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> match report_answers { None => !vector, Some(answers) => vector && answers },
))]
pub(super) fn leg_answered(vector: bool, report_answers: Option<bool>) -> bool {
    match report_answers {
        None => !vector,
        Some(answers) => vector && answers,
    }
}

/// Whether a leg is admitted without a look at the origin of the row. `None` asks for the origin.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(true) <==> !ranked,
        out == Some(false) <==> ranked && !weighted,
        out is None <==> ranked && weighted,
))]
pub(super) fn leg_settled(ranked: bool, weighted: bool) -> Option<bool> {
    if !ranked {
        Some(true)
    } else if !weighted {
        Some(false)
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> probes as int <= most as int))]
pub(super) fn probes_fit(probes: usize, most: u32) -> bool {
    probes <= most as usize
}

/// Only an outer page boundary can advance the left admission cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match cursor {
        Some((skip, pending, left)) => out == if skip == 0 && !pending { left } else { None },
        None => out is None,
    },
))]
pub(super) fn boundary_step<T>(cursor: Option<(u32, bool, Option<T>)>) -> Option<T> {
    match cursor {
        Some((0, false, left)) => left,
        _ => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn skips_and_pending_probes_repeat_the_start_position() {
    assert_eq!(boundary_step(Some((0, false, Some(7)))), Some(7));
    assert_eq!(boundary_step(Some((1, false, Some(7)))), None);
    assert_eq!(boundary_step(Some((0, true, Some(7)))), None);
}

/// The pairs of a page with those of its next probe, if the page can still take them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(count) => grown(ended, pairs as int, size as int, limit as int) == Some(count as int),
        None => grown(ended, pairs as int, size as int, limit as int) is None,
    },
))]
pub(super) fn joined_pairs(ended: bool, pairs: usize, size: usize, limit: u32) -> Option<usize> {
    let limit = limit as usize;
    if ended || pairs > limit || size > limit - pairs { None } else { Some(pairs + size) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> finite && from_zero))]
pub(super) fn radius_admitted(finite: bool, from_zero: bool) -> bool {
    finite && from_zero
}

/// A nearest join never resumes its left page, and each cursor is clean of a right read. `next` is `(clean, names a left hit)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !left_resumes && after_clean != Some(false) && (next is Some ==> next->0 == (true, true)),
))]
pub(super) fn nearest_continues(left_resumes: bool, after_clean: Option<bool>, next: Option<(bool, bool)>) -> bool {
    let from = match after_clean { None => true, Some(clean) => clean };
    let to = match next { None => true, Some((clean, left)) => clean && left };
    !left_resumes && from && to
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> rows <= limit && !cursor_beyond))]
pub(super) fn page_fits(rows: usize, limit: usize, cursor_beyond: bool) -> bool {
    rows <= limit && !cursor_beyond
}

/// Whether a group has one value for each grouping column and one for each measure.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> key == width && held == measures))]
pub(super) fn group_shape(key: usize, held: usize, width: usize, measures: usize) -> bool {
    key == width && held == measures
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match rows {
        Some(n) => if 0 < n <= max && probes <= n { Some(n) } else { None },
        None => None,
    },
))]
pub(super) fn probe_header(rows: Option<u32>, max: u32, probes: usize) -> Option<u32> {
    match rows {
        Some(n) if n != 0 && n <= max && probes_fit(probes, n) => Some(n),
        Some(_) | None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some((total, nonempty)) => grown(pending, pairs as int, size as int, limit as int) == Some(total as int)
            && nonempty == (size != 0),
        None => grown(pending, pairs as int, size as int, limit as int) is None,
    },
))]
pub(super) fn probe_total(pending: bool, pairs: usize, size: usize, limit: u32) -> Option<(usize, bool)> {
    match joined_pairs(pending, pairs, size, limit) {
        Some(total) => Some((total, size > 0)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (mergeable && scalar != Some(false)),
))]
pub(super) fn fragment_visible(mergeable: bool, scalar: Option<bool>) -> bool {
    mergeable && scalar.unwrap_or(true)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (header && 2 <= legs <= max && reports == legs && weights),
))]
pub(super) fn fusion_ready(header: bool, legs: usize, reports: usize, max: usize, weights: bool) -> bool {
    header && fused_width(legs, reports, max) && weights
}
