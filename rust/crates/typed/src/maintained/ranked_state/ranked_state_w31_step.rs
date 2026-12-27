//! Which evidence, order and scratch space a seed page may have, and when a sparse join has to read again.
//!
//! `verification/verus/w31_c02_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the evidence of a ranked page says of the leg that asked for it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PageEvidence {
    Fits,
    /// It is the page of another ranking.
    Foreign,
    /// A router chose the rows, so some can be absent.
    Routed,
    /// The index gives no evidence of its corpus.
    Unproved,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn vector_evidence_of(exact: Option<bool>, text: bool) -> PageEvidence {
    match exact {
        None => PageEvidence::Foreign,
        Some(exact) => if !exact {
            PageEvidence::Routed
        } else if text {
            PageEvidence::Foreign
        } else {
            PageEvidence::Fits
        },
    }
}

pub(super) open spec fn text_evidence_of(text: bool, routed: bool) -> PageEvidence {
    if !text {
        PageEvidence::Unproved
    } else if routed {
        PageEvidence::Foreign
    } else {
        PageEvidence::Fits
    }
}

/// A row stands behind the one before it. The first one has none before it.
pub(super) open spec fn in_order(follows: Option<bool>) -> bool {
    follows != Some(false)
}

}

/// `exact` says of a page that has vector evidence whether that proves every row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == vector_evidence_of(exact, text)))]
pub(super) fn vector_evidence(exact: Option<bool>, text: bool) -> PageEvidence {
    match exact {
        None => PageEvidence::Foreign,
        Some(false) => PageEvidence::Routed,
        Some(true) => if text { PageEvidence::Foreign } else { PageEvidence::Fits },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == text_evidence_of(text, routed)))]
pub(super) fn text_evidence(text: bool, routed: bool) -> PageEvidence {
    if !text {
        return PageEvidence::Unproved;
    }
    if routed { PageEvidence::Foreign } else { PageEvidence::Fits }
}

/// Whether a ranked row has the score that its page states, and its place behind the row before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_score && in_order(follows))))]
pub(super) fn seed_row_fits(same_score: bool, follows: Option<bool>) -> bool {
    match follows {
        Some(behind) => same_score && behind,
        None => same_score,
    }
}

/// Whether a partner row is new and stands behind the row before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (in_order(follows) && !repeated)))]
pub(super) fn partner_row_fits(follows: Option<bool>, repeated: bool) -> bool {
    match follows {
        Some(behind) => behind && !repeated,
        None => !repeated,
    }
}

/// The bytes that judging a partner row takes: those of the comparison key, or of the `widest` cell that a filter reads.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= key,
    widest matches Some(cell) ==> out >= cell && (out == key || out == cell),
    widest is None ==> out == key,
))]
pub(super) fn comparison_scratch(key: u64, widest: Option<u64>) -> u64 {
    match widest {
        Some(cell) => if cell > key { cell } else { key },
        None => key,
    }
}

/// Whether a change can reach the pairs that a sparse join read beyond the left rows that it keeps.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!covered && touches_left)))]
pub(super) fn reaches_past_left(covered: bool, touches_left: bool) -> bool {
    !covered && touches_left
}
