//! Which basis, time, shape and continuation of a reply answer the read that was sent.
//!
//! `verification/verus/w40_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A speculative read is answered at the head that it names and never with evidence. Every other read names no such head.
pub(super) open spec fn based(speculative: bool, head: Option<u64>, evidence: bool, position: u64) -> bool {
    if speculative { head == Some(position) && !evidence } else { head is None }
}

/// The time that a cut carries. Genesis has none.
pub(super) open spec fn stamp(position: u64, time: i64) -> Option<i64> {
    if position == 0 { None } else { Some(time) }
}

/// Rows in the order of their keys say nothing of ranks.
pub(super) open spec fn unranked(resume: bool, meta: bool) -> bool { !resume && !meta }

}

/// Whether a reply stands on the basis that the read asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> based(speculative, head, evidence, position)))]
pub(super) fn is_based(speculative: bool, head: Option<u64>, evidence: bool, position: u64) -> bool {
    match head {
        Some(head) => speculative && !evidence && head == position,
        None => !speculative,
    }
}

/// Whether the order time of a page is not before the time of its cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (cut matches Some(cut) && !(order matches Some(order) && cut <= order)),
))]
pub(super) fn covers_cut(cut: Option<i64>, order: Option<i64>) -> bool {
    match cut {
        None => true,
        Some(cut) => match order { Some(order) => cut <= order, None => false },
    }
}

/// Whether a page answers each of the `asked` queries. An answer without a witness is never recorded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (asked == answered && (record ==> !unwitnessed))))]
pub(super) fn answers_each(record: bool, unwitnessed: bool, asked: usize, answered: usize) -> bool {
    asked == answered && !(record && unwitnessed)
}

/// Whether a section goes on at the cut of its page. `same` says that both name one cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same && told == stamp(position, time))))]
pub(super) fn goes_on_at(same: bool, position: u64, time: i64, told: Option<i64>) -> bool {
    same && match told {
        Some(told) => position != 0 && told == time,
        None => position == 0,
    }
}

/// Whether an answer may leave out its record because it stopped early: its rows are in the order of the primary key and go on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (resumes && ordered && !membership)))]
pub(super) fn may_stop(resumes: bool, membership: bool, ordered: bool) -> bool {
    resumes && !membership && ordered
}

/// Whether rows say nothing of ranks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> unranked(resume, meta)))]
pub(super) fn is_unranked(resume: bool, meta: bool) -> bool {
    !resume && !meta
}

/// Whether a fragment of rows goes on as its section does, and by no cursor of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (section && !rows && unranked(ranked, meta))))]
pub(super) fn is_fragment(section: bool, rows: bool, ranked: bool, meta: bool) -> bool {
    section && !rows && is_unranked(ranked, meta)
}

/// Whether the first commit in a range that was empty after `after` is one that a cut at `position` can know.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (first matches Some(at) && !(after < at <= position))))]
pub(super) fn is_occupied_within(first: Option<u64>, after: u64, position: u64) -> bool {
    match first {
        Some(at) => after < at && at <= position,
        None => true,
    }
}
