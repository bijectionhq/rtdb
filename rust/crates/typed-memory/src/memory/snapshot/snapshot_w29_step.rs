//! What an opened snapshot or answer record holds beside its cuts: the inherited restores that its birth rests on, and the
//! positions, rows and postings that it may name.
//!
//! `verification/verus/w29_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `span`, a cap and its marker, undid the version `at`.
pub open spec fn undoes(span: (u64, u64), at: u64) -> bool { span.0 < at && at < span.1 }

/// `span` ends at `marker`, and a history cut at `cut` can lack what it undid.
pub open spec fn reported_by(span: (u64, u64), marker: u64, cut: u64) -> bool { span.1 == marker && span.0 <= cut }

pub open spec fn stands(spans: Seq<(u64, u64)>, cut: u64) -> bool {
    forall|i: int| 0 <= i < spans.len() ==> !undoes(#[trigger] spans[i], cut)
}

pub open spec fn known(spans: Seq<(u64, u64)>, marker: u64, cut: u64) -> bool {
    exists|i: int| 0 <= i < spans.len() && reported_by(#[trigger] spans[i], marker, cut)
}

pub open spec fn kept(position: u64, floor: u64) -> bool { floor <= position }

}

/// Whether the restore that a birth reports, if it reports one, is an inherited one that reaches its cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (reported matches Some(marker) ==> known(spans@, marker, cut)),
))]
pub(super) fn report_known(spans: &[(u64, u64)], reported: Option<u64>, cut: u64) -> bool {
    let Some(marker) = reported else { return true };
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= spans@.len(),
            reported == Some(marker),
            forall|j: int| 0 <= j < i ==> !reported_by(#[trigger] spans@[j], marker, cut),
        decreases spans@.len() - i,
    ))]
    while i < spans.len() {
        let (cap, end) = spans[i];
        if end == marker && cap <= cut {
            #[cfg(verus_keep_ghost)]
            proof! { assert(reported_by(spans@[i as int], marker, cut)); }
            return true;
        }
        i += 1;
    }
    false
}

/// Whether no inherited restore undid the cut that a birth continues from.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> stands(spans@, cut),
))]
pub(super) fn cut_stands(spans: &[(u64, u64)], cut: u64) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= spans@.len(),
            forall|j: int| 0 <= j < i ==> !undoes(#[trigger] spans@[j], cut),
        decreases spans@.len() - i,
    ))]
    while i < spans.len() {
        let (cap, end) = spans[i];
        if cap < cut && cut < end {
            #[cfg(verus_keep_ghost)]
            proof! { assert(undoes(spans@[i as int], cut)); }
            return false;
        }
        i += 1;
    }
    true
}

/// Whether nothing that a snapshot keeps names a version between its cut and the root of its parent, which it never held.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(answer_outside || receipt_outside || global_outside),
))]
pub(super) fn evidence_on_line(answer_outside: bool, receipt_outside: bool, global_outside: bool) -> bool {
    !answer_outside && !receipt_outside && !global_outside
}

/// Whether an answer record was read to its end, holds an answer and names no position outside the line.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> trailing == 0 && answers > 0 && !outside,
))]
pub(super) fn journal_admitted(trailing: usize, answers: usize, outside: bool) -> bool {
    trailing == 0 && answers != 0 && !outside
}

/// Whether a page with as many answers leaves a record. Its reader refuses an empty one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> answers > 0,
))]
pub(super) fn page_recorded(answers: usize) -> bool {
    answers != 0
}

/// Whether a position stays when the history below `floor` goes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> kept(position, floor),
))]
pub(super) fn position_kept(position: u64, floor: u64) -> bool {
    floor <= position
}

/// Whether the image of a put is of the row and the valid time that its event names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_key && same_valid,
))]
pub(super) fn image_fits(same_key: bool, same_valid: bool) -> bool {
    same_key && same_valid
}

/// Whether a section holds each posting that was stored for it. Postings that cancel leave fewer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> held == stored,
))]
pub(super) fn section_whole(held: usize, stored: usize) -> bool {
    held == stored
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_birth_rests_on_a_reported_restore_that_reaches_its_cut() {
        let spans = [(3, 6), (8, 12)];
        assert!(report_known(&[], None, 0));
        assert!(!report_known(&[], Some(6), 9));
        assert!(report_known(&spans, Some(6), 3));
        assert!(!report_known(&spans, Some(6), 2));
        assert!(!report_known(&spans, Some(12), 7));
        assert!(!report_known(&spans, Some(7), 12));
    }

    #[test]
    fn a_cut_stands_at_the_cap_and_the_marker_and_not_between() {
        let spans = [(3, 6), (8, 12)];
        for cut in 0..14 {
            assert_eq!(cut_stands(&spans, cut), !matches!(cut, 4 | 5 | 9..=11));
        }
    }

    #[test]
    fn an_answer_record_is_read_whole_and_is_never_empty() {
        assert!(journal_admitted(0, 1, false));
        assert!(!journal_admitted(1, 1, false));
        assert!(!journal_admitted(0, 0, false));
        assert!(!journal_admitted(0, 1, true));
    }
}
