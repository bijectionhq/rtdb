//! Evidence required by a data reply after the caller has decoded its cuts.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (digest == 32 && recorded),
))]
pub(super) fn names_frame(digest: usize, recorded: bool) -> bool {
    recorded && digest == 32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> salt == Some(32),
))]
pub(super) fn decision_opens(salt: Option<usize>) -> bool {
    matches!(salt, Some(32))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> erasures > 0,
))]
pub(super) fn names_erasures(erasures: usize) -> bool {
    erasures != 0
}

/// One answer per query and either one work receipt per answer or no receipts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (answers == queries && version > 0 && digest == 32
        && (if report { work == answers } else { work == 0 })),
))]
pub(super) fn page_is_whole(
    queries: usize, answers: usize, version: u32, digest: usize, report: bool, work: usize,
) -> bool {
    answers == queries && version != 0 && digest == 32 && work == if report { queries } else { 0 }
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AnswerWork<T> {
    Unreported,
    Check(T, bool),
    Invalid,
}

/// A missing answer never qualifies for the Describe exemption from a plan receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unreported <==> described is Some && !report && work is None,
    out is Check <==> described is Some && report && work is Some,
    out matches AnswerWork::Check(receipt, plan) ==> work == Some(receipt) && described == Some(!plan),
    out is Invalid <==> described is None || (report != (work is Some)),
))]
pub(super) fn answer_work<T>(described: Option<bool>, report: bool, work: Option<T>) -> AnswerWork<T> {
    match (described, report, work) {
        (Some(_), false, None) => AnswerWork::Unreported,
        (Some(metadata), true, Some(receipt)) => AnswerWork::Check(receipt, !metadata),
        (None, _, _) | (Some(_), false, Some(_)) | (Some(_), true, None) => AnswerWork::Invalid,
    }
}

/// Both positions must be stated, including a cap at genesis.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (marker is Some && cap is Some && cap->0 < marker->0 && same_database && same_time),
))]
pub(super) fn spans_undone(marker: Option<u64>, cap: Option<u64>, same_database: bool, same_time: bool) -> bool {
    match (marker, cap) {
        (Some(at), Some(through)) => through < at && same_database && same_time,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> valid && expected != Some(false),
))]
pub(super) fn is_of_database(valid: bool, expected: Option<bool>) -> bool {
    valid && !matches!(expected, Some(false))
}

/// An inherited cut can lie on the inclusive boundary, never beyond it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (position is Some && (through is Some ==> position->0 <= through->0)),
))]
pub(super) fn within_inheritance(position: Option<u64>, through: Option<u64>) -> bool {
    match (position, through) {
        (Some(at), Some(end)) => at <= end,
        (Some(_), None) => true,
        (None, _) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((after || through) ==> enabled),
))]
pub(super) fn may_name_events(enabled: bool, after: bool, through: bool) -> bool {
    enabled || !(after || through)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (requested && through > 0 && !inherited && !certified),
))]
pub(super) fn needs_exact_seal(inherited: bool, requested: bool, certified: bool, through: u64) -> bool {
    !inherited && requested && !certified && through != 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_completed_reply_names_the_frame_and_the_whole_decision() {
        assert!(names_frame(32, true));
        assert!(!names_frame(31, true));
        assert!(!names_frame(32, false));
        assert!(decision_opens(Some(32)));
        assert!(!decision_opens(Some(31)));
        assert!(!decision_opens(None));
        assert!(!names_erasures(0));
    }

    #[test]
    fn a_page_cannot_zip_away_an_answer_or_a_receipt() {
        assert!(page_is_whole(2, 2, 1, 32, true, 2));
        assert!(page_is_whole(2, 2, 1, 32, false, 0));
        assert!(!page_is_whole(2, 1, 1, 32, true, 1));
        assert!(!page_is_whole(2, 2, 1, 32, true, 1));
        assert!(!page_is_whole(2, 2, 1, 32, false, 1));
        assert!(!page_is_whole(0, 0, 0, 32, false, 0));
    }

    #[test]
    fn a_missing_answer_cannot_be_described_or_unreported() {
        assert_eq!(answer_work(None, true, Some(7)), AnswerWork::Invalid);
        assert_eq!(answer_work::<u8>(None, false, None), AnswerWork::Invalid);
        for metadata in [false, true] {
            assert_eq!(answer_work(Some(metadata), true, Some(7)), AnswerWork::Check(7, !metadata));
            assert_eq!(answer_work(Some(metadata), false, Some(7)), AnswerWork::Invalid);
            assert_eq!(answer_work::<u8>(Some(metadata), true, None), AnswerWork::Invalid);
            assert_eq!(answer_work::<u8>(Some(metadata), false, None), AnswerWork::Unreported);
        }
    }

    #[test]
    fn undo_distinguishes_a_missing_cap_from_genesis() {
        assert!(spans_undone(Some(1), Some(0), true, true));
        assert!(!spans_undone(Some(1), None, true, true));
        assert!(!spans_undone(Some(1), Some(1), true, true));
        assert!(!spans_undone(Some(1), Some(0), false, true));
        assert!(!spans_undone(Some(1), Some(0), true, false));
        assert!(!is_of_database(true, Some(false)));
        assert!(!is_of_database(false, None));
    }

    #[test]
    fn event_positions_and_proof_exemptions_follow_the_open() {
        assert!(within_inheritance(Some(7), Some(7)));
        assert!(!within_inheritance(Some(8), Some(7)));
        assert!(!may_name_events(false, false, true));
        assert!(!may_name_events(false, true, false));
        assert!(needs_exact_seal(false, true, false, 1));
        assert!(!needs_exact_seal(false, true, false, 0));
        assert!(!needs_exact_seal(true, true, false, 1));
        assert!(!needs_exact_seal(false, true, true, 1));
    }
}
