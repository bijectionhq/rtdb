//! Pure physical-erasure decisions: puncture scope, erase plan, deadline judgement and incident classification
//! (Pass D §2, §3.4, §5.12, N24).

use rtdb_value::error::public;
use std::collections::BTreeSet;

use rtdb_value::timestamp::Timestamp;

use crate::evidence::Witness;

#[path = "physical_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod physical_step;
use physical_step as step;
pub use physical_step::needs_masking;

/// Non-empty puncture plan decided by [`crate::PunctureScope::decide`]; never `Keep` and never empty (Pass D §5.12, N24).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PuncturePlan {
    Pages(BTreeSet<u32>),
    Whole,
}

/// Pure deadline judgement for a physical erase pass on a keeper-witnessed bound (Pass D §3.4, N15).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeadlineVerdict {
    OnTime,
    Unjudged,
    Late { erase_by: Timestamp, witnessed: Timestamp },
}

/// Judges whether a puncture landing met `erase_by` using only a keeper-witnessed bound.
///
/// A landing is on time only when the keeper witness's upper bound is at or before `erase_by`;
/// missing witness is `Unjudged`, and a lower bound past `erase_by` is `Late`.
pub fn judge_deadline(erase_by: Timestamp, witness: Option<Witness>) -> DeadlineVerdict {
    let bounds = witness.map(|sample| (sample.lower.0, sample.upper.0));
    match step::landing(erase_by.0, bounds) {
        step::Finding::OnTime => DeadlineVerdict::OnTime,
        step::Finding::Unjudged => DeadlineVerdict::Unjudged,
        step::Finding::Late(by, lower) => DeadlineVerdict::Late { erase_by: Timestamp(by), witnessed: Timestamp(lower) },
    }
}

/// The anomaly code recorded for a physical-erasure incident.
pub const ERASURE_INCIDENT: rtdb_value::error::Code = public::ERASURE_INCIDENT.named("rtdb.multi/erasure-incident");

macro_rules! incidents {
    ($($kind:ident, $constant:ident, $metric:literal;)*) => {
        /// Pure incident classification derived from erase-pass and audit verdicts.
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        pub enum IncidentKind { $($kind),* }

        $(pub const $constant: &str = $metric;)*

        impl IncidentKind {
            pub const fn metric(self) -> &'static str {
                match self { $(Self::$kind => $constant),* }
            }
        }

        /// Metric and anomaly code for every registered physical-erasure incident.
        pub const METRICS: [(&str, rtdb_value::error::Code); incidents!(@count $($kind)*)] = [
            $((IncidentKind::$kind.metric(), ERASURE_INCIDENT)),*
        ];
    };
    (@count $($kind:ident)*) => { [$(stringify!($kind)),*].len() };
}

incidents! {
    PunctureLate, PUNCTURE_LATE_TOTAL, "rtdb_erasure_puncture_late_total";
    PunctureUnjudged, PUNCTURE_UNJUDGED_TOTAL, "rtdb_erasure_puncture_unjudged_total";
    ReachedPastDeadline, REACHED_PAST_DEADLINE_TOTAL, "rtdb_erasure_reached_past_deadline_total";
    LostPage, LOST_PAGE_TOTAL, "rtdb_erasure_lost_page_total";
    UnitsUnread, UNITS_UNREAD_TOTAL, "rtdb_erasure_units_unread_total";
    Unsealed, UNSEALED_TOTAL, "rtdb_erasure_unsealed_total";
    IssuerUnresolved, ISSUER_UNRESOLVED_TOTAL, "rtdb_erasure_issuer_unresolved_total";
    PassContended, PASS_CONTENDED_TOTAL, "rtdb_erasure_pass_contended_total";
    PassFailedNearDeadline, PASS_FAILED_NEAR_DEADLINE_TOTAL, "rtdb_erasure_pass_failed_near_deadline_total";
    DropUnreadableLate, DROP_UNREADABLE_LATE_TOTAL, "rtdb_erasure_drop_unreadable_late_total";
    SuspendedSegmentUnread, SUSPENDED_SEGMENT_UNREAD_TOTAL, "rtdb_erasure_suspended_segment_unread_total";
    FramesHeldLate, FRAMES_HELD_LATE_TOTAL, "rtdb_erasure_frames_held_late_total";
    DisposedUnread, DISPOSED_UNREAD_TOTAL, "rtdb_erasure_disposed_unread_total";
    OwedErase, OWED_ERASE_TOTAL, "rtdb_erasure_owed_erase_total";
    DisposalWaits, DISPOSAL_WAITS_TOTAL, "rtdb_erasure_disposal_waits_total";
    ImagesHeldLate, IMAGES_HELD_LATE_TOTAL, "rtdb_erasure_images_held_late_total";
    RecoveryPointLost, RECOVERY_POINT_LOST_TOTAL, "rtdb_erasure_recovery_point_lost_total";
    LostRegionHeld, LOST_REGION_HELD_TOTAL, "rtdb_erasure_lost_region_held_total";
    ObjectUnsettled, OBJECT_UNSETTLED_TOTAL, "rtdb_erasure_object_unsettled_total";
    UploadUnrooted, UPLOAD_UNROOTED_TOTAL, "rtdb_erasure_upload_unrooted_total";
    LedgerShort, LEDGER_SHORT_TOTAL, "rtdb_erasure_ledger_short_total";
    ClosedUnitsShort, CLOSED_UNITS_SHORT_TOTAL, "rtdb_erasure_closed_units_short_total";
    LedgerSilent, LEDGER_SILENT_TOTAL, "rtdb_erasure_ledger_silent_total";
    AuditFailed, AUDIT_FAILED_TOTAL, "rtdb_erasure_audit_failed_total";
    PostingsHeldLate, POSTINGS_HELD_LATE_TOTAL, "rtdb_erasure_postings_held_late_total";
    ReachedAfterPurge, REACHED_AFTER_PURGE_TOTAL, "rtdb_erasure_reached_after_purge_total";
    LostObjectNeeded, LOST_OBJECT_NEEDED_TOTAL, "rtdb_erasure_lost_object_needed_total";
    BirthRecordLost, BIRTH_RECORD_LOST_TOTAL, "rtdb_erasure_birth_record_lost_total";
}

pub fn classify_deadline_incident(verdict: DeadlineVerdict) -> Option<IncidentKind> {
    let finding = match verdict {
        DeadlineVerdict::OnTime => step::Finding::OnTime,
        DeadlineVerdict::Unjudged => step::Finding::Unjudged,
        DeadlineVerdict::Late { erase_by, witnessed } => step::Finding::Late(erase_by.0, witnessed.0),
    };
    step::incident(finding, IncidentKind::PunctureLate, IncidentKind::PunctureUnjudged)
}

/// The retirement deadline for a folded erase: `Timestamp::MIN` if its legal deadline has elapsed,
/// its open deadline if still due, or `None` when unknown.
pub fn retirement_deadline(deadline: rtdb_storage_encoding::coord::EraseBy) -> Option<Timestamp> {
    use rtdb_storage_encoding::coord::EraseBy;
    let folded = match deadline {
        EraseBy::Passed => step::FoldedDeadline::Passed,
        EraseBy::Due(time) => step::FoldedDeadline::Due(time.0),
        EraseBy::Unknown => step::FoldedDeadline::Unknown,
    };
    step::retirement_time(Timestamp::MIN.0, folded).map(Timestamp)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retirement_preserves_due_times_and_distinguishes_elapsed_from_unknown() {
        use rtdb_storage_encoding::coord::EraseBy;

        assert_eq!(retirement_deadline(EraseBy::Passed), Some(Timestamp::MIN));
        assert_eq!(retirement_deadline(EraseBy::Unknown), None);
        for time in [Timestamp::MIN, Timestamp(-1), Timestamp(0), Timestamp::MAX] {
            assert_eq!(retirement_deadline(EraseBy::Due(time)), Some(time));
        }
    }

    #[test]
    fn masking_requires_an_entry_strictly_beyond_any_existing_mark() {
        assert!(!needs_masking(None, None));
        assert!(!needs_masking(None, Some(0)));
        assert!(needs_masking(Some(0), None));
        assert!(!needs_masking(Some(0), Some(0)));
        assert!(!needs_masking(Some(1), Some(2)));
        assert!(needs_masking(Some(u64::MAX), Some(u64::MAX - 1)));
    }

    #[test]
    fn deadline_judgement_uses_only_witness_bounds() {
        assert_eq!(judge_deadline(Timestamp(100), None), DeadlineVerdict::Unjudged);
        assert_eq!(
            judge_deadline(Timestamp(100), Some(Witness { lower: Timestamp(80), upper: Timestamp(100) })),
            DeadlineVerdict::OnTime,
        );
        assert_eq!(
            judge_deadline(Timestamp(100), Some(Witness { lower: Timestamp(90), upper: Timestamp(105) })),
            DeadlineVerdict::Unjudged,
        );
        assert_eq!(
            judge_deadline(Timestamp(100), Some(Witness { lower: Timestamp(101), upper: Timestamp(110) })),
            DeadlineVerdict::Late { erase_by: Timestamp(100), witnessed: Timestamp(101) },
        );
    }

    #[test]
    fn only_a_witness_strictly_past_the_deadline_reports_a_late_incident() {
        let deadline = Timestamp(100);
        for (lower, upper, incident) in [
            (95, 100, None),
            (100, 105, Some(IncidentKind::PunctureUnjudged)),
            (101, 105, Some(IncidentKind::PunctureLate)),
        ] {
            let verdict = judge_deadline(deadline, Some(Witness { lower: Timestamp(lower), upper: Timestamp(upper) }));
            assert_eq!(classify_deadline_incident(verdict), incident);
        }
    }
}
