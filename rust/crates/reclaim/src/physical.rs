//! Pure physical-erasure decisions: puncture scope, erase plan, deadline judgement, audit verdict, and
//! incident classification (Pass D §2, §3.4, §5.12, N24).

use std::collections::BTreeSet;

use rtdb_blob::key::ObjectKey;
use rtdb_value::timestamp::Timestamp;

use crate::evidence::Witness;

/// Non-empty puncture plan decided by [`PunctureScope::decide`]; never `Keep` and never empty (Pass D §5.12, N24).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PuncturePlan {
    Pages(BTreeSet<u32>),
    Whole,
}

/// Scope of databases whose files an erase pass may puncture (Pass D §3.4 step 4).
///
/// Objects reached by any database outside the erase's subtree keep successors and are never punctured.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PunctureScope {
    pub outside_reached: BTreeSet<ObjectKey>,
}

impl PunctureScope {
    pub fn may_puncture(&self, object: &ObjectKey) -> bool {
        !self.outside_reached.contains(object)
    }

    /// Decides whether `object` may be punctured, returning `None` if reached outside scope or if no
    /// pages are selected (never `Keep`, never empty).
    pub fn decide(&self, object: &ObjectKey, pages: BTreeSet<u32>, whole_object: bool) -> Option<PuncturePlan> {
        if !self.may_puncture(object) {
            return None;
        }
        if whole_object {
            return Some(PuncturePlan::Whole);
        }
        if pages.is_empty() {
            return None;
        }
        Some(PuncturePlan::Pages(pages))
    }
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
    let Some(witness) = witness else {
        return DeadlineVerdict::Unjudged;
    };
    if witness.lower > erase_by {
        DeadlineVerdict::Late { erase_by, witnessed: witness.lower }
    } else if witness.upper <= erase_by {
        DeadlineVerdict::OnTime
    } else {
        DeadlineVerdict::Unjudged
    }
}

/// Pure audit verdict for one physical erase entry (Pass D §2, §3.4).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AuditVerdict {
    Clean,
    Unpunctured { object: ObjectKey },
}

/// The anomaly code recorded for a physical-erasure incident.
pub const ERASURE_INCIDENT: rtdb_value::error::Code = rtdb_value::error::Code::new(
    "rtdb.multi/erasure-incident", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::ErasureIncident),
);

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
    CensusKeyErased, CENSUS_KEY_ERASED_TOTAL, "rtdb_erasure_census_key_erased_total";
    LostRegionHeld, LOST_REGION_HELD_TOTAL, "rtdb_erasure_lost_region_held_total";
    LedgerShort, LEDGER_SHORT_TOTAL, "rtdb_erasure_ledger_short_total";
    ReachedAfterPurge, REACHED_AFTER_PURGE_TOTAL, "rtdb_erasure_reached_after_purge_total";
}

pub fn classify_deadline_incident(verdict: DeadlineVerdict) -> Option<IncidentKind> {
    match verdict {
        DeadlineVerdict::OnTime => None,
        DeadlineVerdict::Unjudged => Some(IncidentKind::PunctureUnjudged),
        DeadlineVerdict::Late { .. } => Some(IncidentKind::PunctureLate),
    }
}

/// Whether a newer erase ledger entry exists above a database's current masking mark.
pub fn needs_masking(newest_entry: Option<u64>, masked_through: Option<u64>) -> bool {
    newest_entry > masked_through
}

/// The open legal deadline for an erase whose deadline has not elapsed yet.
pub fn open_deadline(deadline: rtdb_value::coord::EraseBy) -> Option<Timestamp> {
    match deadline {
        rtdb_value::coord::EraseBy::Due(deadline) => Some(deadline),
        rtdb_value::coord::EraseBy::Passed | rtdb_value::coord::EraseBy::Unknown => None,
    }
}

/// The retirement deadline for a folded erase: `Timestamp::MIN` if its legal deadline has elapsed,
/// its open deadline if still due, or `None` when unknown.
pub fn retirement_deadline(deadline: rtdb_value::coord::EraseBy) -> Option<Timestamp> {
    use rtdb_value::coord::EraseBy;
    match deadline {
        EraseBy::Passed => Some(Timestamp::MIN),
        EraseBy::Due(deadline) => Some(deadline),
        EraseBy::Unknown => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(s: &str) -> ObjectKey {
        ObjectKey::new(s).unwrap()
    }

    #[test]
    fn puncture_scope_never_punctures_outside_reached_or_empty_pages() {
        let scope = PunctureScope {
            outside_reached: BTreeSet::from([key("shared")]),
        };
        assert_eq!(scope.decide(&key("shared"), BTreeSet::from([0]), false), None);
        assert_eq!(scope.decide(&key("shared"), BTreeSet::new(), true), None);
        assert_eq!(scope.decide(&key("owned"), BTreeSet::new(), false), None);
        assert_eq!(
            scope.decide(&key("owned"), BTreeSet::from([1, 3]), false),
            Some(PuncturePlan::Pages(BTreeSet::from([1, 3]))),
        );
        assert_eq!(scope.decide(&key("owned"), BTreeSet::new(), true), Some(PuncturePlan::Whole));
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
