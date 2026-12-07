//! Pure physical-erasure decisions: puncture scope, erase plan, deadline judgement, audit verdict, and
//! incident classification (Pass D §2, §3.4, §5.12, N24).

use std::collections::BTreeSet;

use rtdb_blob::key::ObjectKey;
use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

use crate::evidence::Witness;

/// Non-empty puncture plan decided by [`PunctureScope::decide`]; never `Keep` and never empty (Pass D §5.12, N24).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PuncturePlan {
    Pages(BTreeSet<u32>),
    Whole,
}

/// Scope of databases whose files an erase pass may puncture (Pass D §3.4 step 4).
///
/// Objects reached by any database outside `in_scope` keep successors and are never punctured.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PunctureScope {
    pub in_scope: BTreeSet<Uuid>,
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
    UnresolvedPredicate { position: u64 },
    MissingSuccessor { object: ObjectKey },
    Unpunctured { object: ObjectKey },
    MissingDerivedPuncture { object: ObjectKey },
}

/// Pure incident classification derived from erase-pass and audit verdicts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IncidentKind {
    PunctureLate,
    PunctureUnjudged,
    ReachedPastDeadline,
    LostPage,
    Unsealed,
    IssuerUnresolved,
    DisposalUnresolved,
    PassContended,
    PassFailedNearDeadline,
    PredicateSpent,
    DropUnreadableLate,
    SuspendedSegmentUnread,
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
pub fn open_deadline(deadline: rtdb_budget::kernel::EraseBy) -> Option<Timestamp> {
    match deadline {
        rtdb_budget::kernel::EraseBy::Due(deadline) => Some(deadline),
        rtdb_budget::kernel::EraseBy::Passed | rtdb_budget::kernel::EraseBy::Unknown => None,
    }
}

/// The retirement deadline for a folded erase: `Timestamp::MIN` if its legal deadline has elapsed,
/// its open deadline if still due, or `None` when unknown.
pub fn retirement_deadline(deadline: rtdb_budget::kernel::EraseBy) -> Option<Timestamp> {
    use rtdb_budget::kernel::EraseBy;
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
            in_scope: BTreeSet::from([Uuid::from_u128(1)]),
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
}
