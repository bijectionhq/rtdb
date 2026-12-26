//! When two kinds are one. Verus ignores the equality that [`Kind`] derives, because a payload may be a list or a text, so
//! it is written here variant by variant. A new conflict has to be added, or this does not compile. Verus area
//! `error_codes`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{pervasive::{cloned, strictly_cloned}, prelude::*};

use crate::error::{ConflictKind, Kind, RouteRefusal};

#[cfg(verus_keep_ghost)]
verus! {

/// Both are one kind. The library's rule for the clone of a list or a text speaks of its items, so a payload of that
/// form is compared by them.
pub open spec fn one_kind(left: Kind, right: Kind) -> bool {
    match (left, right) {
        (Kind::Conflict(ConflictKind::Erased { unit: a }), Kind::Conflict(ConflictKind::Erased { unit: b })) => a@ == b@,
        (Kind::Route(RouteRefusal::Moved { pool: a, generation: m }), Kind::Route(RouteRefusal::Moved { pool: b, generation: n })) =>
            a@ == b@ && m == n,
        (Kind::Route(RouteRefusal::NotHere { redirect: Some(a) }), Kind::Route(RouteRefusal::NotHere { redirect: Some(b) })) =>
            a@ == b@,
        _ => left == right,
    }
}

pub proof fn a_clone_is_of_one_kind(kind: Kind, copy: Kind)
    requires strictly_cloned(kind, copy),
    ensures one_kind(kind, copy),
{
    if let Kind::Conflict(ours) = kind {
        if let Kind::Conflict(theirs) = copy {
            assert(strictly_cloned(ours, theirs));
            if let ConflictKind::Erased { unit: a } = ours {
                if let ConflictKind::Erased { unit: b } = theirs {
                    assert(strictly_cloned(a, b));
                    assert(a@ =~= b@);
                }
            }
            if let ConflictKind::StagedErased { released_bytes: a, .. } = ours {
                if let ConflictKind::StagedErased { released_bytes: b, .. } = theirs {
                    assert(strictly_cloned(a, b));
                    if let Some(x) = a { if let Some(y) = b { assert(cloned(x, y)); } }
                    assert(a == b);
                }
            }
        }
    }
    if let Kind::Route(ours) = kind {
        if let Kind::Route(theirs) = copy {
            assert(strictly_cloned(ours, theirs));
            if let RouteRefusal::NotHere { redirect: a } = ours {
                if let RouteRefusal::NotHere { redirect: b } = theirs {
                    assert(strictly_cloned(a, b));
                    if let Some(x) = a { if let Some(y) = b { assert(cloned(x, y)); } }
                }
            }
        }
    }
}

/// Kinds that are one with a third are one with each other.
pub proof fn one_kind_of_a_third(third: Kind, left: Kind, right: Kind)
    requires one_kind(third, left), one_kind(third, right),
    ensures one_kind(left, right),
{
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == one_kind(*left, *right)))]
pub(crate) fn same_kind(left: &Kind, right: &Kind) -> bool {
    match (left, right) {
        (Kind::Incorrect(a), Kind::Incorrect(b)) => *a == *b,
        (Kind::Unsupported(a), Kind::Unsupported(b)) => *a == *b,
        (Kind::NotFound(a), Kind::NotFound(b)) => *a == *b,
        (Kind::Forbidden(a), Kind::Forbidden(b)) => *a == *b,
        (Kind::Busy(a), Kind::Busy(b)) => *a == *b,
        (Kind::Unavailable(a), Kind::Unavailable(b)) => *a == *b,
        (Kind::Interrupted(a), Kind::Interrupted(b)) => *a == *b,
        (Kind::Fault(a), Kind::Fault(b)) => *a == *b,
        (Kind::Conflict(a), Kind::Conflict(b)) => same_conflict(a, b),
        (Kind::Route(a), Kind::Route(b)) => same_route(a, b),
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == one_kind(Kind::Conflict(*left), Kind::Conflict(*right))))]
fn same_conflict(left: &ConflictKind, right: &ConflictKind) -> bool {
    match left {
        ConflictKind::Conflict => matches!(right, ConflictKind::Conflict),
        ConflictKind::OptimisticConflict => matches!(right, ConflictKind::OptimisticConflict),
        ConflictKind::SerializationFailure => matches!(right, ConflictKind::SerializationFailure),
        ConflictKind::AssertFailed => matches!(right, ConflictKind::AssertFailed),
        ConflictKind::PreparedQueryOutOfDate => matches!(right, ConflictKind::PreparedQueryOutOfDate),
        ConflictKind::RankedContinuationStale => matches!(right, ConflictKind::RankedContinuationStale),
        ConflictKind::FusionImageConflict => matches!(right, ConflictKind::FusionImageConflict),
        ConflictKind::ReadExpired => matches!(right, ConflictKind::ReadExpired),
        ConflictKind::KeyConflict => matches!(right, ConflictKind::KeyConflict),
        ConflictKind::PublicationMoved { cause: a } => match right {
            ConflictKind::PublicationMoved { cause: b } => *a == *b,
            _ => false,
        },
        ConflictKind::PublicationAbandoned { position: a0, released_bytes: a1 } => match right {
            ConflictKind::PublicationAbandoned { position: b0, released_bytes: b1 } => *a0 == *b0 && *a1 == *b1,
            _ => false,
        },
        ConflictKind::StagedErased { position: a0, released_bytes: a1 } => match right {
            ConflictKind::StagedErased { position: b0, released_bytes: b1 } => *a0 == *b0 && *a1 == *b1,
            _ => false,
        },
        ConflictKind::StagedRestored { position: a0, cap: a1, released_bytes: a2 } => match right {
            ConflictKind::StagedRestored { position: b0, cap: b1, released_bytes: b2 } => *a0 == *b0 && *a1 == *b1 && *a2 == *b2,
            _ => false,
        },
        ConflictKind::RetryUnverifiable { position: a } => match right {
            ConflictKind::RetryUnverifiable { position: b } => *a == *b,
            _ => false,
        },
        ConflictKind::RetryBirthRebound => matches!(right, ConflictKind::RetryBirthRebound),
        ConflictKind::RetryHistoryLost => matches!(right, ConflictKind::RetryHistoryLost),
        ConflictKind::RetryAnotherPlace => matches!(right, ConflictKind::RetryAnotherPlace),
        ConflictKind::Suspended => matches!(right, ConflictKind::Suspended),
        ConflictKind::HeadMoved => matches!(right, ConflictKind::HeadMoved),
        ConflictKind::CutUndone => matches!(right, ConflictKind::CutUndone),
        ConflictKind::Fenced => matches!(right, ConflictKind::Fenced),
        ConflictKind::WriterEpochStale => matches!(right, ConflictKind::WriterEpochStale),
        ConflictKind::Quarantined => matches!(right, ConflictKind::Quarantined),
        ConflictKind::NameTaken => matches!(right, ConflictKind::NameTaken),
        ConflictKind::ForkReservationMissing => matches!(right, ConflictKind::ForkReservationMissing),
        ConflictKind::ForkAttachSelected => matches!(right, ConflictKind::ForkAttachSelected),
        ConflictKind::ForkDiscardSelected => matches!(right, ConflictKind::ForkDiscardSelected),
        ConflictKind::ForkIdSpent => matches!(right, ConflictKind::ForkIdSpent),
        ConflictKind::BirthEndedUnborn => matches!(right, ConflictKind::BirthEndedUnborn),
        ConflictKind::BirthPoolUncovered => matches!(right, ConflictKind::BirthPoolUncovered),
        ConflictKind::RestoreGivenUp => matches!(right, ConflictKind::RestoreGivenUp),
        ConflictKind::LedgerOvertaken => matches!(right, ConflictKind::LedgerOvertaken),
        ConflictKind::ClockRefused => matches!(right, ConflictKind::ClockRefused),
        ConflictKind::SuccessorMoved => matches!(right, ConflictKind::SuccessorMoved),
        ConflictKind::LossRefuted => matches!(right, ConflictKind::LossRefuted),
        ConflictKind::StandingState => matches!(right, ConflictKind::StandingState),
        ConflictKind::Erased { unit: a } => match right {
            ConflictKind::Erased { unit: b } => {
                let same = *a == *b;
                #[cfg(verus_keep_ghost)]
                proof! { if same { assert(a@ =~= b@); } }
                same
            }
            _ => false,
        },
        ConflictKind::GenerationBelowFloor => matches!(right, ConflictKind::GenerationBelowFloor),
        ConflictKind::UnitErasedSinceDecision => matches!(right, ConflictKind::UnitErasedSinceDecision),
        ConflictKind::EraseRetired => matches!(right, ConflictKind::EraseRetired),
        ConflictKind::Expired => matches!(right, ConflictKind::Expired),
        ConflictKind::RowAbsent => matches!(right, ConflictKind::RowAbsent),
        ConflictKind::Duplicate => matches!(right, ConflictKind::Duplicate),
        ConflictKind::CapacityExceeded => matches!(right, ConflictKind::CapacityExceeded),
        ConflictKind::ReservationStockExhausted(a) => match right {
            ConflictKind::ReservationStockExhausted(b) => *a == *b,
            _ => false,
        },
        ConflictKind::GenerationEnded => matches!(right, ConflictKind::GenerationEnded),
        ConflictKind::PoolNotEmpty => matches!(right, ConflictKind::PoolNotEmpty),
        ConflictKind::PoolClosed => matches!(right, ConflictKind::PoolClosed),
        ConflictKind::GrantRootRotationStale => matches!(right, ConflictKind::GrantRootRotationStale),
        ConflictKind::ShardLate => matches!(right, ConflictKind::ShardLate),
        ConflictKind::FenceValueChanged => matches!(right, ConflictKind::FenceValueChanged),
        ConflictKind::FencesUnconfirmed => matches!(right, ConflictKind::FencesUnconfirmed),
        ConflictKind::IncarnationChanged => matches!(right, ConflictKind::IncarnationChanged),
        ConflictKind::FenceLineageSuperseded => matches!(right, ConflictKind::FenceLineageSuperseded),
        ConflictKind::GlobalChanged => matches!(right, ConflictKind::GlobalChanged),
        ConflictKind::ReactionFiringNotPending => matches!(right, ConflictKind::ReactionFiringNotPending),
        ConflictKind::ReactionSourcesRetired => matches!(right, ConflictKind::ReactionSourcesRetired),
        ConflictKind::LayoutGenerationStale => matches!(right, ConflictKind::LayoutGenerationStale),
        ConflictKind::HoldGated => matches!(right, ConflictKind::HoldGated),
        ConflictKind::FenceRebuildConflict => matches!(right, ConflictKind::FenceRebuildConflict),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == one_kind(Kind::Route(*left), Kind::Route(*right))))]
fn same_route(left: &RouteRefusal, right: &RouteRefusal) -> bool {
    match (left, right) {
        (RouteRefusal::Moved { pool: a, generation: m }, RouteRefusal::Moved { pool: b, generation: n }) => *a == *b && *m == *n,
        (RouteRefusal::NotHere { redirect: a }, RouteRefusal::NotHere { redirect: b }) => match (a, b) {
            (Some(a), Some(b)) => *a == *b,
            (None, None) => true,
            _ => false,
        },
        (RouteRefusal::Gone, RouteRefusal::Gone)
        | (RouteRefusal::WriterClosing, RouteRefusal::WriterClosing)
        | (RouteRefusal::NoWriter, RouteRefusal::NoWriter)
        | (RouteRefusal::NotSeat, RouteRefusal::NotSeat) => true,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::same_kind;
    use crate::error::{ConflictKind, FaultKind, Kind, PublicationMoveCause, RouteRefusal};

    #[test]
    fn it_answers_as_the_derived_equality_does() {
        let erased = |unit: &[u8]| Kind::Conflict(ConflictKind::Erased { unit: unit.to_vec() });
        let moved = |pool: &str, generation| Kind::Route(RouteRefusal::Moved { pool: pool.to_owned(), generation });
        let here = |redirect: Option<&str>| Kind::Route(RouteRefusal::NotHere { redirect: redirect.map(str::to_owned) });
        let staged = |released_bytes| Kind::Conflict(ConflictKind::StagedErased { position: 1, released_bytes });
        let kinds = [
            erased(b"a"), erased(b"b"), erased(b""), moved("p", 1), moved("p", 2), moved("q", 1),
            here(None), here(Some("p")), here(Some("q")), staged(None), staged(Some(0)), staged(Some(1)),
            Kind::Conflict(ConflictKind::PublicationMoved { cause: PublicationMoveCause::Root }),
            Kind::Conflict(ConflictKind::PublicationMoved { cause: PublicationMoveCause::Lease }),
            Kind::Conflict(ConflictKind::Expired), Kind::Conflict(ConflictKind::Suspended),
            Kind::Route(RouteRefusal::Gone), Kind::Route(RouteRefusal::NoWriter),
            Kind::Fault(FaultKind::Internal), Kind::Fault(FaultKind::KeyLost),
        ];
        for left in &kinds {
            for right in &kinds { assert_eq!(same_kind(left, right), left == right, "{left:?} {right:?}"); }
        }
    }
}
