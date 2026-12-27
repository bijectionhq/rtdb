//! Interpret an unsigned refusal for the exchange it answers. No projection is a receipt.

use rtdb_wire::error::v1::{Error, ErrorKind};

use crate::data::v1::{self as data_wire, Refusal, refusal::{Effect, Reason}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;

/// An unsigned writer judgment after a receipt lookup. Ingress, pending appends and
/// reasons added without a writer guarantee leave the key open.
pub fn judged_by_writer(reply: &Refusal) -> bool {
    let at_head = match &reply.reason {
        Some(Reason::Fenced(fenced)) => fenced.fence.is_some(),
        Some(Reason::InvalidRequest(request)) => step::final_request(
            request.unread.is_some(),
            request.remedy.as_ref().map(|remedy| remedy.repeat),
            data_wire::refusal::remedy::Repeat::WithOtherValues as i32,
        ),
        Some(
            // The key, or the publication it names.
            Reason::KeyConflict(_) | Reason::RetryBirthRebound(_) | Reason::PublicationMoved(_)
            | Reason::PublicationWrongDatabase(_) | Reason::PublicationAbandoned(_) | Reason::StagedErased(_)
            | Reason::StagedRestored(_)
            // The request against the head.
            | Reason::AssertFailed(_) | Reason::EpochMismatch(_) | Reason::GlobalChanged(_) | Reason::HeadMoved(_)
            | Reason::ScopedEvidenceMoved(_) | Reason::Duplicate(_) | Reason::CounterBound(_) | Reason::CounterType(_)
            | Reason::CapacityExceeded(_) | Reason::RowAbsent(_) | Reason::Expired(_) | Reason::Erased(_)
            | Reason::NotAfterPredecessor(_) | Reason::OutOfWindow(_) | Reason::OutsideWindow(_) | Reason::LeadsTooFar(_)
            | Reason::BasisAfterPredecessor(_) | Reason::BasisRetired(_) | Reason::BackupErased(_) | Reason::LogRegressed(_)
            | Reason::HistoryTruncated(_) | Reason::Undone(_) | Reason::CutRetired(_) | Reason::CertificateRequired(_)
            | Reason::BindingClosed(_) | Reason::BindingConflict(_) | Reason::BindingProposalExpired(_)
            | Reason::GenerationBelowFloor(_) | Reason::LayoutGenerationStale(_) | Reason::UnitErasedSinceDecision(_)
            | Reason::EraseRetired(_) | Reason::PinConflict(_)
            // The request against the schema.
            | Reason::UnknownTable(_) | Reason::NotErasable(_) | Reason::InvalidPredicate(_) | Reason::RowPageUnbounded(_) | Reason::InvalidMutation(_)
            | Reason::InvalidReadWitness(_) | Reason::IncompatibleDefinition(_)
            | Reason::ZeroVector(_) | Reason::HoldUnfound(_) | Reason::NothingLost(_)
            | Reason::Unindexed(_) | Reason::IndexBuilding(_) | Reason::StageHeld(_) | Reason::KeyColumnChanged(_)
            | Reason::UnitIdTooShort(_) | Reason::Unsupported(_) | Reason::LimitExceeded(_) | Reason::AppendEnvelopeExceeded(_)
            | Reason::ConstraintAboveWriter(_) | Reason::ClientAdmissionTagInvalid(_) | Reason::ClientAdmissionTagTooLarge(_)
            // The state of the database.
            | Reason::NotSeat(_) | Reason::Withdrawn(_) | Reason::Suspended(_) | Reason::Terminal(_) | Reason::Overloaded(_)
            | Reason::Busy(_) | Reason::SpanBusy(_) | Reason::StagingExhausted(_) | Reason::ErasureBehind(_)
            | Reason::EraseStagingHeld(_) | Reason::ErasureFenced(_) | Reason::ClockExhausted(_) | Reason::EpochExhausted(_)
            // Tenure fences, reactions and founders.
            | Reason::FencesUnconfirmed(_) | Reason::FencesUnenrolled(_) | Reason::IncarnationChanged(_)
            | Reason::FenceLineageSuperseded(_) | Reason::FenceEnrolledCellMove(_) | Reason::NoStableActor(_)
            | Reason::ConfigurationDrift(_) | Reason::ReactionAuthorityRevoked(_) | Reason::ReactionSourcesRetired(_)
            | Reason::ReactionFiringNotPending(_) | Reason::HistoryLost(_) | Reason::FounderUndeclared(_) | Reason::FounderAuthorityIntegrity(_)
            | Reason::NotAFounder(_)
            // The writer decided, and its own record of the decision was refused before any append.
            | Reason::UnrecordableDecision(_),
        ) => true,
        _ => false,
    };
    step::judged(at_head, reply.recorded_cut.is_some(), reply.appended_nothing, reply.effect == Effect::NotApplied as i32)
}

/// A fact known by the caller, independent of the refusal itself.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Exchange {
    /// This was the sole send under the key.
    OnlySend,
    /// An attempt to create a database. The caller must reconcile any earlier birth separately.
    Create,
    /// The caller already holds the feed grant. The remaining stream only reads.
    GrantedFeed,
}

impl Exchange {
    /// A definite refusal of this exchange alone. Never forward the projection as wire
    /// evidence or use it to settle another attempt. The original effect stays intact.
    pub fn projection(self, reply: &Refusal) -> Option<Refusal> {
        let reason = reply.reason.as_ref()?;
        let relative = matches!(reason, Reason::RetryUnverifiable(_) | Reason::KeyExpired(_) |
            Reason::RetryHistoryLost(_) | Reason::RetryAnotherPlace(_));
        let covered = match self {
            Self::OnlySend => reply.appended_nothing,
            Self::Create => matches!(reason, Reason::Unauthorized(_) | Reason::Forbidden(_) | Reason::PoolClosed(_)),
            Self::GrantedFeed => true,
        };
        if !step::project(covered, relative, reply.recorded_cut.is_some(), reply.effect == Effect::MayHaveApplied as i32) {
            return None;
        }
        Some(Refusal { effect: Effect::NotApplied.into(), appended_nothing: false, ..reply.clone() })
    }
}

/// These observations survive an open order effect. A missing reservation
/// describes the lookup alone and never certifies that a fork ended.
pub fn reports_fork_state(reason: &Reason) -> bool {
    matches!(reason, Reason::ForkIdSpent(_) | Reason::ForkDiscardSelected(_) | Reason::ForkReservationMissing(_))
}

/// The same fork observations in an RTDB metadata error.
pub fn error_reports_fork_state(error: &Error) -> bool {
    matches!(ErrorKind::try_from(error.kind), Ok(ErrorKind::ConflictForkIdSpent |
        ErrorKind::ConflictForkDiscardSelected | ErrorKind::ConflictForkReservationMissing))
}

/// The request has lost its receipt, its history, or its anchor.
pub fn key_is_closed(error: &Error) -> bool {
    matches!(ErrorKind::try_from(error.kind), Ok(ErrorKind::NotFoundKeyExpired |
        ErrorKind::ConflictRetryHistoryLost | ErrorKind::ConflictRetryAnotherPlace))
}

#[cfg(test)]
mod tests {
    use super::{Effect, Exchange, Reason, Refusal, data_wire, judged_by_writer};

    #[test]
    fn only_the_writers_judgement_orders_nothing() {
        use data_wire::{Empty, refusal::{Effect, Fenced, Reason}};

        let says = |reason, effect: Effect| judged_by_writer(&data_wire::Refusal {
            reason: Some(reason), effect: effect.into(), ..Default::default()
        });
        assert!(says(Reason::KeyConflict(Empty {}), Effect::NotApplied));
        assert!(!says(Reason::KeyConflict(Empty {}), Effect::MayHaveApplied));
        assert!(says(Reason::UnrecordableDecision(Empty {}), Effect::NotApplied));
        assert!(says(Reason::Fenced(Fenced { fence: Some(Default::default()), ..Default::default() }), Effect::NotApplied));
        for open in [
            Reason::Fenced(Fenced::default()), Reason::NotWriter(Empty {}), Reason::Unavailable(Empty {}), Reason::Internal(Empty {}),
            Reason::Unauthorized(Default::default()), Reason::KeyExpired(Empty {}), Reason::RetryHistoryLost(Empty {}),
            Reason::RetryAnotherPlace(Empty {}),
            Reason::GenerationEnded(Empty {}), Reason::Cancelled(Empty {}),
        ] {
            assert!(!says(open.clone(), Effect::NotApplied), "{open:?}");
        }
    }

    #[test]
    fn a_request_that_can_succeed_later_keeps_its_key_whatever_its_cause() {
        use data_wire::refusal::{Effect, InvalidRequest, Reason, Remedy, remedy::{Cause, Repeat}};

        let refused = |cause: i32, repeat: Repeat| data_wire::Refusal {
            effect: Effect::NotApplied.into(),
            reason: Some(Reason::InvalidRequest(InvalidRequest {
                remedy: Some(Remedy { cause, repeat: repeat.into(), ..Default::default() }), ..Default::default()
            })),
            ..Default::default()
        };
        let mut unread = refused(Cause::Unspecified.into(), Repeat::WithOtherValues);
        let Some(Reason::InvalidRequest(request)) = &mut unread.reason else { unreachable!() };
        request.unread = Some(data_wire::refusal::UnreadField { message: "rtdb.data.v1.SubmitRequest".into(), number: 2047 });
        request.remedy = None;
        assert!(!judged_by_writer(&unread));
        assert!(!judged_by_writer(&refused(Cause::CutPastHead.into(), Repeat::AsItIs)));
        assert!(judged_by_writer(&refused(Cause::RestorePastHead.into(), Repeat::WithOtherValues)));
        assert!(!judged_by_writer(&refused(1_000, Repeat::AsItIs)), "An unknown cause closes no key either");
        assert!(!judged_by_writer(&refused(Cause::KeyFromFuture.into(), Repeat::AsItIs)));
        for repeat in [Repeat::Unspecified.into(), 1_000] {
            let mut open = refused(1_000, Repeat::AsItIs);
            let Some(Reason::InvalidRequest(request)) = &mut open.reason else { unreachable!() };
            request.remedy.as_mut().unwrap().repeat = repeat;
            assert!(!judged_by_writer(&open), "Only a repeat that is refused each time closes the key");
        }
    }

    #[test]
    fn metadata_distinguishes_fork_observations_from_closed_keys() {
        use super::{Error, ErrorKind, error_reports_fork_state, key_is_closed};

        for (kind, fork, key) in [
            (ErrorKind::ConflictForkIdSpent as i32, true, false),
            (ErrorKind::ConflictForkDiscardSelected as i32, true, false),
            (ErrorKind::ConflictForkReservationMissing as i32, true, false),
            (ErrorKind::NotFoundKeyExpired as i32, false, true),
            (ErrorKind::ConflictRetryHistoryLost as i32, false, true),
            (ErrorKind::ConflictRetryAnotherPlace as i32, false, true),
            (-1, false, false),
        ] {
            let error = Error { kind, ..Default::default() };
            assert_eq!(error_reports_fork_state(&error), fork);
            assert_eq!(key_is_closed(&error), key);
        }
    }

    #[test]
    fn projections_are_scoped_and_do_not_change_evidence() {
        let mut reply = Refusal {
            reason: Some(Reason::Unauthorized(Default::default())),
            effect: Effect::MayHaveApplied.into(), ..Default::default()
        };
        assert!(Exchange::OnlySend.projection(&reply).is_none());
        assert!(Exchange::Create.projection(&reply).is_some());
        assert!(Exchange::GrantedFeed.projection(&reply).is_some());
        reply.appended_nothing = true;
        let projected = Exchange::OnlySend.projection(&reply).unwrap();
        assert_eq!(projected.effect, Effect::NotApplied as i32);
        assert!(!projected.appended_nothing);
        assert!(!judged_by_writer(&projected));
        assert!(reply.appended_nothing);
        assert_eq!(reply.effect, Effect::MayHaveApplied as i32);
        reply.reason = Some(Reason::Unavailable(Default::default()));
        assert!(Exchange::Create.projection(&reply).is_none());
        for exchange in [Exchange::OnlySend, Exchange::Create, Exchange::GrantedFeed] {
            for reason in [None, Some(Reason::KeyExpired(Default::default()))] {
                assert!(exchange.projection(&Refusal { reason, ..reply.clone() }).is_none());
            }
            assert!(exchange.projection(&Refusal {
                recorded_cut: Some(Default::default()), reason: Some(Reason::Unauthorized(Default::default())), ..reply.clone()
            }).is_none());
        }
    }
}
