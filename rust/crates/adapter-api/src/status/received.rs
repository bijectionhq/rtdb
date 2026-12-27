//! The anomaly that a refusal of the server is to its caller: the inverse of [`super::reason_for_anomaly`].

use rtdb_value::{error::{
    Anomaly, BusyKind, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, InterruptedKind, Kind, LimitKind, NotFoundKind,
    Remedy, ReservationStockExhaustion, RouteRefusal, UnavailableKind, UnsupportedKind,
}, timestamp::Timestamp};
use rtdb_wire::error_codec::table::{self, RemedyForm};

use crate::data::v1::{Refusal, refusal::{self, Reason}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod received_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod received_w42_step;

/// Reads a refusal with its effect. One without an effect may have applied, because nothing says that it did not.
pub fn refused(refusal: &Refusal) -> Anomaly {
    let anomaly = refusal.reason.as_ref().map_or_else(
        || told(Kind::Unsupported(UnsupportedKind::BehindSchema), "The server refused for a reason that this build does not know"),
        anomaly_of_reason,
    );
    if received_step::may_have_applied(refusal.effect() == refusal::Effect::NotApplied) {
        anomaly.with_prior_use_unknown()
    } else {
        anomaly
    }
}

fn told(kind: Kind, message: &str) -> Anomaly { Anomaly::from_code(kind.code(), message) }

/// Reads the reason of a refusal, without its effect.
pub fn anomaly_of_reason(reason: &Reason) -> Anomaly {
    routed(reason).or_else(|| pressed(reason)).or_else(|| stated(reason))
        .unwrap_or_else(|| told(leaf(reason), "The server refused the request"))
}

/// A refusal of the place that was asked rather than of the request.
fn routed(reason: &Reason) -> Option<Anomaly> {
    Some(match reason {
        Reason::Moved(moved) => Anomaly::moved(moved.pool.clone(), moved.route_generation),
        Reason::Gone(gone) => gone_told(gone),
        Reason::Terminal(_) => Anomaly::gone("The database is gone"),
        Reason::Redirect(hint) | Reason::NotResident(refusal::NotResident { hint: Some(hint) }) => {
            Anomaly::route(RouteRefusal::NotHere { redirect: hint.addr.clone() }, "Another node serves the database")
        }
        Reason::NotResident(_) => Anomaly::route(RouteRefusal::NotHere { redirect: None }, "Another node serves the database"),
        Reason::NotWriter(_) => Anomaly::route(RouteRefusal::NoWriter, "The node has no writer of the database"),
        Reason::NotSeat(_) => Anomaly::route(RouteRefusal::NotSeat, "The node has no seat of the database"),
        _ => return None,
    })
}

fn gone_told(gone: &refusal::Gone) -> Anomaly {
    if gone.cause() == refusal::GoneCause::Ended { Anomaly::ended() } else { Anomaly::gone("The database is gone") }
}

/// A refusal under load.
fn pressed(reason: &Reason) -> Option<Anomaly> {
    Some(match reason {
        Reason::Overloaded(overloaded) => match table::overload_of(overloaded.dimension) {
            Some(dimension) => Anomaly::overloaded(dimension, "The server is overloaded"),
            None => told(Kind::Busy(BusyKind::Busy), "The server is overloaded"),
        },
        Reason::Busy(busy) => {
            let anomaly = told(Kind::Busy(busy_kind(&busy.code)), "The server is busy");
            if received_step::states_code(busy.code.len()) { anomaly.with_busy_code(busy.code.clone()) } else { anomaly }
        }
        _ => return None,
    })
}

/// A `Busy` reason carries the code of its anomaly. A reader of the feed waits for a cut and retries the rest.
fn busy_kind(code: &str) -> BusyKind {
    let named = [
        BusyKind::ResourceExhausted, BusyKind::BasisAhead, BusyKind::ErasurePending, BusyKind::FlushPressure, BusyKind::LogFull,
        BusyKind::NeedReads, BusyKind::UncertifiedCoverage, BusyKind::ParkUnsettled,
    ];
    let listed = named.into_iter().find(|kind| Kind::Busy(*kind).name() == code);
    received_step::chosen(code == rtdb_value::errors::BASIS_AHEAD.name, BusyKind::BasisAhead, listed, BusyKind::Busy)
}

/// A refusal that states more than its leaf.
fn stated(reason: &Reason) -> Option<Anomaly> {
    match reason {
        Reason::Undone(undone) => undone_told(undone),
        Reason::OutOfWindow(window) => Some(window_told(reason, window)),
        Reason::InvalidRequest(request) => request_told(reason, request),
        Reason::Fenced(refusal::Fenced { epoch: Some(epoch) }) => {
            Some(told(leaf(reason), "A later writer has fenced this one").with_epoch_in_force(*epoch))
        }
        _ => named(reason).or_else(|| bounded(reason)),
    }
}

fn undone_told(undone: &refusal::Undone) -> Option<Anomaly> {
    let (marker, cap) = (undone.restored_marker.as_ref()?, undone.cap.as_ref()?);
    Some(Anomaly::cut_undone(marker.database_id.as_ref().try_into().ok()?, marker.position?, cap.position?, cap.time_micros))
}

fn window_told(reason: &Reason, window: &refusal::OutOfWindow) -> Anomaly {
    let anomaly = told(leaf(reason), "The end of the pin is outside the window that the server gives");
    let anomaly = match window.latest_until_micros {
        Some(latest) => rtdb_history::history_pin::with_latest_until(anomaly, Timestamp(latest)),
        None => anomaly,
    };
    match window.earliest_until_micros {
        Some(earliest) => anomaly.with_remedy(Remedy::PinEndTooEarly { earliest: Timestamp(earliest) }),
        None => anomaly,
    }
}

fn request_told(reason: &Reason, request: &refusal::InvalidRequest) -> Option<Anomaly> {
    match received_step::request(request.unread.is_some(), request.remedy.is_some()) {
        received_step::Request::Unread => {
            let field = request.unread.as_ref()?;
            Some(told(Kind::Unsupported(UnsupportedKind::BehindSchema), "The server does not read a field of the request")
                .with_context("field", format!("{}.{}", field.message, field.number).into()))
        }
        received_step::Request::Remedy => {
            let remedy = remedy_received(request.remedy.as_ref()?)?;
            Some(told(leaf(reason), "The request is not one that can be answered now").with_remedy(remedy))
        }
        received_step::Request::Plain => None,
    }
}

/// A refusal that names what it refuses.
fn named(reason: &Reason) -> Option<Anomaly> {
    Some(match reason {
        Reason::NameTaken(taken) => told(leaf(reason), "The name is taken").with_taken_name(&taken.name),
        Reason::UnknownTable(refusal::UnknownTable { table: Some(table) }) => {
            told(leaf(reason), "The table is not defined").with_table(format_args!("{}.{}", table.schema, table.name))
        }
        Reason::InvalidPredicate(cause) => told(leaf(reason), &cause.detail),
        Reason::Unsupported(cause) => {
            told(leaf(reason), "The server does not support the request").with_context("feature", cause.feature.clone().into())
        }
        _ => return None,
    })
}

/// A refusal that states the bound that the request leaves.
fn bounded(reason: &Reason) -> Option<Anomaly> {
    Some(match reason {
        Reason::InvalidReadWitness(cause) => {
            let anomaly = told(leaf(reason), "The recorded answer cannot be judged");
            match cause.answer_floor { Some(floor) => anomaly.with_answer_floor(floor), None => anomaly }
        }
        Reason::LimitExceeded(limit) => {
            let anomaly = told(leaf(reason), "The request exceeds a limit");
            match limit.limit { Some(most) => anomaly.with_context("limit", most.into()), None => anomaly }
        }
        _ => return None,
    })
}

fn remedy_received(told: &refusal::Remedy) -> Option<Remedy> {
    table::remedy_told(RemedyForm {
        repeat: told.repeat, cause: told.cause, earliest_until_micros: told.earliest_until_micros,
        greatest_position: told.greatest_position, least_position: told.least_position,
        greatest_retain_seconds: told.greatest_retain_seconds,
        restore_id: told.restore_id.as_ref().and_then(|id| id.as_ref().try_into().ok()),
    })
}

/// The leaf of a reason. One that no call of this contract answers is a conflict that names no cause.
fn leaf(reason: &Reason) -> Kind {
    let known = busy_leaf(reason)
        .or_else(|| unavailable_leaf(reason))
        .or_else(|| missing_leaf(reason))
        .or_else(|| forbidden_leaf(reason))
        .or_else(|| request_leaf(reason))
        .or_else(|| limit_leaf(reason))
        .or_else(|| capacity_leaf(reason))
        .or_else(|| identity_leaf(reason))
        .or_else(|| head_leaf(reason))
        .or_else(|| writer_leaf(reason))
        .or_else(|| row_leaf(reason))
        .or_else(|| interruption_or_fault(reason));
    received_w42_step::resolve(known, Kind::Conflict(ConflictKind::Conflict))
}

fn busy_leaf(reason: &Reason) -> Option<Kind> {
    Some(match reason {
        Reason::StagingExhausted(_) => Kind::Busy(BusyKind::StagingExhausted),
        Reason::ErasureBehind(_) => Kind::Busy(BusyKind::ErasureBehind),
        Reason::EraseStagingHeld(_) => Kind::Busy(BusyKind::EraseStagingHeld),
        Reason::ErasureFenced(_) => Kind::Busy(BusyKind::ErasureFenced),
        Reason::SpanBusy(_) => Kind::Busy(BusyKind::SpanBusy),
        Reason::NoBirthPool(_) => Kind::Busy(BusyKind::NoBirthPool),
        // The same feed can be opened again at the same cursor.
        Reason::ReadOvertaken(_) => Kind::Busy(BusyKind::Busy),
        _ => return None,
    })
}

fn unavailable_leaf(reason: &Reason) -> Option<Kind> {
    Some(match reason {
        Reason::Unavailable(_) | Reason::SealUnavailable(_) | Reason::Withheld(_) => Kind::Unavailable(UnavailableKind::Unavailable),
        Reason::PinFloorUntaken(_) => Kind::Unavailable(UnavailableKind::OutcomeUnknown),
        Reason::KeyMissing(_) => Kind::Unavailable(UnavailableKind::KeyMissing),
        Reason::ReplicationDiffers(_) => Kind::Unavailable(UnavailableKind::ReplicationDiffers),
        Reason::VectorUncalibrated(_) => Kind::Unavailable(UnavailableKind::VectorUncalibrated),
        _ => return None,
    })
}

fn missing_leaf(reason: &Reason) -> Option<Kind> {
    Some(match reason {
        Reason::IncompleteHistory(_) | Reason::HistoryTruncated(_) => Kind::NotFound(NotFoundKind::IncompleteHistory),
        Reason::BasisRetired(_) | Reason::CursorExpired(_) | Reason::FeedPinLapsed(_) => Kind::NotFound(NotFoundKind::NotRetained),
        Reason::CutRetired(_) => Kind::NotFound(NotFoundKind::CutRetired),
        Reason::CutUnsealable(_) => Kind::NotFound(NotFoundKind::CutUnsealable),
        Reason::KeyExpired(_) => Kind::NotFound(NotFoundKind::KeyExpired),
        Reason::UnknownTable(_) => Kind::NotFound(NotFoundKind::Table),
        _ => return None,
    })
}

fn forbidden_leaf(reason: &Reason) -> Option<Kind> {
    Some(match reason {
        Reason::Unauthorized(_) => Kind::Forbidden(ForbiddenKind::PermissionDenied),
        Reason::Forbidden(_) => Kind::Forbidden(ForbiddenKind::OutOfScope),
        Reason::NoStableActor(_) => Kind::Forbidden(ForbiddenKind::NoStableActor),
        Reason::ProtectedRowUnreadable(_) => Kind::Forbidden(ForbiddenKind::ProtectedRowUnreadable),
        Reason::ConstraintAboveWriter(_) => Kind::Forbidden(ForbiddenKind::ConstraintAboveWriter),
        Reason::ConfigurationDrift(_) => Kind::Forbidden(ForbiddenKind::ConfigurationDrift),
        Reason::ImmutableLineage(_) => Kind::Forbidden(ForbiddenKind::ImmutableLineage),
        _ => return None,
    })
}

fn request_leaf(reason: &Reason) -> Option<Kind> {
    Some(match reason {
        Reason::Unsupported(_) | Reason::Unindexed(_) => Kind::Unsupported(UnsupportedKind::Unsupported),
        Reason::ReservationDisabled(_) => Kind::Unsupported(UnsupportedKind::ReservationDisabled),
        Reason::InvalidRequest(_) | Reason::InvalidMutation(_) | Reason::IncompatibleDefinition(_) => Kind::Incorrect(IncorrectKind::Invalid),
        Reason::InvalidPredicate(_) => Kind::Incorrect(IncorrectKind::InvalidPredicate),
        Reason::InvalidReadWitness(_) => Kind::Incorrect(IncorrectKind::InvalidReadWitness),
        Reason::PinConflict(_) => Kind::Incorrect(IncorrectKind::PinConflict),
        Reason::OutOfWindow(_) => Kind::Incorrect(IncorrectKind::OutOfWindow),
        _ => return None,
    })
}

fn limit_leaf(reason: &Reason) -> Option<Kind> {
    Some(match reason {
        Reason::RowPageUnbounded(_) => Kind::Incorrect(IncorrectKind::RowPageUnbounded),
        Reason::UnitIdTooShort(_) => Kind::Incorrect(IncorrectKind::UnitIdTooShort),
        Reason::ErasedAggregateField(_) => Kind::Incorrect(IncorrectKind::ErasedAggregateField),
        Reason::LimitExceeded(limit) => Kind::Incorrect(IncorrectKind::LimitExceeded(
            received_w42_step::resolve(table::refused_limit_of(limit.kind), LimitKind::RequestSize),
        )),
        Reason::VectorWork(_) => Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RequestSize)),
        _ => return None,
    })
}

fn capacity_leaf(reason: &Reason) -> Option<Kind> {
    Some(match reason {
        Reason::CapacityExceeded(_) => Kind::Conflict(ConflictKind::CapacityExceeded),
        Reason::ReservationStockExhausted(cause) => received_w42_step::resolve(
            table::stock_of(cause.stock).map(|stock| Kind::Conflict(
                ConflictKind::ReservationStockExhausted(ReservationStockExhaustion { stock }),
            )), Kind::Conflict(ConflictKind::CapacityExceeded),
        ),
        _ => return None,
    })
}

fn identity_leaf(reason: &Reason) -> Option<Kind> {
    Some(match reason {
        Reason::Duplicate(_) => Kind::Conflict(ConflictKind::Duplicate),
        Reason::NameTaken(_) => Kind::Conflict(ConflictKind::NameTaken),
        Reason::KeyConflict(_) => Kind::Conflict(ConflictKind::KeyConflict),
        Reason::RetryUnverifiable(cause) => Kind::Conflict(ConflictKind::RetryUnverifiable { position: cause.position }),
        Reason::RetryBirthRebound(_) => Kind::Conflict(ConflictKind::RetryBirthRebound),
        Reason::RetryHistoryLost(_) => Kind::Conflict(ConflictKind::RetryHistoryLost),
        Reason::RetryAnotherPlace(_) => Kind::Conflict(ConflictKind::RetryAnotherPlace),
        _ => return None,
    })
}

fn head_leaf(reason: &Reason) -> Option<Kind> {
    Some(match reason {
        Reason::AssertFailed(_) => Kind::Conflict(ConflictKind::AssertFailed),
        Reason::Suspended(_) => Kind::Conflict(ConflictKind::Suspended),
        Reason::HeadMoved(_) => Kind::Conflict(ConflictKind::HeadMoved),
        Reason::Undone(_) => Kind::Conflict(ConflictKind::CutUndone),
        Reason::Fenced(_) => Kind::Conflict(ConflictKind::Fenced),
        Reason::Conflict(_) => Kind::Conflict(ConflictKind::Conflict),
        _ => return None,
    })
}

fn writer_leaf(reason: &Reason) -> Option<Kind> {
    Some(match reason {
        Reason::WriterEpochStale(_) => Kind::Conflict(ConflictKind::WriterEpochStale),
        Reason::WriterQuarantined(_) => Kind::Conflict(ConflictKind::Quarantined),
        Reason::IncarnationChanged(_) => Kind::Conflict(ConflictKind::IncarnationChanged),
        Reason::RankedContinuationStale(_) => Kind::Conflict(ConflictKind::RankedContinuationStale),
        Reason::FusionImageConflict(_) => Kind::Conflict(ConflictKind::FusionImageConflict),
        _ => return None,
    })
}

fn row_leaf(reason: &Reason) -> Option<Kind> {
    Some(match reason {
        Reason::Erased(cause) => Kind::Conflict(ConflictKind::Erased { unit: cause.unit.to_vec() }),
        Reason::UnitErasedSinceDecision(_) => Kind::Conflict(ConflictKind::UnitErasedSinceDecision),
        Reason::EraseRetired(_) => Kind::Conflict(ConflictKind::EraseRetired),
        Reason::Expired(_) => Kind::Conflict(ConflictKind::Expired),
        Reason::RowAbsent(_) => Kind::Conflict(ConflictKind::RowAbsent),
        Reason::GenerationEnded(_) => Kind::Conflict(ConflictKind::GenerationEnded),
        Reason::GenerationBelowFloor(_) => Kind::Conflict(ConflictKind::GenerationBelowFloor),
        _ => return None,
    })
}

fn interruption_or_fault(reason: &Reason) -> Option<Kind> {
    Some(match reason {
        Reason::Withdrawn(_) => Kind::Interrupted(InterruptedKind::Withdrawn),
        Reason::Cancelled(_) => Kind::Interrupted(InterruptedKind::Cancelled),
        Reason::Internal(_) => Kind::Fault(FaultKind::Internal),
        Reason::LogRegressed(_) => Kind::Fault(FaultKind::Regressed),
        Reason::UnrecordableDecision(_) => Kind::Fault(FaultKind::UnrecordableDecision),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::{Anomaly, AnomalyCategory, OutcomeEffect, Overload};

    use super::*;
    use crate::{data::v1::RefusalEffect, status::reason_for_anomaly};

    #[test]
    fn a_refusal_keeps_the_leaf_of_the_anomaly_that_it_was_made_from() {
        for kind in [
            Kind::Busy(BusyKind::Busy), Kind::Busy(BusyKind::BasisAhead), Kind::Busy(BusyKind::ResourceExhausted),
            Kind::Busy(BusyKind::StagingExhausted), Kind::Busy(BusyKind::ErasureFenced), Kind::Busy(BusyKind::Overloaded(Overload::Pins)),
            Kind::Conflict(ConflictKind::KeyConflict), Kind::Conflict(ConflictKind::RetryHistoryLost),
            Kind::Conflict(ConflictKind::RetryUnverifiable { position: 7 }), Kind::Conflict(ConflictKind::Erased { unit: vec![3; 16] }),
            Kind::Conflict(ConflictKind::EraseRetired), Kind::Conflict(ConflictKind::WriterEpochStale),
            Kind::NotFound(NotFoundKind::KeyExpired), Kind::NotFound(NotFoundKind::Table), Kind::NotFound(NotFoundKind::NotRetained),
            Kind::NotFound(NotFoundKind::IncompleteHistory), Kind::Incorrect(IncorrectKind::PinConflict),
            Kind::Incorrect(IncorrectKind::OutOfWindow), Kind::Incorrect(IncorrectKind::InvalidPredicate),
            Kind::Unavailable(UnavailableKind::KeyMissing), Kind::Forbidden(ForbiddenKind::OutOfScope),
            Kind::Fault(FaultKind::UnrecordableDecision), Kind::Route(RouteRefusal::NoWriter), Kind::Route(RouteRefusal::Gone),
        ] {
            let reason = reason_for_anomaly(&Anomaly::from_code(kind.code(), "told"));
            assert_eq!(anomaly_of_reason(&reason).kind, kind);
        }
        let early = Anomaly::from_code(Kind::Incorrect(IncorrectKind::OutOfWindow).code(), "early")
            .with_remedy(Remedy::PinEndTooEarly { earliest: Timestamp(9) });
        assert_eq!(anomaly_of_reason(&reason_for_anomaly(&early)).remedy(), early.remedy());
        let moved = Anomaly::moved("pool-b".to_owned(), 4);
        assert_eq!(anomaly_of_reason(&reason_for_anomaly(&moved)).moved_to(), Some(("pool-b", 4)));
    }

    /// (Unrun.)
    #[test]
    fn an_untaken_pin_floor_is_an_unknown_outcome_that_the_same_request_settles() {
        let told = refused(&Refusal::new(Reason::PinFloorUntaken(Default::default()), RefusalEffect::MayHaveApplied));
        assert_eq!((told.kind.clone(), told.effect()), (Kind::Unavailable(UnavailableKind::OutcomeUnknown), OutcomeEffect::MayHaveApplied));
    }

    #[test]
    fn only_a_stated_effect_says_that_nothing_was_applied() {
        let busy = || Reason::Busy(refusal::Busy::default());
        assert_eq!(refused(&Refusal::new(busy(), RefusalEffect::NotApplied)).effect(), OutcomeEffect::NotApplied);
        assert_eq!(refused(&Refusal::new(busy(), RefusalEffect::MayHaveApplied)).effect(), OutcomeEffect::MayHaveApplied);
        assert_eq!(refused(&Refusal { reason: Some(busy()), ..Default::default() }).effect(), OutcomeEffect::MayHaveApplied);
        assert_eq!(refused(&Refusal::default()).category(), AnomalyCategory::Unsupported);
    }
}
