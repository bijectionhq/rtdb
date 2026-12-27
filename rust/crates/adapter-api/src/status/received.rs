//! The anomaly that a refusal of the server is to its caller: the inverse of [`super::reason_for_anomaly`].

use rtdb_value::error::public;
use rtdb_value::{error::{
    Anomaly, Code, BusyKind, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, InterruptedKind, Kind, LimitKind, NotFoundKind,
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
        || told(Kind::Unsupported(UnsupportedKind::BehindSchema).code(), "The server refused for a reason that this build does not know"),
        anomaly_of_reason,
    );
    if received_step::may_have_applied(refusal.effect() == refusal::Effect::NotApplied) {
        anomaly.with_prior_use_unknown()
    } else {
        anomaly
    }
}

fn told(code: Code, message: &str) -> Anomaly { Anomaly::from_code(code, message) }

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
            None => told(Kind::Busy(BusyKind::Busy).code(), "The server is overloaded"),
        },
        Reason::Busy(busy) => {
            let anomaly = told(busy_code(&busy.code), "The server is busy");
            if received_step::states_code(busy.code.len()) { anomaly.with_busy_code(busy.code.clone()) } else { anomaly }
        }
        _ => return None,
    })
}

/// A `Busy` reason carries the code of its anomaly. A reader of the feed waits for a cut and retries the rest.
fn busy_code(code: &str) -> Code {
    let named = [
        public::BASIS_AHEAD, public::ERASURE_PENDING, public::FLUSH_PRESSURE, public::LOG_FULL,
        public::NEED_READS, public::UNCERTIFIED_COVERAGE, public::PARK_UNSETTLED,
    ];
    let listed = named.into_iter().find(|detail| detail.name() == code);
    let detail = received_step::chosen(code == rtdb_value::errors::BASIS_AHEAD.name, Some(public::BASIS_AHEAD), listed.map(Some), None);
    if let Some(detail) = detail { return detail.code(); }
    let memory = Kind::Busy(BusyKind::ResourceExhausted);
    if memory.name() == code { memory.code() } else { Kind::Busy(BusyKind::Busy).code() }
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
            Some(told(Kind::Unsupported(UnsupportedKind::BehindSchema).code(), "The server does not read a field of the request")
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
fn leaf(reason: &Reason) -> Code {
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
    received_w42_step::resolve(known, Kind::Conflict(ConflictKind::Conflict).code())
}

fn busy_leaf(reason: &Reason) -> Option<Code> {
    Some(match reason {
        Reason::StagingExhausted(_) => public::STAGING_EXHAUSTED.code(),
        Reason::ErasureBehind(_) => public::ERASURE_BEHIND.code(),
        Reason::EraseStagingHeld(_) => public::ERASE_STAGING_HELD.code(),
        Reason::ErasureFenced(_) => public::ERASURE_FENCED.code(),
        Reason::SpanBusy(_) => public::SPAN_BUSY.code(),
        Reason::NoBirthPool(_) => public::NO_BIRTH_POOL.code(),
        // The same feed can be opened again at the same cursor.
        Reason::ReadOvertaken(_) => Kind::Busy(BusyKind::Busy).code(),
        _ => return None,
    })
}

fn unavailable_leaf(reason: &Reason) -> Option<Code> {
    Some(match reason {
        Reason::Unavailable(_) | Reason::SealUnavailable(_) | Reason::Withheld(_) => Kind::Unavailable(UnavailableKind::Unavailable).code(),
        Reason::KeyMissing(_) => Kind::Unavailable(UnavailableKind::KeyMissing).code(),
        Reason::ReplicationDiffers(_) => Kind::Unavailable(UnavailableKind::ReplicationDiffers).code(),
        Reason::VectorUncalibrated(_) => Kind::Unavailable(UnavailableKind::VectorUncalibrated).code(),
        _ => return None,
    })
}

fn missing_leaf(reason: &Reason) -> Option<Code> {
    Some(match reason {
        Reason::IncompleteHistory(_) | Reason::HistoryTruncated(_) => public::INCOMPLETE_HISTORY.code(),
        Reason::BasisRetired(_) | Reason::CursorExpired(_) | Reason::FeedPinLapsed(_) => Kind::NotFound(NotFoundKind::NotRetained).code(),
        Reason::CutRetired(_) => public::CUT_RETIRED.code(),
        Reason::CutUnsealable(_) => public::CUT_UNSEALABLE.code(),
        Reason::KeyExpired(_) => Kind::NotFound(NotFoundKind::KeyExpired).code(),
        Reason::UnknownTable(_) => public::TABLE.code(),
        _ => return None,
    })
}

fn forbidden_leaf(reason: &Reason) -> Option<Code> {
    Some(match reason {
        Reason::Unauthorized(_) => Kind::Forbidden(ForbiddenKind::PermissionDenied).code(),
        Reason::Forbidden(_) => public::OUT_OF_SCOPE.code(),
        Reason::NoStableActor(_) => public::NO_STABLE_ACTOR.code(),
        Reason::ProtectedRowUnreadable(_) => public::PROTECTED_ROW_UNREADABLE.code(),
        Reason::ConstraintAboveWriter(_) => public::CONSTRAINT_ABOVE_WRITER.code(),
        Reason::ConfigurationDrift(_) => public::CONFIGURATION_DRIFT.code(),
        Reason::ImmutableLineage(_) => public::IMMUTABLE_LINEAGE.code(),
        _ => return None,
    })
}

fn request_leaf(reason: &Reason) -> Option<Code> {
    Some(match reason {
        Reason::Unsupported(_) | Reason::Unindexed(_) => Kind::Unsupported(UnsupportedKind::Unsupported).code(),
        Reason::ReservationDisabled(_) => public::RESERVATION_DISABLED.code(),
        Reason::InvalidRequest(_) | Reason::InvalidMutation(_) | Reason::IncompatibleDefinition(_) => Kind::Incorrect(IncorrectKind::Invalid).code(),
        Reason::InvalidPredicate(_) => public::INVALID_PREDICATE.code(),
        Reason::InvalidReadWitness(_) => public::INVALID_READ_WITNESS.code(),
        Reason::PinConflict(_) => public::PIN_CONFLICT.code(),
        Reason::OutOfWindow(_) => public::OUT_OF_WINDOW.code(),
        _ => return None,
    })
}

fn limit_leaf(reason: &Reason) -> Option<Code> {
    Some(match reason {
        Reason::RowPageUnbounded(_) => Kind::Incorrect(IncorrectKind::RowPageUnbounded).code(),
        Reason::UnitIdTooShort(_) => public::UNIT_ID_TOO_SHORT.code(),
        Reason::ErasedAggregateField(_) => public::ERASED_AGGREGATE_FIELD.code(),
        Reason::LimitExceeded(limit) => Kind::Incorrect(IncorrectKind::LimitExceeded(
            received_w42_step::resolve(table::refused_limit_of(limit.kind), LimitKind::RequestSize),
        )).code(),
        Reason::VectorWork(_) => Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RequestSize)).code(),
        _ => return None,
    })
}

fn capacity_leaf(reason: &Reason) -> Option<Code> {
    Some(match reason {
        Reason::CapacityExceeded(_) => public::CAPACITY_EXCEEDED.code(),
        Reason::ReservationStockExhausted(cause) => received_w42_step::resolve(
            table::stock_of(cause.stock).map(|stock| Kind::Conflict(
                ConflictKind::ReservationStockExhausted(ReservationStockExhaustion { stock }),
            ).code()), public::CAPACITY_EXCEEDED.code(),
        ),
        _ => return None,
    })
}

fn identity_leaf(reason: &Reason) -> Option<Code> {
    Some(match reason {
        Reason::Duplicate(_) => public::DUPLICATE.code(),
        Reason::NameTaken(_) => public::NAME_TAKEN.code(),
        Reason::KeyConflict(_) => public::KEY_CONFLICT.code(),
        Reason::RetryUnverifiable(cause) => Kind::Conflict(ConflictKind::RetryUnverifiable { position: cause.position }).code(),
        Reason::RetryBirthRebound(_) => public::RETRY_BIRTH_REBOUND.code(),
        Reason::RetryHistoryLost(_) => Kind::Conflict(ConflictKind::RetryHistoryLost).code(),
        Reason::RetryAnotherPlace(_) => Kind::Conflict(ConflictKind::RetryAnotherPlace).code(),
        _ => return None,
    })
}

fn head_leaf(reason: &Reason) -> Option<Code> {
    Some(match reason {
        Reason::AssertFailed(_) => public::ASSERT_FAILED.code(),
        Reason::Suspended(_) => public::SUSPENDED.code(),
        Reason::HeadMoved(_) => public::HEAD_MOVED.code(),
        Reason::Undone(_) => Kind::Conflict(ConflictKind::CutUndone).code(),
        Reason::Fenced(_) => Kind::Conflict(ConflictKind::Fenced).code(),
        Reason::Conflict(_) => Kind::Conflict(ConflictKind::Conflict).code(),
        _ => return None,
    })
}

fn writer_leaf(reason: &Reason) -> Option<Code> {
    Some(match reason {
        Reason::WriterEpochStale(_) => public::WRITER_EPOCH_STALE.code(),
        Reason::WriterQuarantined(_) => public::QUARANTINED.code(),
        Reason::IncarnationChanged(_) => Kind::Conflict(ConflictKind::IncarnationChanged).code(),
        Reason::RankedContinuationStale(_) => Kind::Conflict(ConflictKind::RankedContinuationStale).code(),
        Reason::FusionImageConflict(_) => public::FUSION_IMAGE_CONFLICT.code(),
        _ => return None,
    })
}

fn row_leaf(reason: &Reason) -> Option<Code> {
    Some(match reason {
        Reason::Erased(cause) => Kind::Conflict(ConflictKind::Erased { unit: cause.unit.to_vec() }).code(),
        Reason::UnitErasedSinceDecision(_) => public::UNIT_ERASED_SINCE_DECISION.code(),
        Reason::EraseRetired(_) => Kind::Conflict(ConflictKind::EraseRetired).code(),
        Reason::Expired(_) => public::EXPIRED.code(),
        Reason::RowAbsent(_) => public::ROW_ABSENT.code(),
        Reason::GenerationEnded(_) => public::GENERATION_ENDED.code(),
        Reason::GenerationBelowFloor(_) => public::GENERATION_BELOW_FLOOR.code(),
        _ => return None,
    })
}

fn interruption_or_fault(reason: &Reason) -> Option<Code> {
    Some(match reason {
        Reason::Withdrawn(_) => Kind::Interrupted(InterruptedKind::Withdrawn).code(),
        Reason::Cancelled(_) => Kind::Interrupted(InterruptedKind::Cancelled).code(),
        Reason::Internal(_) => Kind::Fault(FaultKind::Internal).code(),
        Reason::LogRegressed(_) => public::REGRESSED.code(),
        Reason::UnrecordableDecision(_) => Kind::Fault(FaultKind::UnrecordableDecision).code(),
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
            Kind::Busy(BusyKind::Busy).code(), public::BASIS_AHEAD.code(), Kind::Busy(BusyKind::ResourceExhausted).code(),
            public::STAGING_EXHAUSTED.code(), public::ERASURE_FENCED.code(), Kind::Busy(BusyKind::Overloaded(Overload::Pins)).code(),
            public::KEY_CONFLICT.code(), Kind::Conflict(ConflictKind::RetryHistoryLost).code(),
            Kind::Conflict(ConflictKind::RetryUnverifiable { position: 7 }).code(), Kind::Conflict(ConflictKind::Erased { unit: vec![3; 16] }).code(),
            Kind::Conflict(ConflictKind::EraseRetired).code(), public::WRITER_EPOCH_STALE.code(),
            Kind::NotFound(NotFoundKind::KeyExpired).code(), public::TABLE.code(), Kind::NotFound(NotFoundKind::NotRetained).code(),
            public::INCOMPLETE_HISTORY.code(), public::PIN_CONFLICT.code(),
            public::OUT_OF_WINDOW.code(), public::INVALID_PREDICATE.code(),
            Kind::Unavailable(UnavailableKind::KeyMissing).code(), public::OUT_OF_SCOPE.code(),
            Kind::Fault(FaultKind::UnrecordableDecision).code(), Kind::Route(RouteRefusal::NoWriter).code(), Kind::Route(RouteRefusal::Gone).code(),
        ] {
            let reason = reason_for_anomaly(&Anomaly::from_code(kind.clone(), "told"));
            assert_eq!(anomaly_of_reason(&reason).code, kind);
        }
        let early = Anomaly::from_code(public::OUT_OF_WINDOW.code(), "early")
            .with_remedy(Remedy::PinEndTooEarly { earliest: Timestamp(9) });
        assert_eq!(anomaly_of_reason(&reason_for_anomaly(&early)).remedy(), early.remedy());
        let moved = Anomaly::moved("pool-b".to_owned(), 4);
        assert_eq!(anomaly_of_reason(&reason_for_anomaly(&moved)).moved_to(), Some(("pool-b", 4)));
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
