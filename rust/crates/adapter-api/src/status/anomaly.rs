//! The adapter refusals a route's anomaly names (Logkeeper endgame SPEC §11.1 and §9.2).

use rtdb_domain::pool::need::{PoolNeed, PoolWork};
use rtdb_history::history_pin::{earliest_until, latest_until};
use rtdb_value::error::{
    Anomaly, AnomalyCategory, BusyKind, ConflictKind, FaultKind, ForbiddenKind, HeldScope, IncorrectKind, Kind, LimitKind as AnomalyLimit, NotFoundKind,
    InterruptedKind, Remedy, RouteRefusal, UnavailableKind,
};
use rtdb_wire::error_codec::table::{self, RemedyForm};

use crate::data::v1 as proto;
use proto::{
    Cut, Empty, ScopeRef, ServingScope, SuspensionIdentity,
    refusal::{
        Busy, CapacityExceeded, Conflict, Duplicate, Erased, Expired, Fenced, Gone, GoneCause, HeadMoved, LimitExceeded, LimitKind, Moved, NameTaken, OutOfWindow,
        Overloaded, Reason, RowAbsent, Suspended, Undone, UnknownTable, Unsupported,
        Unauthorized, VectorUncalibrated, VectorWork, WriterEpochStale, ReservationStockExhausted, conflict::Standing,
    },
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod anomaly_step;
use anomaly_step::{Early, Signs};
use super::{refusal_step::{self, Fallback, Limit, Pressure}, storage::class_told};

impl proto::refusal::InvalidPredicateDetail {
    pub fn from_anomaly(error: &Anomaly) -> Self {
        Self { code: error.diagnostic_code().to_owned(), detail: error.message.clone().unwrap_or_default() }
    }

    pub fn from_status(status: rtdb_wire::status::Status) -> Self {
        if let Ok(Some(proto::Refusal { reason: Some(Reason::InvalidPredicate(cause)), .. })) = super::decode_refusal(&status) {
            return cause;
        }
        Self { code: rtdb_typed_model::errors::INVALID_PREDICATE.name.to_owned(), detail: status.message().to_owned() }
    }
}

pub fn busy_refusal(kind: BusyKind, code: &str) -> Reason {
    match refusal_step::pressure(kind, code) {
        Pressure::Overloaded(dimension) => Reason::Overloaded(Overloaded { dimension: table::overload_number(dimension) }),
        Pressure::SpanBusy => Reason::SpanBusy(Empty {}),
        Pressure::NoBirthPool => Reason::NoBirthPool(Empty {}),
        Pressure::StagingExhausted => Reason::StagingExhausted(Empty {}),
        Pressure::ErasureBehind => Reason::ErasureBehind(Empty {}),
        Pressure::EraseStagingHeld => Reason::EraseStagingHeld(Empty {}),
        Pressure::ErasureFenced => Reason::ErasureFenced(Empty {}),
        Pressure::Busy(code) => Reason::Busy(Busy { code: code.to_owned(), class: class_told(Kind::Busy(kind).unapplied_class()) }),
    }
}

/// The typed refusal for an anomaly a route raised before any effect, chosen by its kind.
/// Busy uses its dedicated arm or carries its code; overload names the dimension its kind carries.
/// `Gone` is for a gone route and for a database that its own record says is absent ([`absent_database`]), `NotWriter` is for a node without the
/// writer epoch, `Unsupported` for any unsupported anomaly, naming its `feature` context or else its code, one refusal
/// per decision leaf (fenced, stale writer epoch, quarantine, retry key conflict or expiry, unknown table, predicate,
/// hold and window refusals, a taken name, a settled fork, an immutable lineage), `InvalidRequest` for any other incorrect
/// request, `Unauthorized` for a refusal on authority and `Forbidden` for a target outside the caller's scope.
/// The anomaly's context only fills the refusal's payload (scope, cut, epoch, name); it never chooses the refusal.
pub fn anomaly_refusal(error: &Anomaly) -> Option<Reason> {
    if let Kind::Busy(kind) = error.kind {
        return Some(busy_refusal(kind, error.diagnostic_code()));
    }
    non_busy_anomaly_refusal(error)
}

/// Whether a missing thing is the database itself. Every leaf is listed, so a new one is classified where it is added.
/// Only these leaves may be answered `Gone`: a caller that reads `Gone` retires what it keeps of the database.
const fn absent_database(missing: NotFoundKind) -> bool {
    match missing {
        NotFoundKind::Database | NotFoundKind::NoHead => true,
        NotFoundKind::NotFound
        | NotFoundKind::FounderUndeclared
        | NotFoundKind::FenceRebuildUnknown
        | NotFoundKind::Table
        | NotFoundKind::MissingObject
        | NotFoundKind::KeyExpired
        | NotFoundKind::CutRetired
        | NotFoundKind::NotRetained
        | NotFoundKind::CutUnsealable
        | NotFoundKind::IncompleteHistory => false,
    }
}

/// A conflict of the whole request with what stands, where RTDB tells it.
fn conflict(standing: Option<Standing>) -> Reason {
    Reason::Conflict(Conflict { standing, ..Default::default() })
}

fn non_busy_anomaly_refusal(error: &Anomaly) -> Option<Reason> {
    if let Some(early) = early_refusal(error) {
        return Some(early);
    }
    Some(match error.kind {
        Kind::Conflict(ref kind) => return conflict_refusal(error, kind),
        Kind::Incorrect(_) => incorrect_refusal(error),
        Kind::Forbidden(_) => return forbidden_refusal(error),
        Kind::NotFound(_) => return missing_refusal(error),
        Kind::Interrupted(InterruptedKind::Withdrawn) => Reason::Withdrawn(Empty {}),
        Kind::Fault(FaultKind::UnrecordableDecision) => Reason::UnrecordableDecision(Empty {}),
        _ => return availability_refusal(error),
    })
}

fn conflict_refusal(error: &Anomaly, kind: &ConflictKind) -> Option<Reason> {
    use refusal_step::ConflictLeaf;
    Some(match refusal_step::conflict_leaf(kind)? {
        ConflictLeaf::Writer(leaf) => return writer_conflict(error, leaf),
        ConflictLeaf::Birth(leaf) => birth_conflict(leaf),
        ConflictLeaf::Row(leaf) => row_conflict(leaf),
        ConflictLeaf::Query(leaf) => query_conflict(leaf),
        ConflictLeaf::Publication(leaf) => publication_conflict(leaf),
        ConflictLeaf::Administration(leaf) => administration_conflict(error, leaf),
    })
}

fn writer_conflict(error: &Anomaly, leaf: refusal_step::WriterConflict) -> Option<Reason> {
    use refusal_step::WriterConflict as Leaf;
    Some(match leaf {
        Leaf::Suspended => suspended(error).unwrap_or_else(|| Reason::Suspended(Suspended::default())),
        Leaf::HeadMoved => return head_moved(error),
        Leaf::CutUndone => return cut_undone(error),
        Leaf::Fenced => Reason::Fenced(Fenced {
            epoch: error.epoch_in_force(),
        }),
        Leaf::WriterEpochStale => Reason::WriterEpochStale(WriterEpochStale { current_scope: scope_told(error) }),
        Leaf::Quarantined => Reason::WriterQuarantined(Empty {}),
    })
}

fn birth_conflict(leaf: refusal_step::BirthConflict) -> Reason {
    use refusal_step::BirthConflict as Leaf;
    match leaf {
        Leaf::ForkReservationMissing => Reason::ForkReservationMissing(Empty {}),
        Leaf::ForkAttachSelected => Reason::ForkAttachSelected(Empty {}),
        Leaf::ForkDiscardSelected => Reason::ForkDiscardSelected(Empty {}),
        Leaf::ForkIdSpent => Reason::ForkIdSpent(Empty {}),
        Leaf::RestoreGivenUp => Reason::RestoreGivenUp(Empty {}),
        Leaf::BirthEndedUnborn => Reason::BirthEndedUnborn(Empty {}),
        Leaf::BirthPoolUncovered => Reason::BirthPoolUncovered(Empty {}),
    }
}

fn row_conflict(leaf: refusal_step::RowConflict<'_>) -> Reason {
    use refusal_step::RowConflict as Leaf;
    match leaf {
        Leaf::Erased(unit) => Reason::Erased(Erased { mutation_index: None, unit: unit.to_vec().into() }),
        Leaf::UnitErasedSinceDecision => Reason::UnitErasedSinceDecision(Empty {}),
        Leaf::EraseRetired => Reason::EraseRetired(Empty {}),
        Leaf::Expired => Reason::Expired(Expired { mutation_index: None }),
        Leaf::RowAbsent => Reason::RowAbsent(RowAbsent { mutation_index: None }),
        Leaf::GenerationEnded => Reason::GenerationEnded(Empty {}),
        Leaf::GenerationBelowFloor => Reason::GenerationBelowFloor(Default::default()),
    }
}

fn query_conflict(leaf: refusal_step::QueryConflict) -> Reason {
    use refusal_step::QueryConflict as Leaf;
    match leaf {
        Leaf::KeyConflict => Reason::KeyConflict(Empty {}),
        Leaf::AssertFailed => Reason::AssertFailed(Default::default()),
        Leaf::RankedContinuationStale => Reason::RankedContinuationStale(Empty {}),
        Leaf::FusionImageConflict => Reason::FusionImageConflict(Empty {}),
        Leaf::IncarnationChanged => Reason::IncarnationChanged(Empty {}),
        Leaf::Duplicate => Reason::Duplicate(Duplicate::default()),
        Leaf::CapacityExceeded => Reason::CapacityExceeded(CapacityExceeded::default()),
        Leaf::ReservationStockExhausted(stock) => Reason::ReservationStockExhausted(ReservationStockExhausted {
            stock: table::stock_number(stock),
        }),
    }
}

fn publication_conflict(leaf: refusal_step::PublicationConflict) -> Reason {
    use refusal_step::PublicationConflict as Leaf;
    match leaf {
        Leaf::Unstated => conflict(None),
        Leaf::EndedAt(position) => conflict(Some(Standing::Version(position))),
        Leaf::RetryUnverifiable(position) => Reason::RetryUnverifiable(proto::refusal::RetryUnverifiable { position }),
        Leaf::RetryBirthRebound => Reason::RetryBirthRebound(Empty {}),
        Leaf::RetryHistoryLost => Reason::RetryHistoryLost(Empty {}),
        Leaf::RetryAnotherPlace => Reason::RetryAnotherPlace(Empty {}),
    }
}

fn administration_conflict(error: &Anomaly, leaf: refusal_step::AdministrationConflict) -> Reason {
    use refusal_step::AdministrationConflict as Leaf;
    match leaf {
        Leaf::PoolNotEmpty => Reason::PoolNotEmpty(PoolNeed::of(error).map(wire_pool_need).unwrap_or_default()),
        Leaf::PoolClosed => Reason::PoolClosed(Empty {}),
        Leaf::GrantRootRotationStale => conflict(error.current_root_version().map(Standing::Version)),
        Leaf::NameTaken => Reason::NameTaken(NameTaken {
            name: error.taken_name().unwrap_or_default().to_owned(),
        }),
    }
}

fn incorrect_refusal(error: &Anomaly) -> Reason {
    match error.kind {
        Kind::Incorrect(IncorrectKind::MemberIpv4) => Reason::MemberIpv4(Empty {}),
        Kind::Incorrect(IncorrectKind::PublicationWrongDatabase) => Reason::PublicationWrongDatabase(Empty {}),
        Kind::Incorrect(IncorrectKind::FounderAuthorityIntegrity) => Reason::FounderAuthorityIntegrity(Empty {}),
        Kind::Incorrect(IncorrectKind::NotAFounder) => Reason::NotAFounder(Empty {}),
        Kind::Incorrect(IncorrectKind::ClientAdmissionTagInvalid) => Reason::ClientAdmissionTagInvalid(Empty {}),
        Kind::Incorrect(IncorrectKind::ClientAdmissionTagTooLarge) => Reason::ClientAdmissionTagTooLarge(Empty {}),
        _ => query_refusal(error),
    }
}

fn query_refusal(error: &Anomaly) -> Reason {
    match error.kind {
        Kind::Incorrect(IncorrectKind::UnitIdTooShort) => Reason::UnitIdTooShort(Empty {}),
        Kind::Incorrect(IncorrectKind::InvalidPredicate) => Reason::InvalidPredicate(proto::refusal::InvalidPredicateDetail::from_anomaly(error)),
        Kind::Incorrect(IncorrectKind::RowPageUnbounded) => Reason::RowPageUnbounded(Empty {}),
        Kind::Incorrect(IncorrectKind::InvalidReadWitness) => Reason::InvalidReadWitness(proto::refusal::InvalidReadWitness {
            guard_index: None, answer_floor: error.answer_floor(),
        }),
        Kind::Incorrect(IncorrectKind::ErasedAggregateField) => Reason::ErasedAggregateField(Empty {}),
        Kind::Incorrect(IncorrectKind::PinConflict) => Reason::PinConflict(Empty {}),
        _ => bound_refusal(error),
    }
}

fn bound_refusal(error: &Anomaly) -> Reason {
    match error.kind {
        Kind::Incorrect(IncorrectKind::OutOfWindow) => Reason::OutOfWindow(OutOfWindow {
            latest_until_micros: latest_until(error).map(|latest| latest.0),
            earliest_until_micros: earliest_until(error).map(|earliest| earliest.0),
        }),
        Kind::Incorrect(IncorrectKind::LimitExceeded(class)) => limit_reason(error, class),
        _ => invalid_request(error),
    }
}

fn forbidden_refusal(error: &Anomaly) -> Option<Reason> {
    Some(match error.kind {
        Kind::Forbidden(ForbiddenKind::FenceEnrolledCellMove) => Reason::FenceEnrolledCellMove(Empty {}),
        Kind::Forbidden(ForbiddenKind::NoStableActor) => Reason::NoStableActor(Empty {}),
        Kind::Forbidden(ForbiddenKind::ConfigurationDrift) => Reason::ConfigurationDrift(Empty {}),
        Kind::Forbidden(ForbiddenKind::GrantRootRotationNotAuthorized) => Reason::GrantRootRotationNotAuthorized(Empty {}),
        Kind::Forbidden(ForbiddenKind::ProtectedRowUnreadable) => Reason::ProtectedRowUnreadable(Empty {}),
        Kind::Forbidden(ForbiddenKind::ConstraintAboveWriter) => Reason::ConstraintAboveWriter(Empty {}),
        _ => return authority_refusal(error),
    })
}

fn authority_refusal(error: &Anomaly) -> Option<Reason> {
    Some(match error.kind {
        Kind::Forbidden(ForbiddenKind::PermissionDenied | ForbiddenKind::AuthenticationFailed | ForbiddenKind::NotOwner) => unauthorized(error),
        // An id that another birth holds says that a database exists. Only a caller that reaches it is told so, which the
        // lifecycle service judges.
        Kind::Forbidden(ForbiddenKind::OutOfScope | ForbiddenKind::IdTaken) => Reason::Forbidden(Empty {}),
        Kind::Forbidden(ForbiddenKind::ImmutableLineage) => Reason::ImmutableLineage(Empty {}),
        _ => return None,
    })
}

fn unknown_table(error: &Anomaly) -> Reason {
    let table = error.table().and_then(|table| rtdb_typed_model::model::TableName::try_from(table.to_owned()).ok());
    Reason::UnknownTable(UnknownTable { table: table.as_ref().map(crate::typed::table_to_wire) })
}

fn missing_refusal(error: &Anomaly) -> Option<Reason> {
    Some(match error.kind {
        Kind::NotFound(NotFoundKind::FounderUndeclared) => Reason::FounderUndeclared(Empty {}),
        Kind::NotFound(NotFoundKind::Table) => unknown_table(error),
        Kind::NotFound(NotFoundKind::KeyExpired) => Reason::KeyExpired(Empty {}),
        Kind::NotFound(NotFoundKind::IncompleteHistory) => Reason::IncompleteHistory(Empty {}),
        Kind::NotFound(NotFoundKind::NotRetained) => Reason::BasisRetired(Default::default()),
        Kind::NotFound(missing) if absent_database(missing) => Reason::Gone(Gone::default()),
        _ => return None,
    })
}

fn availability_refusal(error: &Anomaly) -> Option<Reason> {
    Some(match error.kind {
        Kind::Unavailable(UnavailableKind::KeyMissing) => Reason::KeyMissing(Empty {}),
        Kind::Unavailable(UnavailableKind::ReplicationDiffers) => Reason::ReplicationDiffers(Empty {}),
        Kind::Unavailable(UnavailableKind::VectorUncalibrated) => Reason::VectorUncalibrated(VectorUncalibrated {
            expected_calibration_bound: error.expected_calibration_bound(),
        }),
        _ => return None,
    })
}

/// The refusal that an anomaly names by its route or by a feature, whatever the leaf of its kind is.
fn early_refusal(error: &Anomaly) -> Option<Reason> {
    match anomaly_step::early(signs(error)) {
        Early::Moved => error.moved_to().map(|(pool, route_generation)| Reason::Moved(Moved { pool: pool.to_owned(), route_generation })),
        Early::Gone => Some(gone(error)),
        Early::NotSeat => Some(Reason::NotSeat(Empty {})),
        Early::NoWriter => Some(Reason::NotWriter(Empty {})),
        Early::ReservationDisabled => Some(Reason::ReservationDisabled(Empty {})),
        Early::Unsupported => Some(unsupported(error)),
        Early::ByLeaf => None,
    }
}

fn signs(error: &Anomaly) -> Signs {
    Signs {
        moved: error.moved_to().is_some(),
        gone: error.is_gone(),
        not_seat: error.is(&Kind::Route(RouteRefusal::NotSeat)),
        no_writer: error.is(&Kind::Route(RouteRefusal::NoWriter)),
        reservation_disabled: error.is(&Kind::Unsupported(rtdb_value::error::UnsupportedKind::ReservationDisabled)),
        unsupported: error.category() == AnomalyCategory::Unsupported,
    }
}

fn gone(error: &Anomaly) -> Reason {
    let cause = error.context.get("cause").and_then(|cause| cause.as_str()).map(str::as_bytes);
    let cause = if anomaly_step::names_cause(cause, "ended".as_bytes()) { GoneCause::Ended } else { GoneCause::Unspecified };
    Reason::Gone(Gone { cause: cause.into(), rescope: None, current_scope: scope_told(error) })
}

/// Names the feature of the anomaly's context, or else its code.
fn unsupported(error: &Anomaly) -> Reason {
    let feature = error.context.get("feature").and_then(|feature| feature.as_str());
    Reason::Unsupported(Unsupported { feature: feature.map_or_else(|| error.code.to_string(), str::to_owned) })
}

fn has_code(error: &Anomaly, name: &str) -> bool { anomaly_step::same_text(error.code.name.as_bytes(), name.as_bytes()) }

fn names_pins(error: &Anomaly) -> bool {
    anomaly_step::names_pins(
        rtdb_history::history_pin::refused_class(error).is_some(), rtdb_history::history_pin::refused_account(error).is_some(),
    )
}

fn limit_reason(error: &Anomaly, class: AnomalyLimit) -> Reason {
    let detail = refusal_step::limit(
        class, names_pins(error), has_code(error, rtdb_index::errors::VECTOR_WORK.name),
        has_code(error, rtdb_typed_model::errors::READ_PAGE_BYTES.name),
    );
    let (kind, limit) = match detail {
        Limit::Pins => return full_pins(error),
        Limit::Vector => return Reason::VectorWork(VectorWork {
            expected_calibration_bound: error.expected_calibration_bound(),
        }),
        Limit::Page => (LimitKind::PageBytes.into(), rtdb_typed_model::errors::max_page_bytes(error)),
        Limit::Deadlines => (LimitKind::RowDeadlines.into(), Some(anomaly_step::limit_told(rtdb_history::row_deadline::MAX_ROW_DEADLINES))),
        Limit::Series | Limit::Ordinary(AnomalyLimit::RowCount) =>
            (table::refused_limit_number(class), error.context.get("limit").and_then(|value| value.as_u64())),
        Limit::Ordinary(original) => (table::refused_limit_number(original), None),
    };
    Reason::LimitExceeded(LimitExceeded { kind, limit, feed_item: None })
}

/// The refusal of a pin whose class or account is full.
fn full_pins(error: &Anomaly) -> Reason {
    let account = rtdb_history::history_pin::refused_account(error);
    Reason::CapacityExceeded(CapacityExceeded {
        pin_class: anomaly_step::class_number(rtdb_history::history_pin::refused_class(error).map(|class| class.number())),
        pin_account: account.map(|account| account.to_vec().into()).unwrap_or_default(),
        ..CapacityExceeded::default()
    })
}

/// The refusal on authority. It names the grant root that was refused, if one was.
fn unauthorized(error: &Anomaly) -> Reason {
    let root = error.rejected_grant_root();
    let (root_version, current_root_version) = anomaly_step::root_versions(root.map(|root| (root.version, root.current_version)));
    Reason::Unauthorized(Unauthorized {
        root_id: root.map(|root| root.id.to_owned()),
        root_version,
        current_root_version,
        root_pool: root.and_then(|root| root.pool).map(str::to_owned),
        outside_footprint_audience: false,
        outside_pool_ceiling: false,
    })
}

fn wire_pool_need(need: PoolNeed) -> proto::refusal::PoolNotEmpty {
    use proto::refusal::pool_not_empty::Kind as Work;
    let kind = match need.work {
        PoolWork::Route => Work::Route,
        PoolWork::Attach => Work::Attach,
        PoolWork::Timer => Work::Timer,
        PoolWork::Segments => Work::Segments,
    };
    proto::refusal::PoolNotEmpty {
        kind: Some(kind.into()), database_id: need.database.map(|id| id.to_vec().into()),
        next_at_micros: need.next_at_micros, draining: Some(need.draining),
    }
}

fn wire_remedy(remedy: Remedy) -> proto::refusal::Remedy {
    let RemedyForm { repeat, cause, earliest_until_micros, greatest_position, least_position, greatest_retain_seconds, restore_id } =
        table::remedy_form(remedy);
    proto::refusal::Remedy {
        repeat, cause, earliest_until_micros, greatest_position, least_position, greatest_retain_seconds,
        restore_id: restore_id.map(|id| id.to_vec().into()),
    }
}

fn serving_scope(held: &HeldScope) -> ServingScope {
    let reference = ScopeRef { database_id: held.database.to_vec().into(), writer_epoch: held.writer_epoch };
    ServingScope::placed(reference, &held.pool, &held.cell)
}

fn scope_told(error: &Anomaly) -> Option<ServingScope> { error.held_scope().as_ref().map(serving_scope) }

fn wire_cut(database: [u8; 16], (position, time_micros): (Option<u64>, Option<i64>)) -> Cut {
    Cut { database_id: database.to_vec().into(), position, time_micros }
}

fn head_moved(error: &Anomaly) -> Option<Reason> {
    let head = error.moved_head()?;
    Some(Reason::HeadMoved(HeadMoved {
        head: Some(wire_cut(head.database, anomaly_step::cut_told(head.position, head.time_micros))),
        head_version: head.version,
        held: head.held.map(|held| SuspensionIdentity { scope: Some(serving_scope(&held.scope)), retry_key: held.retry_key.into() }),
    }))
}

fn suspended(error: &Anomaly) -> Option<Reason> {
    let scope = error.held_scope()?;
    let fence_cut = error.suspension_fence()
        .map(|(position, time_micros)| wire_cut(scope.database, anomaly_step::cut_told(position, time_micros)));
    Some(Reason::Suspended(Suspended { scope: Some(serving_scope(&scope)), fence_cut }))
}

fn cut_undone(error: &Anomaly) -> Option<Reason> {
    let undone = error.undone()?;
    let (marker, cap) = anomaly_step::restore_told(undone.marker, undone.cap, undone.cap_time_micros);
    Some(Reason::Undone(Undone {
        restored_marker: Some(wire_cut(undone.database, marker)), cap: Some(wire_cut(undone.database, cap)),
    }))
}

/// The refusal of a missing thing that names no more than its leaf.
pub fn absent_reason(missing: NotFoundKind) -> Reason {
    match missing {
        missing if absent_database(missing) => Reason::Gone(Gone::default()),
        NotFoundKind::CutRetired | NotFoundKind::NotRetained => Reason::BasisRetired(Default::default()),
        NotFoundKind::CutUnsealable | NotFoundKind::IncompleteHistory => Reason::IncompleteHistory(Empty {}),
        NotFoundKind::MissingObject => Reason::Unavailable(Empty {}),
        _ => Reason::InvalidRequest(proto::refusal::InvalidRequest {
            class: class_told(Kind::NotFound(missing).unapplied_class()), ..Default::default()
        }),
    }
}

/// The refusal of a conflict whose leaf names none. A request that may be repeated is `Busy`: called invalid, it would never be
/// asked again. So is one that lost the race for the head, which did nothing and is sent again as it is. An expected head that
/// was wrong is told with the one that stands.
fn conflict_reason(error: &Anomaly) -> Reason {
    let passes = matches!(error.kind.retry(), rtdb_value::error::Retry::Later);
    let head_moved = matches!(error.kind, Kind::Conflict(ConflictKind::HeadMoved));
    let structural = error.code == rtdb_domain::errors::TABLE_VERSIONS_MOVED;
    if anomaly_step::may_repeat(passes, head_moved, structural, error.remedy().is_some()) {
        return Reason::Busy(Busy { code: error.diagnostic_code().to_owned(), class: class_told(error.unapplied_class()) });
    }
    invalid_request(error)
}

/// The refusal of a request whose kind has no reason of its own. It states the class, and the fact that the error names.
fn invalid_request(error: &Anomaly) -> Reason {
    Reason::InvalidRequest(proto::refusal::InvalidRequest {
        remedy: error.remedy().map(wire_remedy), unread: None, class: class_told(error.unapplied_class()),
    })
}

/// Map an [`Anomaly`] to its typed refusal reason without losing structured anomaly fields.
pub fn reason_for_anomaly(error: &Anomaly) -> Reason {
    let fallback = match refusal_step::fallback(&error.kind) {
        Fallback::Busy(kind) => return busy_refusal(kind, error.diagnostic_code()),
        Fallback::Request(request) => request_fallback(error, request),
        Fallback::Gone => Reason::Gone(Gone::default()),
        Fallback::Unavailable => Reason::Unavailable(Empty {}),
        Fallback::Cancelled => Reason::Cancelled(Empty {}),
        Fallback::Internal => Reason::Internal(Empty {}),
    };
    non_busy_anomaly_refusal(error).unwrap_or(fallback)
}

fn request_fallback(error: &Anomaly, request: refusal_step::RequestFallback) -> Reason {
    use refusal_step::RequestFallback;
    match request {
        RequestFallback::Conflict => conflict_reason(error),
        RequestFallback::Incorrect => Reason::InvalidRequest(Default::default()),
        RequestFallback::Forbidden => Reason::Forbidden(Empty {}),
        RequestFallback::NotFound(missing) => absent_reason(missing),
        RequestFallback::Unsupported => Reason::Unsupported(Unsupported { feature: error.code.name.to_owned() }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::refusal::{OverloadDimension, reservation_stock_exhausted::Stock as WireReservationStock};
    use rtdb_value::error::{Code, HeldSuspension, MovedHead, Overload, ReservationStock, UnsupportedKind};

    #[test]
    fn terminal_publication_conflicts_keep_the_deciding_position() {
        for kind in [
            ConflictKind::PublicationAbandoned { position: 13, released_bytes: 17 },
            ConflictKind::StagedErased { position: 13, released_bytes: None },
            ConflictKind::StagedRestored { position: 13, cap: 9, released_bytes: 17 },
        ] {
            let error = Anomaly::from_code(Kind::Conflict(kind).code(), "ended");
            assert_eq!(anomaly_refusal(&error), Some(conflict(Some(Standing::Version(13)))));
        }
    }

    fn held_scope(database: [u8; 16]) -> HeldScope { HeldScope { database, writer_epoch: 9, pool: "p".into(), cell: "c".into() } }

    #[test]
    fn a_pool_that_is_still_needed_says_for_which_work() {
        use proto::refusal::{PoolNotEmpty, pool_not_empty::Kind as Work};

        let refusal = Anomaly::from_code(Kind::Conflict(ConflictKind::PoolNotEmpty).code(), "refused");
        let told = |error: &Anomaly| match reason_for_anomaly(error) {
            Reason::PoolNotEmpty(told) => told,
            other => panic!("{other:?}"),
        };
        assert_eq!(told(&refusal), PoolNotEmpty::default(), "an earlier build names nothing, and the kind is absent");
        for (work, kind) in [
            (PoolWork::Route, Work::Route), (PoolWork::Attach, Work::Attach), (PoolWork::Timer, Work::Timer),
            (PoolWork::Segments, Work::Segments),
        ] {
            let need = PoolNeed { work, database: Some([7; 16]), next_at_micros: Some(9_000), draining: true };
            let named = PoolNotEmpty {
                kind: Some(kind.into()), database_id: Some(vec![7; 16].into()), next_at_micros: Some(9_000), draining: Some(true),
            };
            assert_eq!(told(&need.on(refusal.clone())), named);
            assert_eq!(told(&PoolNeed::without_database(need.on(refusal.clone()))), PoolNotEmpty { database_id: None, ..named });
        }
    }

    #[test]
    fn invalid_predicate_preserves_cause_through_status() {
        use prost::Message;
        let error = Anomaly::from_code(rtdb_typed_model::errors::INVALID_PREDICATE, "bounded read rejected");
        let refusal = proto::Refusal::new(reason_for_anomaly(&error), proto::RefusalEffect::NotApplied);
        let status = rtdb_wire::status::Status::with_details(rtdb_wire::status::Code::InvalidArgument, "outer message", refusal.encode_to_vec().into());
        let cause = proto::refusal::InvalidPredicateDetail::from_status(status);
        assert_eq!(cause.code, error.code.name);
        assert_eq!(cause.detail, "bounded read rejected");
    }

    #[test]
    fn row_window_is_a_kind_independent_of_diagnostics() {
        let row = rtdb_value::errors::ROW_PAGE_UNBOUNDED;
        let error = Anomaly::from_code(row.clone(), "invalid predicate");
        let decoded = rtdb_wire::error_codec::decode_anomaly(&rtdb_wire::error_codec::encode_anomaly(&error));
        assert_eq!(decoded.code, error.code);
        assert!(matches!(reason_for_anomaly(&decoded), Reason::RowPageUnbounded(_)));
        let name_only = Code::new(row.name, Kind::Incorrect(IncorrectKind::InvalidPredicate));
        assert!(matches!(reason_for_anomaly(&Anomaly::from_code(name_only, row.name)), Reason::InvalidPredicate(_)));
    }

    #[test]
    fn data_replies_preserve_absence_floor_and_native_budget() {
        let reason = |kind: Kind| reason_for_anomaly(&Anomaly::from_code(kind.code(), "refused"));
        assert!(matches!(reason(Kind::Unavailable(UnavailableKind::KeyMissing)), Reason::KeyMissing(_)));
        assert!(matches!(reason(Kind::Unavailable(UnavailableKind::SegmentExpired)), Reason::Unavailable(_)));
        assert!(matches!(reason(Kind::Conflict(ConflictKind::GenerationBelowFloor)),
            Reason::GenerationBelowFloor(floor) if floor == Default::default()));
        // Unrun.
        use proto::refusal::StorageRefusal::{GuardConflict, Unspecified};
        for (later, class) in [
            (ConflictKind::ReadExpired, Unspecified), (ConflictKind::OptimisticConflict, GuardConflict),
            (ConflictKind::SerializationFailure, GuardConflict),
        ] {
            let code = Kind::Conflict(later.clone()).name().to_owned();
            assert_eq!(reason(Kind::Conflict(later)), Reason::Busy(Busy { code, class: class.into() }));
        }
        assert!(matches!(reason(Kind::Conflict(ConflictKind::Conflict)), Reason::InvalidRequest(_)));
        for class in [AnomalyLimit::MemoryBudget, AnomalyLimit::Configuration, AnomalyLimit::Program,
            AnomalyLimit::MessageSize, AnomalyLimit::RequestSize, AnomalyLimit::QuerySpill, AnomalyLimit::KeySize,
            AnomalyLimit::RowCount, AnomalyLimit::RecordSize, AnomalyLimit::BatchSize, AnomalyLimit::RowDeadlines, AnomalyLimit::SeriesBytes,
            AnomalyLimit::PinRead, AnomalyLimit::PinDurable, AnomalyLimit::PinSystem, AnomalyLimit::PinAccount] {
            let number = table::refused_limit_number(class);
            assert_eq!(table::refused_limit_of(number), Some(class));
            assert_eq!(format!("{:?}", LimitKind::try_from(number).unwrap()), format!("{class:?}"), "the table and the schema give one name");
            match reason(Kind::Incorrect(IncorrectKind::LimitExceeded(class))) {
                Reason::LimitExceeded(bound) => assert_eq!(table::refused_limit_of(bound.kind), Some(class)),
                Reason::CapacityExceeded(capacity) => assert!(capacity.pin_class != 0 || !capacity.pin_account.is_empty()),
                other => panic!("Lost {class:?} in {other:?}"),
            }
        }
    }

    #[test]
    fn only_a_database_that_is_absent_is_refused_gone() {
        let reason = |kind: NotFoundKind| reason_for_anomaly(&Anomaly::from_code(Kind::NotFound(kind).code(), "refused"));
        for kind in [NotFoundKind::Database, NotFoundKind::NoHead] {
            assert!(matches!(reason(kind), Reason::Gone(_)), "{kind:?}");
        }
        for kind in [NotFoundKind::NotFound, NotFoundKind::FounderUndeclared, NotFoundKind::FenceRebuildUnknown, NotFoundKind::Table,
            NotFoundKind::MissingObject, NotFoundKind::KeyExpired, NotFoundKind::CutRetired, NotFoundKind::NotRetained,
            NotFoundKind::CutUnsealable, NotFoundKind::IncompleteHistory] {
            assert!(!matches!(reason(kind), Reason::Gone(_)), "{kind:?}");
        }
        assert!(matches!(reason(NotFoundKind::MissingObject), Reason::Unavailable(_)), "a missing object may only be out of reach");
        assert!(matches!(reason(NotFoundKind::NotRetained), Reason::BasisRetired(_)));
    }

    const CAPABILITY_REFUSED: Code = Code::new("rtdb.auth/workload-grant", Kind::Forbidden(ForbiddenKind::PermissionDenied));
    const CLAIMED_ID_TAKEN: Code = Code::new("rtdb.multi/claimed-id-taken", Kind::Forbidden(ForbiddenKind::IdTaken));
    const ERASE_FAMILY: Code = Code::new("rtdb/erase-family", Kind::Unsupported(UnsupportedKind::Unsupported));
    const FRAME_UNAVAILABLE: Code = Code::new("rtdb.adapter/frame-unavailable", Kind::NotFound(NotFoundKind::IncompleteHistory));
    const IDEMPOTENCY_KEY: Code = Code::new("rtdb/idempotency-key", Kind::Conflict(ConflictKind::KeyConflict));
    const KEY_EXPIRED: Code = Code::new("rtdb/key-expired", Kind::NotFound(NotFoundKind::KeyExpired));
    const NO_WRITER: Code = Code::new("rtdb/no-writer", Kind::Route(RouteRefusal::NoWriter));
    const PIN_CONFLICT: Code = Code::new("rtdb/pin-conflict", Kind::Incorrect(IncorrectKind::PinConflict));
    const PIN_OUT_OF_WINDOW: Code = Code::new("rtdb/pin-out-of-window", Kind::Incorrect(IncorrectKind::OutOfWindow));
    const PIPELINE_FULL: Code = Code::new("rtdb/pipeline-full", Kind::Busy(rtdb_value::error::BusyKind::Busy));
    const ROW_DEADLINE_EDIT: Code = Code::new("rtdb.adapter/row-deadline-edit", Kind::Incorrect(IncorrectKind::Invalid));
    const ROW_DEADLINE_LIMIT: Code = Code::new("rtdb.adapter/row-deadline-limit", Kind::Incorrect(IncorrectKind::LimitExceeded(AnomalyLimit::RowDeadlines)));
    const WRITER_QUARANTINED: Code = Code::new("rtdb/writer-quarantined", Kind::Conflict(ConflictKind::Quarantined));

    #[test]
    fn quarantine_has_its_own_definite_refusal() {
        let error = Anomaly::from_code(WRITER_QUARANTINED, "quarantined");
        assert_eq!(anomaly_refusal(&error), Some(Reason::WriterQuarantined(Empty {})));
    }

    #[test]
    fn cut_undone_anomaly_maps_to_typed_undone_refusal() {
        let database = [9; 16];
        let error = Anomaly::cut_undone(database, 12, 5, Some(500));
        let id = bytes::Bytes::copy_from_slice(&database);
        assert_eq!(anomaly_refusal(&error), Some(Reason::Undone(Undone {
            restored_marker: Some(Cut { database_id: id.clone(), position: Some(12), time_micros: Some(500) }),
            cap: Some(Cut { database_id: id.clone(), position: Some(5), time_micros: Some(500) }),
        })));
        let at_genesis = Anomaly::cut_undone(database, 7, 0, Some(999));
        assert_eq!(anomaly_refusal(&at_genesis), Some(Reason::Undone(Undone {
            restored_marker: Some(Cut { database_id: id.clone(), position: Some(7), time_micros: None }),
            cap: Some(Cut { database_id: id, position: Some(0), time_micros: None }),
        })));
    }

    #[test]
    fn adapter_refusals_preserve_retry_conflict_and_missing_cut_evidence() {
        let conflict = Anomaly::from_code(IDEMPOTENCY_KEY, "");
        assert_eq!(
            anomaly_refusal(&conflict),
            Some(Reason::KeyConflict(Empty {}))
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::from_code(KEY_EXPIRED, "")),
            Some(Reason::KeyExpired(Empty {}))
        );

        let missing = Anomaly::from_code(FRAME_UNAVAILABLE, "");
        assert_eq!(
            anomaly_refusal(&missing),
            Some(Reason::IncompleteHistory(Empty {}))
        );
    }

    #[test]
    fn a_suspended_anomaly_names_its_scope_and_its_fence_once_decided() {
        let database = [7; 16];
        let suspended = |fence| Anomaly::suspended(&held_scope(database), fence);
        let decided = suspended(Some((40, Some(4_000))));
        assert_eq!(anomaly_refusal(&decided), Some(Reason::Suspended(Suspended {
            scope: Some(ServingScope::placed(ScopeRef { database_id: bytes::Bytes::copy_from_slice(&database), writer_epoch: 9 }, "p", "c")),
            fence_cut: Some(Cut { database_id: bytes::Bytes::copy_from_slice(&database), position: Some(40), time_micros: Some(4_000) }),
        })));
        let deciding = suspended(None);
        let Some(Reason::Suspended(undecided)) = anomaly_refusal(&deciding) else { panic!("a suspension being decided is Suspended") };
        assert_eq!(undecided.fence_cut, None, "no fence before the suspension is decided");
        let unfenced_genesis = suspended(Some((0, None)));
        let Some(Reason::Suspended(at_zero)) = anomaly_refusal(&unfenced_genesis) else { panic!("Suspended") };
        assert_eq!(at_zero.fence_cut.map(|cut| (cut.position, cut.time_micros)), Some((Some(0), None)));
    }

    #[test]
    fn a_head_moved_anomaly_carries_cut_version_and_suspension_identity() {
        let database = [7; 16];
        let moved = Anomaly::head_moved(&MovedHead {
            database, position: 12, time_micros: Some(1_200), version: 15,
            held: Some(HeldSuspension { scope: held_scope(database), retry_key: vec![3; 16] }),
        });
        assert_eq!(anomaly_refusal(&moved), Some(Reason::HeadMoved(HeadMoved {
            head: Some(Cut { database_id: bytes::Bytes::copy_from_slice(&database), position: Some(12), time_micros: Some(1_200) }),
            head_version: 15,
            held: Some(SuspensionIdentity {
                retry_key: bytes::Bytes::from_static(&[3; 16]),
                scope: Some(ServingScope::placed(ScopeRef { database_id: bytes::Bytes::copy_from_slice(&database), writer_epoch: 9 }, "p", "c")),
            }),
        })));
        let unsuspended = Anomaly::head_moved(&MovedHead { database, position: 0, time_micros: None, version: 2, held: None });
        assert_eq!(anomaly_refusal(&unsuspended), Some(Reason::HeadMoved(HeadMoved {
            head: Some(Cut { database_id: bytes::Bytes::copy_from_slice(&database), position: Some(0), time_micros: None }),
            head_version: 2,
            held: None,
        })));
        let raced = Anomaly::from_code(Code::new("rtdb/head-moved", Kind::Conflict(ConflictKind::HeadMoved)), "another seal won");
        assert_eq!(anomaly_refusal(&raced), None);
        assert!(matches!(reason_for_anomaly(&raced), Reason::Busy(busy) if busy.code == "rtdb/head-moved"));
        let outdated = raced.with_remedy(Remedy::LastCommitOutdated);
        assert!(matches!(reason_for_anomaly(&outdated), Reason::InvalidRequest(request) if request.remedy.is_some()));
    }

    #[test]
    fn adapter_refusals_name_the_overload_dimension_gone_and_not_writer() {
        for (overload, dimension) in [
            (Overload::AwakeState, OverloadDimension::AwakeState),
            (Overload::WakesInFlight, OverloadDimension::WakesInFlight),
            (Overload::Forks, OverloadDimension::Forks),
            (Overload::Connections, OverloadDimension::Connections),
            (Overload::ShareStreams, OverloadDimension::ShareStreams),
            (Overload::ShareBytes, OverloadDimension::ShareBytes),
            (Overload::UnpublishedBytes, OverloadDimension::UnpublishedBytes),
            (Overload::CompactionBacklog, OverloadDimension::CompactionBacklog),
            (Overload::IoLane, OverloadDimension::IoLane),
            (Overload::Erase, OverloadDimension::Erase),
            (Overload::Pins, OverloadDimension::Pins),
            (Overload::WatchSessionBytes, OverloadDimension::WatchSessionBytes),
            (Overload::ChangeFeedBytes, OverloadDimension::ChangeFeedBytes),
        ] {
            assert_ne!(dimension, OverloadDimension::Unspecified);
            assert_eq!(
                anomaly_refusal(&Anomaly::overloaded(overload, "full")),
                Some(Reason::Overloaded(Overloaded {
                    dimension: dimension.into()
                }))
            );
            assert_eq!(
                anomaly_refusal(&Anomaly {
                    kind: Kind::Busy(rtdb_value::error::BusyKind::Busy),
                    code: rtdb_value::error::Code::new(overload.code(), Kind::Busy(rtdb_value::error::BusyKind::Busy)),
                    message: Some("busy, not an overload".into()),
                    context: Default::default(),
                    diagnostics: Default::default(),
                }),
                Some(Reason::Busy(Busy { code: overload.code().to_owned(), ..Default::default() }))
            );
            let name = dimension
                .as_str_name()
                .trim_start_matches("OVERLOAD_DIMENSION_");
            assert_eq!(
                overload.code(),
                format!(
                    "rtdb/overloaded-{}",
                    name.to_ascii_lowercase().replace('_', "-")
                )
            );
        }
        assert_eq!(
            anomaly_refusal(&Anomaly::gone("ended")),
            Some(Reason::Gone(Gone {
                cause: GoneCause::Unspecified.into(),
                rescope: None,
                current_scope: None,
            }))
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::moved("b", 2)),
            Some(Reason::Moved(Moved { pool: "b".into(), route_generation: 2 })),
            "a moved database is refused Moved with the route's pool and generation, never Gone"
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::gone("moved").with_context("pool", "b".into())),
            Some(Reason::Gone(Gone {
                cause: GoneCause::Unspecified.into(),
                rescope: None,
                current_scope: None,
            })),
            "context names no pool"
        );
        assert_eq!(
            anomaly_refusal(
                &Anomaly::from_code(ERASE_FAMILY, "later")
                    .with_context("feature", "erase.family".into())
            ),
            Some(Reason::Unsupported(Unsupported {
                feature: "erase.family".into()
            }))
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::from_code(CLAIMED_ID_TAKEN, "")),
            Some(Reason::Forbidden(Empty {}))
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::from_code(CAPABILITY_REFUSED, "")),
            Some(Reason::Unauthorized(Default::default()))
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::from_code(PIN_OUT_OF_WINDOW, "")),
            Some(Reason::OutOfWindow(OutOfWindow::default()))
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::from_code(PIN_CONFLICT, "")),
            Some(Reason::PinConflict(Empty {}))
        );
        let no_writer = Anomaly::from_code(NO_WRITER, "elsewhere");
        assert_eq!(
            anomaly_refusal(&no_writer),
            Some(Reason::NotWriter(Empty {}))
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::from_code(PIPELINE_FULL, "")),
            Some(Reason::Busy(Busy { code: PIPELINE_FULL.name.to_owned(), ..Default::default() }))
        );
    }

    #[test]
    fn a_pin_that_ends_too_early_names_the_earliest_end_and_stays_an_invalid_request_to_an_older_client() {
        use prost::Message as _;
        use rtdb_history::history_pin::expiry_refusal;
        use rtdb_value::timestamp::Timestamp;

        let late = expiry_refusal(Timestamp(20), Some(rtdb_domain::lapse::WitnessedLower::from_persisted_widened(Timestamp(50))));
        let expected = proto::refusal::InvalidRequest {
            remedy: Some(proto::refusal::Remedy {
                repeat: proto::refusal::remedy::Repeat::WithOtherValues.into(),
                cause: proto::refusal::remedy::Cause::PinEndTooEarly.into(),
                earliest_until_micros: Some(51), ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(reason_for_anomaly(&late), Reason::InvalidRequest(expected.clone()));
        Empty::decode(expected.encode_to_vec().as_slice()).unwrap();
        assert_eq!(proto::refusal::InvalidRequest::decode(Empty {}.encode_to_vec().as_slice()).unwrap(), Default::default());
    }

    #[test]
    fn an_invalid_request_says_whether_the_same_request_may_be_sent_again() {
        use proto::refusal::remedy::{Cause, Repeat};

        let refusal = Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "refused");
        let told = |error: &Anomaly| match reason_for_anomaly(error) {
            Reason::InvalidRequest(request) => request.remedy,
            other => panic!("expected an invalid request: {other:?}"),
        };
        assert_eq!(told(&refusal), None);
        for (remedy, repeat, cause, greatest, least) in [
            (Remedy::PinSettled, Repeat::AsItIs, Cause::PinSettled, None, None),
            (Remedy::PageTokenExpired, Repeat::WithOtherValues, Cause::PageTokenExpired, None, None),
            (Remedy::CutPastHead { greatest: None }, Repeat::AsItIs, Cause::CutPastHead, None, None),
            (Remedy::CutPastHead { greatest: Some(8) }, Repeat::AsItIs, Cause::CutPastHead, Some(8), None),
            (Remedy::RestorePastHead { greatest: 8 }, Repeat::WithOtherValues, Cause::RestorePastHead, Some(8), None),
            (Remedy::LastCommitOutdated, Repeat::WithOtherValues, Cause::LastCommitOutdated, None, None),
            (Remedy::CutBeforeFloor { floor: 9 }, Repeat::WithOtherValues, Cause::CutBeforeFloor, None, Some(9)),
            (Remedy::KeyFromFuture, Repeat::AsItIs, Cause::KeyFromFuture, None, None),
            (Remedy::CursorUnusable, Repeat::WithOtherValues, Cause::CursorUnusable, None, None),
            (Remedy::PredecessorMoved, Repeat::AsItIs, Cause::PredecessorMoved, None, None),
            (Remedy::BoundLowered, Repeat::WithOtherValues, Cause::BoundLowered, None, None),
        ] {
            assert_eq!(told(&refusal.clone().with_remedy(remedy)), Some(proto::refusal::Remedy {
                repeat: repeat.into(), cause: cause.into(),
                greatest_position: greatest, least_position: least, ..Default::default()
            }));
        }
        for restore in [None, Some([7; 32])] {
            assert_eq!(told(&refusal.clone().with_remedy(Remedy::HoldsOverRestore { restore })), Some(proto::refusal::Remedy {
                repeat: Repeat::WithOtherValues.into(), cause: Cause::HoldsOverRestore.into(),
                restore_id: restore.map(|id| id.to_vec().into()), ..Default::default()
            }));
        }
        assert_eq!(told(&refusal.with_remedy(Remedy::RetentionTooLong { greatest_seconds: 60 })), Some(proto::refusal::Remedy {
            repeat: Repeat::WithOtherValues.into(), cause: Cause::RetentionTooLong.into(), greatest_retain_seconds: Some(60),
            ..Default::default()
        }));
    }

    #[test]
    fn reservation_stock_refusal_is_distinct_from_an_ordered_bound() {
        use rtdb_value::error::ReservationStockExhaustion;

        let kind = Kind::Conflict(ConflictKind::ReservationStockExhausted(ReservationStockExhaustion {
            stock: ReservationStock::LeaseTime,
        }));
        let error = Anomaly::from_code(kind.code(), "Reservation stock exhausted");
        assert_eq!(anomaly_refusal(&error), Some(Reason::ReservationStockExhausted(ReservationStockExhausted {
            stock: WireReservationStock::LeaseTime.into(),
        })));
    }

    #[test]
    fn limit_anomalies_produce_typed_limit_exceeded_instead_of_unsupported_strings() {
        assert_eq!(
            anomaly_refusal(&Anomaly::from_code(Kind::Incorrect(IncorrectKind::LimitExceeded(AnomalyLimit::RowCount)).code(), "limit").with_context("limit", 42u64.into())),
            Some(Reason::LimitExceeded(LimitExceeded {
                kind: LimitKind::RowCount.into(),
                limit: Some(42),
                feed_item: None,
            }))
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::from_code(Kind::Incorrect(IncorrectKind::LimitExceeded(AnomalyLimit::SeriesBytes)).code(), "limit").with_context("limit", 123u64.into())),
            Some(Reason::LimitExceeded(LimitExceeded {
                kind: LimitKind::SeriesBytes.into(),
                limit: Some(123),
                feed_item: None,
            }))
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::from_code(ROW_DEADLINE_LIMIT, "limit")),
            Some(Reason::LimitExceeded(LimitExceeded {
                kind: LimitKind::RowDeadlines.into(),
                limit: Some(8),
                feed_item: None,
            }))
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::from_code(ROW_DEADLINE_EDIT, "stale")),
            Some(Reason::InvalidRequest(Default::default()))
        );
        assert_eq!(
            anomaly_refusal(&Anomaly::from_code(ROW_DEADLINE_EDIT, "limit").with_context("kind", "limit".into())),
            Some(Reason::InvalidRequest(Default::default())),
            "the context fills a payload; it never chooses the refusal"
        );
    }

    #[test]
    fn vector_calibration_refusal_carries_only_a_diagnosed_bound() {
        let error = Anomaly::from_code(rtdb_index::errors::VECTOR_UNCALIBRATED, "calibration required");
        assert_eq!(anomaly_refusal(&error), Some(Reason::VectorUncalibrated(VectorUncalibrated {
            expected_calibration_bound: None,
        })));
        assert_eq!(anomaly_refusal(&error.with_expected_calibration_bound(0.25)), Some(Reason::VectorUncalibrated(VectorUncalibrated {
            expected_calibration_bound: Some(0.25),
        })));
    }

    #[test]
    fn vector_work_refusal_carries_a_continuations_diagnosed_bound() {
        let error = Anomaly::from_code(rtdb_index::errors::VECTOR_WORK, "continuation exceeds the certified window");
        assert_eq!(anomaly_refusal(&error), Some(Reason::VectorWork(VectorWork { expected_calibration_bound: None })));
        assert_eq!(anomaly_refusal(&error.with_expected_calibration_bound(0.25)),
            Some(Reason::VectorWork(VectorWork { expected_calibration_bound: Some(0.25) })));
    }

    #[test]
    fn each_decision_leaf_names_its_refusal_whatever_the_code_text() {
        let database = [4; 16];
        let cases = [
            (Kind::Conflict(ConflictKind::Fenced), Reason::Fenced(Fenced { epoch: Some(3) })),
            (Kind::Conflict(ConflictKind::NameTaken), Reason::NameTaken(NameTaken { name: "orders".into() })),
            (Kind::Conflict(ConflictKind::ForkReservationMissing), Reason::ForkReservationMissing(Empty {})),
            (Kind::Conflict(ConflictKind::ForkAttachSelected), Reason::ForkAttachSelected(Empty {})),
            (Kind::Conflict(ConflictKind::ForkDiscardSelected), Reason::ForkDiscardSelected(Empty {})),
            (Kind::Conflict(ConflictKind::ForkIdSpent), Reason::ForkIdSpent(Empty {})),
            (Kind::Conflict(ConflictKind::BirthEndedUnborn), Reason::BirthEndedUnborn(Empty {})),
            (Kind::Conflict(ConflictKind::BirthPoolUncovered), Reason::BirthPoolUncovered(Empty {})),
            (Kind::Busy(rtdb_value::error::BusyKind::NoBirthPool), Reason::NoBirthPool(Empty {})),
            (Kind::Unavailable(UnavailableKind::ReplicationDiffers), Reason::ReplicationDiffers(Empty {})),
            (Kind::Fault(FaultKind::UnrecordableDecision), Reason::UnrecordableDecision(Empty {})),
            (Kind::Conflict(ConflictKind::RestoreGivenUp), Reason::RestoreGivenUp(Empty {})),
            (Kind::Conflict(ConflictKind::Erased { unit: b"subject".to_vec() }), Reason::Erased(Erased { mutation_index: None, unit: b"subject".to_vec().into() })),
            (Kind::Conflict(ConflictKind::Expired), Reason::Expired(Expired { mutation_index: None })),
            (Kind::Conflict(ConflictKind::RowAbsent), Reason::RowAbsent(RowAbsent { mutation_index: None })),
            (Kind::Interrupted(InterruptedKind::Withdrawn), Reason::Withdrawn(Empty {})),
            (Kind::Conflict(ConflictKind::CapacityExceeded), Reason::CapacityExceeded(CapacityExceeded::default())),
            (Kind::Conflict(ConflictKind::PoolNotEmpty), Reason::PoolNotEmpty(Default::default())),
            (Kind::Conflict(ConflictKind::PoolClosed), Reason::PoolClosed(Empty {})),
            (Kind::NotFound(NotFoundKind::Table), Reason::UnknownTable(UnknownTable { table: None })),
            (Kind::Conflict(ConflictKind::AssertFailed), Reason::AssertFailed(Default::default())),
            (Kind::Unsupported(UnsupportedKind::ReservationDisabled), Reason::ReservationDisabled(Empty {})),
            (Kind::Incorrect(IncorrectKind::InvalidPredicate), Reason::InvalidPredicate(proto::refusal::InvalidPredicateDetail { code: "rtdb.test/any-text".into(), detail: String::new() })),
            (Kind::Incorrect(IncorrectKind::MemberIpv4), Reason::MemberIpv4(Empty {})),
            (Kind::Incorrect(IncorrectKind::UnitIdTooShort), Reason::UnitIdTooShort(Empty {})),
            (Kind::Incorrect(IncorrectKind::InvalidReadWitness), Reason::InvalidReadWitness(Default::default())),
            (Kind::Incorrect(IncorrectKind::RowPageUnbounded), Reason::RowPageUnbounded(Empty {})),
            (Kind::Incorrect(IncorrectKind::ErasedAggregateField), Reason::ErasedAggregateField(Empty {})),
            (Kind::Forbidden(ForbiddenKind::ImmutableLineage), Reason::ImmutableLineage(Empty {})),
            (Kind::Forbidden(ForbiddenKind::ProtectedRowUnreadable), Reason::ProtectedRowUnreadable(Empty {})),
            (Kind::Forbidden(ForbiddenKind::ConstraintAboveWriter), Reason::ConstraintAboveWriter(Empty {})),
        ];
        for (kind, reason) in cases {
            let error = Anomaly::from_code(Code::new("rtdb.test/any-text", kind.clone()), "")
                .with_epoch_in_force(3).with_taken_name("orders");
            assert_eq!(anomaly_refusal(&error), Some(reason), "{kind:?}");
        }
        let stale = Anomaly::from_code(Code::new("rtdb.test/any-text", Kind::Conflict(ConflictKind::WriterEpochStale)), "")
            .with_held_scope(&held_scope(database));
        assert_eq!(anomaly_refusal(&stale), Some(Reason::WriterEpochStale(WriterEpochStale {
            current_scope: Some(ServingScope::placed(ScopeRef { database_id: bytes::Bytes::copy_from_slice(&database), writer_epoch: 9 }, "p", "c")),
        })));
        for text in [rtdb_value::error::ADAPTER_FENCED, "rtdb/name-taken", "rtdb/unknown-table", "rtdb/writer-quarantined"] {
            let plain = Anomaly::from_code(Code::new(text, Kind::Conflict(ConflictKind::Conflict)), "");
            assert_eq!(anomaly_refusal(&plain), None, "{text}: the code text selects nothing");
        }
    }
}
