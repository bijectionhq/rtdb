//! The adapter refusals a route's anomaly names (Logkeeper endgame SPEC §11.1 and §9.2).

use rtdb_history::history_pin::{earliest_until, latest_until};
use rtdb_value::error::{
    Anomaly, AnomalyCategory, BusyKind, ConflictKind, FaultKind, ForbiddenKind, HeldScope, IncorrectKind, Kind, LimitKind as AnomalyLimit, NotFoundKind,
    InterruptedKind, Overload, PoolNeed, PoolWork, PublicationMoveCause, Remedy as NativeRemedy, Repeat as NativeRepeat, ReservationStock, RouteRefusal, UnavailableKind,
};

use crate::data::v1 as proto;
use proto::{
    Cut, Empty, ScopeRef, ServingScope, SuspensionIdentity,
    refusal::{
        Busy, CapacityExceeded, Duplicate, Erased, Expired, Fenced, Gone, GoneCause, GrantRootRotationStale, HeadMoved, LimitExceeded, LimitKind, Moved, NameTaken, OutOfWindow,
        OverloadDimension, Overloaded, Reason, RowAbsent, Suspended, Undone, UnknownTable, Unsupported,
        Unauthorized, VectorUncalibrated, VectorWork, WriterEpochStale, ReservationStockExhausted,
        reservation_stock_exhausted::Stock as WireReservationStock,
    },
};

impl proto::refusal::InvalidPredicateDetail {
    pub fn from_anomaly(error: &Anomaly) -> Self {
        Self { code: error.diagnostic_code().to_owned(), detail: error.message.clone().unwrap_or_default() }
    }

    pub fn from_status(status: tonic::Status) -> Self {
        if let Ok(Some(proto::Refusal { reason: Some(Reason::InvalidPredicate(cause)), .. })) = super::decode_refusal(&status) {
            return cause;
        }
        Self { code: rtdb_typed::errors::INVALID_PREDICATE.name.to_owned(), detail: status.message().to_owned() }
    }
}

impl From<AnomalyLimit> for LimitKind {
    fn from(class: AnomalyLimit) -> Self {
        match class {
            AnomalyLimit::MemoryBudget => Self::MemoryBudget,
            AnomalyLimit::Configuration => Self::Configuration,
            AnomalyLimit::Program => Self::Program,
            AnomalyLimit::MessageSize => Self::MessageSize,
            AnomalyLimit::RequestSize => Self::RequestSize,
            AnomalyLimit::QuerySpill => Self::QuerySpill,
            AnomalyLimit::BatchSize => Self::BatchSize,
            AnomalyLimit::KeySize => Self::KeySize,
            AnomalyLimit::RowCount => Self::RowCount,
            AnomalyLimit::RecordSize => Self::RecordSize,
            AnomalyLimit::RowDeadlines => Self::RowDeadlines,
            AnomalyLimit::SeriesBytes => Self::SeriesBytes,
            AnomalyLimit::PinRead => Self::PinRead,
            AnomalyLimit::PinDurable => Self::PinDurable,
            AnomalyLimit::PinSystem => Self::PinSystem,
            AnomalyLimit::PinAccount => Self::PinAccount,
        }
    }
}

impl LimitKind {
    /// Protocol-only bounds have no corresponding native budget.
    pub fn native(self) -> Option<AnomalyLimit> {
        Some(match self {
            Self::MemoryBudget => AnomalyLimit::MemoryBudget,
            Self::Configuration => AnomalyLimit::Configuration,
            Self::Program => AnomalyLimit::Program,
            Self::MessageSize => AnomalyLimit::MessageSize,
            Self::RequestSize => AnomalyLimit::RequestSize,
            Self::QuerySpill => AnomalyLimit::QuerySpill,
            Self::BatchSize => AnomalyLimit::BatchSize,
            Self::KeySize => AnomalyLimit::KeySize,
            Self::RowCount => AnomalyLimit::RowCount,
            Self::RecordSize => AnomalyLimit::RecordSize,
            Self::RowDeadlines => AnomalyLimit::RowDeadlines,
            Self::SeriesBytes => AnomalyLimit::SeriesBytes,
            Self::PinRead => AnomalyLimit::PinRead,
            Self::PinDurable => AnomalyLimit::PinDurable,
            Self::PinSystem => AnomalyLimit::PinSystem,
            Self::PinAccount => AnomalyLimit::PinAccount,
            Self::Unspecified | Self::Deadlines | Self::PageBytes | Self::WatchFrameBytes
            | Self::CapabilityChainBytes | Self::PageSize | Self::FeedKeyBytes | Self::CallerLabelBytes
            | Self::FeedIntervals | Self::SplitChildren | Self::ReadRequestBytes => return None,
        })
    }
}

fn overload_dimension(dimension: Overload) -> OverloadDimension {
    match dimension {
        Overload::AwakeState => OverloadDimension::AwakeState,
        Overload::WakesInFlight => OverloadDimension::WakesInFlight,
        Overload::Forks => OverloadDimension::Forks,
        Overload::Connections => OverloadDimension::Connections,
        Overload::ShareStreams => OverloadDimension::ShareStreams,
        Overload::ShareBytes => OverloadDimension::ShareBytes,
        Overload::UnpublishedBytes => OverloadDimension::UnpublishedBytes,
        Overload::CompactionBacklog => OverloadDimension::CompactionBacklog,
        Overload::IoLane => OverloadDimension::IoLane,
        Overload::Erase => OverloadDimension::Erase,
        Overload::Pins => OverloadDimension::Pins,
        Overload::WatchSessionBytes => OverloadDimension::WatchSessionBytes,
        Overload::ChangeFeedBytes => OverloadDimension::ChangeFeedBytes,
    }
}

pub fn busy_refusal(kind: BusyKind, code: &str) -> Reason {
    match kind {
        BusyKind::Overloaded(dimension) => Reason::Overloaded(Overloaded { dimension: overload_dimension(dimension).into() }),
        BusyKind::SpanBusy => Reason::SpanBusy(Empty {}),
        BusyKind::NoBirthPool => Reason::NoBirthPool(Empty {}),
        BusyKind::StagingExhausted => Reason::StagingExhausted(Empty {}),
        BusyKind::ErasureBehind => Reason::ErasureBehind(Empty {}),
        BusyKind::EraseStagingHeld => Reason::EraseStagingHeld(Empty {}),
        BusyKind::ErasureFenced => Reason::ErasureFenced(Empty {}),
        BusyKind::Busy
        | BusyKind::ResourceExhausted
        | BusyKind::BasisAhead
        | BusyKind::ErasurePending
        | BusyKind::FlushPressure
        | BusyKind::LogFull
        | BusyKind::NeedReads
        | BusyKind::UncertifiedCoverage
        | BusyKind::ParkUnsettled
        | BusyKind::FencesUnenrolled
        | BusyKind::FenceRegistersUnavailable
        | BusyKind::FenceRegisterBehind
        | BusyKind::FenceRegisterRebuilt
        | BusyKind::FenceCensusUnsettled => Reason::Busy(Busy { code: code.to_owned() }),
    }
}

/// The typed refusal for an anomaly a route raised before any effect, chosen by its kind.
/// Busy uses its dedicated arm or carries its code; overload names the dimension its kind carries.
/// `Gone` is for a gone route and for a database that its own record says is absent ([`absent_database`]), `NotWriter` is for a node without the
/// writer epoch, `Unsupported` for any unsupported anomaly, naming its `feature` context or else its code, one refusal
/// per decision leaf (fenced, stale writer epoch, quarantine, retry key conflict or expiry, unknown table, predicate,
/// hold and window refusals, a taken name, a settled fork, a ledger class), `InvalidRequest` for any other incorrect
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

fn non_busy_anomaly_refusal(error: &Anomaly) -> Option<Reason> {
    if let Some((pool, route_generation)) = error.moved_to() {
        return Some(Reason::Moved(Moved { pool: pool.to_owned(), route_generation }));
    }
    if error.is_gone() {
        let cause = match error.context.get("cause").and_then(|cause| cause.as_str()) {
            Some("ended") => GoneCause::Ended,
            _ => GoneCause::Unspecified,
        };
        return Some(Reason::Gone(Gone {
            cause: cause.into(),
            rescope: None,
            current_scope: scope_told(error),
        }));
    }
    if error.is(&Kind::Route(RouteRefusal::NotSeat)) {
        return Some(Reason::NotSeat(Empty {}));
    }
    if error.is(&Kind::Route(RouteRefusal::NoWriter)) {
        return Some(Reason::NotWriter(Empty {}));
    }
    if error.is(&Kind::Unsupported(rtdb_value::error::UnsupportedKind::ReservationDisabled)) {
        return Some(Reason::ReservationDisabled(Empty {}));
    }
    if error.category() == AnomalyCategory::Unsupported {
        let feature = error
            .context
            .get("feature")
            .and_then(|feature| feature.as_str())
            .map_or_else(|| error.code.to_string(), str::to_owned);
        return Some(Reason::Unsupported(Unsupported { feature }));
    }
    Some(match error.kind {
        // A refusal relayed by its kind alone names no scope.
        Kind::Conflict(ConflictKind::Suspended) => suspended(error).unwrap_or_else(|| Reason::Suspended(Suspended::default())),
        Kind::Conflict(ConflictKind::HeadMoved) => return head_moved(error),
        Kind::Conflict(ConflictKind::CutUndone) => return cut_undone(error),
        Kind::Conflict(ConflictKind::KeyConflict) => Reason::KeyConflict(Empty {}),
        Kind::Conflict(ConflictKind::AssertFailed) => Reason::AssertFailed(Default::default()),
        Kind::Conflict(ConflictKind::Fenced) => Reason::Fenced(Fenced {
            epoch: error.epoch_in_force(),
            ..Default::default()
        }),
        Kind::Conflict(ConflictKind::ReactionFiringNotPending) => Reason::ReactionFiringNotPending(Empty {}),
        Kind::Conflict(ConflictKind::ReactionSourcesRetired) => Reason::ReactionSourcesRetired(Empty {}),
        Kind::Conflict(ConflictKind::GlobalChanged) => Reason::GlobalChanged(proto::refusal::GlobalChanged { guard_ordinal: None }),
        Kind::Incorrect(IncorrectKind::KeyColumnChanged) => Reason::KeyColumnChanged(Empty {}),
        Kind::Conflict(ConflictKind::LayoutGenerationStale) => Reason::LayoutGenerationStale(Empty {}),
        Kind::Incorrect(IncorrectKind::MemberIpv4) => Reason::MemberIpv4(Empty {}),
        Kind::Conflict(ConflictKind::RankedContinuationStale) => Reason::RankedContinuationStale(Empty {}),
        Kind::Conflict(ConflictKind::FusionImageConflict) => Reason::FusionImageConflict(Empty {}),
        Kind::Conflict(ConflictKind::IncarnationChanged) => Reason::IncarnationChanged(Empty {}),
        Kind::Conflict(ConflictKind::FenceLineageSuperseded) => Reason::FenceLineageSuperseded(proto::refusal::FenceLineageSuperseded {
            current_lineage: error.current_lineage().map(|current| proto::Lineage {
                generation: current.generation, lineage: current.lineage.to_vec().into(), store_epoch: current.store_epoch,
            }),
        }),
        Kind::Forbidden(ForbiddenKind::FenceEnrolledCellMove) => Reason::FenceEnrolledCellMove(Empty {}),
        Kind::Conflict(ConflictKind::WriterEpochStale) => Reason::WriterEpochStale(WriterEpochStale { current_scope: scope_told(error) }),
        Kind::Conflict(ConflictKind::Quarantined) => Reason::WriterQuarantined(Empty {}),
        Kind::Conflict(ConflictKind::NameTaken) => Reason::NameTaken(NameTaken {
            name: error.taken_name().unwrap_or_default().to_owned(),
        }),
        Kind::Conflict(ConflictKind::ForkNeverAdmitted) => Reason::ForkNeverAdmitted(Empty {}),
        Kind::Conflict(ConflictKind::ForkAttachSelected) => Reason::ForkAttachSelected(Empty {}),
        Kind::Conflict(ConflictKind::ForkDiscardSelected) => Reason::ForkDiscardSelected(Empty {}),
        Kind::Conflict(ConflictKind::ForkIdSpent) => Reason::ForkIdSpent(Empty {}),
        Kind::Conflict(ConflictKind::BirthEndedUnborn) => Reason::BirthEndedUnborn(Empty {}),
        Kind::Conflict(ConflictKind::BirthPoolUncovered) => Reason::BirthPoolUncovered(Empty {}),
        Kind::Conflict(ConflictKind::RestoreGivenUp) => Reason::RestoreGivenUp(Empty {}),
        Kind::Conflict(ConflictKind::Erased { ref unit }) => Reason::Erased(Erased { mutation_index: None, unit: unit.clone().into() }),
        Kind::Conflict(ConflictKind::UnitErasedSinceDecision) => Reason::UnitErasedSinceDecision(Empty {}),
        Kind::Conflict(ConflictKind::EraseRetired) => Reason::EraseRetired(Empty {}),
        Kind::Conflict(ConflictKind::Expired) => Reason::Expired(Expired { mutation_index: None }),
        Kind::Conflict(ConflictKind::RowAbsent) => Reason::RowAbsent(RowAbsent { mutation_index: None }),
        Kind::Conflict(ConflictKind::GenerationEnded) => Reason::GenerationEnded(Empty {}),
        Kind::Conflict(ConflictKind::GenerationBelowFloor) => Reason::GenerationBelowFloor(Default::default()),
        Kind::Interrupted(InterruptedKind::Withdrawn) => Reason::Withdrawn(Empty {}),
        // An ordered capacity condition of the SQL path names no bound and carries no fit/full bit beyond the refusal itself.
        Kind::Conflict(ConflictKind::Duplicate) => Reason::Duplicate(Duplicate::default()),
        // R45: a full pin register class names the class; the requester's own pin id names the holder.
        Kind::Conflict(ConflictKind::CapacityExceeded) => Reason::CapacityExceeded(CapacityExceeded::default()),
        Kind::Incorrect(IncorrectKind::LimitExceeded(AnomalyLimit::PinRead | AnomalyLimit::PinDurable
            | AnomalyLimit::PinSystem | AnomalyLimit::PinAccount))
            if rtdb_history::history_pin::refused_class(error).is_some()
                || rtdb_history::history_pin::refused_account(error).is_some() => Reason::CapacityExceeded(CapacityExceeded {
            pin_class: rtdb_history::history_pin::refused_class(error).map_or(0, |class| class.number()),
            pin_account: rtdb_history::history_pin::refused_account(error).map(|account| account.to_vec().into()).unwrap_or_default(),
            ..CapacityExceeded::default()
        }),
        Kind::Conflict(ConflictKind::ReservationStockExhausted(exhaustion)) => Reason::ReservationStockExhausted(ReservationStockExhausted {
            stock: match exhaustion.stock {
                ReservationStock::Count => WireReservationStock::Count,
                ReservationStock::LeaseTime => WireReservationStock::LeaseTime,
            }.into(),
        }),
        Kind::Conflict(ConflictKind::PublicationMoved { cause }) => {
            use proto::refusal::publication_moved::Cause;
            Reason::PublicationMoved(proto::refusal::PublicationMoved {
                cause: match cause {
                    PublicationMoveCause::Manifest => Cause::Manifest,
                    PublicationMoveCause::Root => Cause::Root,
                    PublicationMoveCause::Placement => Cause::Placement,
                    PublicationMoveCause::Lease => Cause::Lease,
                }.into(),
            })
        }
        Kind::Incorrect(IncorrectKind::PublicationWrongDatabase) => Reason::PublicationWrongDatabase(Empty {}),
        Kind::Incorrect(IncorrectKind::FounderAuthorityIntegrity) => Reason::FounderAuthorityIntegrity(Empty {}),
        Kind::Incorrect(IncorrectKind::NotAFounder) => Reason::NotAFounder(Empty {}),
        Kind::NotFound(NotFoundKind::FounderUndeclared) => Reason::FounderUndeclared(Empty {}),
        Kind::Incorrect(IncorrectKind::ClientAdmissionTagInvalid) => Reason::ClientAdmissionTagInvalid(Empty {}),
        Kind::Incorrect(IncorrectKind::ClientAdmissionTagTooLarge) => Reason::ClientAdmissionTagTooLarge(Empty {}),
        Kind::Conflict(ConflictKind::RetryBirthRebound) => Reason::RetryBirthRebound(Empty {}),
        Kind::Conflict(ConflictKind::RetryHistoryLost) => Reason::RetryHistoryLost(Empty {}),
        Kind::Conflict(ConflictKind::RetryAnotherPlace) => Reason::RetryAnotherPlace(Empty {}),
        Kind::Forbidden(ForbiddenKind::ReactionAuthorityRevoked) => Reason::ReactionAuthorityRevoked(Empty {}),
        Kind::Forbidden(ForbiddenKind::NoStableActor) => Reason::NoStableActor(Empty {}),
        Kind::Forbidden(ForbiddenKind::ConfigurationDrift) => Reason::ConfigurationDrift(Empty {}),
        Kind::Conflict(ConflictKind::PublicationAbandoned { position, released_bytes }) =>
            Reason::PublicationAbandoned(proto::refusal::StagingRelease { position, cap: None, released_bytes: Some(released_bytes) }),
        Kind::Conflict(ConflictKind::StagedErased { position, released_bytes }) =>
            Reason::StagedErased(proto::refusal::StagingRelease { position, cap: None, released_bytes }),
        Kind::Conflict(ConflictKind::RetryUnverifiable { position }) =>
            Reason::RetryUnverifiable(proto::refusal::RetryUnverifiable { position }),
        Kind::Conflict(ConflictKind::StagedRestored { position, cap, released_bytes }) =>
            Reason::StagedRestored(proto::refusal::StagingRelease { position, cap: Some(cap), released_bytes: Some(released_bytes) }),
        Kind::Conflict(ConflictKind::PoolNotEmpty) => Reason::PoolNotEmpty(error.pool_need().map(wire_pool_need).unwrap_or_default()),
        Kind::Conflict(ConflictKind::PoolClosed) => Reason::PoolClosed(Empty {}),
        Kind::Conflict(ConflictKind::GrantRootRotationStale) => Reason::GrantRootRotationStale(GrantRootRotationStale {
            current_root_version: error.current_root_version(),
        }),
        Kind::Forbidden(ForbiddenKind::GrantRootRotationNotAuthorized) => Reason::GrantRootRotationNotAuthorized(Empty {}),
        Kind::Forbidden(ForbiddenKind::ProtectedRowUnreadable) => Reason::ProtectedRowUnreadable(Empty {}),
        Kind::Forbidden(ForbiddenKind::ConstraintAboveWriter) => Reason::ConstraintAboveWriter(Empty {}),
        Kind::NotFound(NotFoundKind::Table) => Reason::UnknownTable(UnknownTable {
            table: error.table()
                .and_then(|table| rtdb_typed::model::TableName::try_from(table.to_owned()).ok())
                .as_ref().map(crate::typed::table_to_wire),
        }),
        Kind::NotFound(NotFoundKind::KeyExpired) => Reason::KeyExpired(Empty {}),
        Kind::NotFound(NotFoundKind::IncompleteHistory) => Reason::IncompleteHistory(Empty {}),
        Kind::NotFound(NotFoundKind::NotRetained) => Reason::BasisRetired(Default::default()),
        Kind::NotFound(missing) if absent_database(missing) => Reason::Gone(Gone::default()),
        Kind::Incorrect(IncorrectKind::UnitIdTooShort) => Reason::UnitIdTooShort(Empty {}),
        Kind::Incorrect(IncorrectKind::InvalidPredicate) => Reason::InvalidPredicate(proto::refusal::InvalidPredicateDetail::from_anomaly(error)),
        Kind::Incorrect(IncorrectKind::InvalidReadWitness) => Reason::InvalidReadWitness(proto::refusal::InvalidReadWitness {
            guard_index: None, answer_floor: error.answer_floor(),
        }),
        Kind::Incorrect(IncorrectKind::ErasedAggregateField) => Reason::ErasedAggregateField(Empty {}),
        Kind::Unavailable(UnavailableKind::KeyMissing) => Reason::KeyMissing(Empty {}),
        Kind::Unavailable(UnavailableKind::VectorUncalibrated) => Reason::VectorUncalibrated(VectorUncalibrated {
            expected_calibration_bound: error.expected_calibration_bound(),
        }),
        Kind::Incorrect(IncorrectKind::LimitExceeded(AnomalyLimit::RowCount))
            if error.code.name == rtdb_index::errors::VECTOR_WORK.name => Reason::VectorWork(VectorWork {
                expected_calibration_bound: error.expected_calibration_bound(),
            }),
        Kind::Incorrect(IncorrectKind::PinConflict) => Reason::PinConflict(Empty {}),
        Kind::Incorrect(IncorrectKind::OutOfWindow) => Reason::OutOfWindow(OutOfWindow {
            latest_until_micros: latest_until(error).map(|latest| latest.0),
            earliest_until_micros: earliest_until(error).map(|earliest| earliest.0),
        }),
        Kind::Incorrect(IncorrectKind::LimitExceeded(AnomalyLimit::MemoryBudget))
            if error.code.name == rtdb_typed::errors::READ_PAGE_BYTES.name => Reason::LimitExceeded(LimitExceeded {
                kind: LimitKind::PageBytes.into(),
                limit: rtdb_typed::errors::max_page_bytes(error),
                feed_item: None,
            }),
        Kind::Incorrect(IncorrectKind::LimitExceeded(AnomalyLimit::RowDeadlines)) => Reason::LimitExceeded(LimitExceeded {
            kind: LimitKind::RowDeadlines.into(),
            limit: Some(rtdb_history::row_deadline::MAX_ROW_DEADLINES as u64),
            feed_item: None,
        }),
        Kind::Incorrect(IncorrectKind::LimitExceeded(AnomalyLimit::SeriesBytes)) => Reason::LimitExceeded(LimitExceeded {
            kind: LimitKind::SeriesBytes.into(),
            limit: Some(rtdb_typed::instant::MAX_INSTANT_SERIES_BYTES as u64),
            feed_item: None,
        }),
        Kind::Incorrect(IncorrectKind::LimitExceeded(class)) => Reason::LimitExceeded(LimitExceeded {
            kind: LimitKind::from(class).into(), limit: None, feed_item: None,
        }),
        Kind::Incorrect(_) => Reason::InvalidRequest(proto::refusal::InvalidRequest { remedy: error.remedy().map(wire_remedy) }),
        Kind::Forbidden(ForbiddenKind::PermissionDenied | ForbiddenKind::AuthenticationFailed | ForbiddenKind::NotOwner) => {
            let root = error.rejected_grant_root();
            Reason::Unauthorized(Unauthorized {
                root_id: root.map(|root| root.id.to_owned()),
                root_version: root.map(|root| root.version),
                current_root_version: root.and_then(|root| root.current_version),
                root_pool: root.and_then(|root| root.pool).map(str::to_owned),
                outside_footprint_audience: false,
                outside_pool_ceiling: false,
            })
        }
        // An id that another birth holds says that a database exists. Only a caller that reaches it is told so, which the
        // lifecycle service judges.
        Kind::Forbidden(ForbiddenKind::OutOfScope | ForbiddenKind::IdTaken) => Reason::Forbidden(Empty {}),
        Kind::Forbidden(ForbiddenKind::LedgerClass) => Reason::LedgerClass(Empty {}),
        Kind::Fault(FaultKind::UnrecordableDecision) => Reason::UnrecordableDecision(Empty {}),
        _ => return None,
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

fn wire_remedy(remedy: NativeRemedy) -> proto::refusal::Remedy {
    use proto::refusal::remedy;
    let told = |cause: remedy::Cause| proto::refusal::Remedy { cause: cause.into(), ..Default::default() };
    let remedied = match remedy {
        NativeRemedy::PinEndTooEarly { earliest } =>
            proto::refusal::Remedy { earliest_until_micros: Some(earliest.0), ..told(remedy::Cause::PinEndTooEarly) },
        NativeRemedy::PinSettled => told(remedy::Cause::PinSettled),
        NativeRemedy::PageTokenExpired => told(remedy::Cause::PageTokenExpired),
        NativeRemedy::CutPastHead { greatest } => proto::refusal::Remedy { greatest_position: greatest, ..told(remedy::Cause::CutPastHead) },
        NativeRemedy::RestorePastHead { greatest } =>
            proto::refusal::Remedy { greatest_position: Some(greatest), ..told(remedy::Cause::RestorePastHead) },
        NativeRemedy::CutBeforeFloor { floor } => proto::refusal::Remedy { least_position: Some(floor), ..told(remedy::Cause::CutBeforeFloor) },
        NativeRemedy::HoldDecisionOutdated => told(remedy::Cause::HoldDecisionOutdated),
        NativeRemedy::KeyFromFuture => told(remedy::Cause::KeyFromFuture),
        NativeRemedy::CursorUnusable => told(remedy::Cause::CursorUnusable),
        NativeRemedy::RetentionTooLong { greatest_seconds } =>
            proto::refusal::Remedy { greatest_retain_seconds: Some(greatest_seconds), ..told(remedy::Cause::RetentionTooLong) },
        NativeRemedy::PredecessorMoved => told(remedy::Cause::PredecessorMoved),
        NativeRemedy::BoundLowered => told(remedy::Cause::BoundLowered),
    };
    let repeat = match remedy.repeat() {
        NativeRepeat::AsItIs => remedy::Repeat::AsItIs,
        NativeRepeat::WithOtherValues => remedy::Repeat::WithOtherValues,
    };
    proto::refusal::Remedy { repeat: repeat.into(), ..remedied }
}

fn serving_scope(held: &HeldScope) -> ServingScope {
    let reference = ScopeRef { database_id: held.database.to_vec().into(), writer_epoch: held.writer_epoch };
    ServingScope::placed(reference, &held.pool, &held.cell)
}

fn scope_told(error: &Anomaly) -> Option<ServingScope> { error.held_scope().as_ref().map(serving_scope) }

fn head_moved(error: &Anomaly) -> Option<Reason> {
    let head = error.moved_head()?;
    Some(Reason::HeadMoved(HeadMoved {
        head: Some(Cut { database_id: head.database.to_vec().into(), position: head.position, time_micros: head.time_micros }),
        head_version: head.version,
        held: head.held.map(|held| SuspensionIdentity { scope: Some(serving_scope(&held.scope)), retry_key: held.retry_key.into() }),
    }))
}

fn suspended(error: &Anomaly) -> Option<Reason> {
    let scope = error.held_scope()?;
    let fence_cut = error.suspension_fence().map(|(position, time_micros)| Cut {
        database_id: scope.database.to_vec().into(), position, time_micros,
    });
    Some(Reason::Suspended(Suspended { scope: Some(serving_scope(&scope)), fence_cut }))
}

fn cut_undone(error: &Anomaly) -> Option<Reason> {
    let undone = error.undone()?;
    let cut = |position| Cut { database_id: undone.database.to_vec().into(), position, time_micros: undone.cap_time_micros };
    Some(Reason::Undone(Undone { restored_marker: Some(cut(undone.marker)), cap: Some(cut(undone.cap)) }))
}

/// The refusal of a missing thing that names no more than its leaf.
pub fn absent_reason(missing: NotFoundKind) -> Reason {
    match missing {
        missing if absent_database(missing) => Reason::Gone(Gone::default()),
        NotFoundKind::CutRetired | NotFoundKind::NotRetained => Reason::BasisRetired(Default::default()),
        NotFoundKind::CutUnsealable | NotFoundKind::IncompleteHistory => Reason::IncompleteHistory(Empty {}),
        NotFoundKind::MissingObject => Reason::Unavailable(Empty {}),
        _ => Reason::InvalidRequest(Default::default()),
    }
}

/// Map an [`Anomaly`] to its typed refusal reason without losing structured anomaly fields.
pub fn reason_for_anomaly(error: &Anomaly) -> Reason {
    let fallback = match error.kind {
        Kind::Busy(kind) => return busy_refusal(kind, error.diagnostic_code()),
        // The same request can succeed later, such as a read whose lease ended. Called invalid, it would never be asked again.
        Kind::Conflict(_) if matches!(error.kind.retry(), rtdb_value::error::Retry::Later) =>
            Reason::Busy(Busy { code: error.diagnostic_code().to_owned() }),
        // Another seal won the race for the head, or the head moved under the order. The order did nothing and is sent again as
        // it is. An expected head that was wrong is told with the one that stands.
        Kind::Conflict(ConflictKind::HeadMoved) if error.code != rtdb_value::errors::STRUCTURAL_EPOCHS_MOVED && error.remedy().is_none() =>
            Reason::Busy(Busy { code: error.diagnostic_code().to_owned() }),
        Kind::Conflict(_) => Reason::InvalidRequest(proto::refusal::InvalidRequest { remedy: error.remedy().map(wire_remedy) }),
        Kind::Incorrect(_) => Reason::InvalidRequest(Default::default()),
        Kind::Forbidden(_) => Reason::Forbidden(Empty {}),
        Kind::NotFound(missing) => absent_reason(missing),
        Kind::Route(RouteRefusal::Gone | RouteRefusal::Moved { .. }) => Reason::Gone(Gone::default()),
        Kind::Unsupported(_) => Reason::Unsupported(Unsupported {
            feature: error.code.name.to_owned(),
        }),
        Kind::Unavailable(_) | Kind::Route(_) => Reason::Unavailable(Empty {}),
        Kind::Interrupted(_) => Reason::Cancelled(Empty {}),
        Kind::Fault(_) => Reason::Internal(Empty {}),
    };
    non_busy_anomaly_refusal(error).unwrap_or(fallback)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::error::{Code, HeldSuspension, MovedHead, UnsupportedKind};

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
            assert_eq!(told(&refusal.clone().with_pool_need(need)), named);
            assert_eq!(told(&refusal.clone().with_pool_need(need).without_pool_database()), PoolNotEmpty { database_id: None, ..named });
        }
    }

    #[test]
    fn invalid_predicate_preserves_cause_through_status() {
        use prost::Message;
        for code in [rtdb_value::errors::ROW_PAGE_UNBOUNDED, rtdb_typed::errors::INVALID_PREDICATE] {
            let error = Anomaly::from_code(code, "bounded read rejected");
            let refusal = proto::Refusal::new(reason_for_anomaly(&error), proto::RefusalEffect::NotApplied);
            let status = tonic::Status::with_details(tonic::Code::InvalidArgument, "outer message", refusal.encode_to_vec().into());
            let cause = proto::refusal::InvalidPredicateDetail::from_status(status);
            assert_eq!(cause.code, error.code.name);
            assert_eq!(cause.detail, "bounded read rejected");
        }
    }

    #[test]
    fn data_replies_preserve_absence_floor_and_native_budget() {
        let reason = |kind: Kind| reason_for_anomaly(&Anomaly::from_code(kind.code(), "refused"));
        assert!(matches!(reason(Kind::Unavailable(UnavailableKind::KeyMissing)), Reason::KeyMissing(_)));
        assert!(matches!(reason(Kind::Unavailable(UnavailableKind::SegmentExpired)), Reason::Unavailable(_)));
        assert!(matches!(reason(Kind::Conflict(ConflictKind::GenerationBelowFloor)),
            Reason::GenerationBelowFloor(floor) if floor == Default::default()));
        // Unrun.
        for later in [ConflictKind::ReadExpired, ConflictKind::OptimisticConflict, ConflictKind::SerializationFailure] {
            let code = Kind::Conflict(later.clone()).name().to_owned();
            assert_eq!(reason(Kind::Conflict(later)), Reason::Busy(Busy { code }));
        }
        assert!(matches!(reason(Kind::Conflict(ConflictKind::Conflict)), Reason::InvalidRequest(_)));
        for class in [AnomalyLimit::MemoryBudget, AnomalyLimit::Configuration, AnomalyLimit::Program,
            AnomalyLimit::MessageSize, AnomalyLimit::RequestSize, AnomalyLimit::QuerySpill, AnomalyLimit::KeySize,
            AnomalyLimit::RowCount, AnomalyLimit::RecordSize, AnomalyLimit::BatchSize, AnomalyLimit::RowDeadlines, AnomalyLimit::SeriesBytes,
            AnomalyLimit::PinRead, AnomalyLimit::PinDurable, AnomalyLimit::PinSystem, AnomalyLimit::PinAccount] {
            assert_eq!(LimitKind::from(class).native(), Some(class));
            match reason(Kind::Incorrect(IncorrectKind::LimitExceeded(class))) {
                Reason::LimitExceeded(bound) => assert_eq!(bound.kind().native(), Some(class)),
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
            restored_marker: Some(Cut { database_id: id.clone(), position: 12, time_micros: Some(500) }),
            cap: Some(Cut { database_id: id.clone(), position: 5, time_micros: Some(500) }),
        })));
        let at_genesis = Anomaly::cut_undone(database, 7, 0, Some(999));
        assert_eq!(anomaly_refusal(&at_genesis), Some(Reason::Undone(Undone {
            restored_marker: Some(Cut { database_id: id.clone(), position: 7, time_micros: None }),
            cap: Some(Cut { database_id: id, position: 0, time_micros: None }),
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
            fence_cut: Some(Cut { database_id: bytes::Bytes::copy_from_slice(&database), position: 40, time_micros: Some(4_000) }),
        })));
        let deciding = suspended(None);
        let Some(Reason::Suspended(undecided)) = anomaly_refusal(&deciding) else { panic!("a suspension being decided is Suspended") };
        assert_eq!(undecided.fence_cut, None, "no fence before the suspension is decided");
        let unfenced_genesis = suspended(Some((0, None)));
        let Some(Reason::Suspended(at_zero)) = anomaly_refusal(&unfenced_genesis) else { panic!("Suspended") };
        assert_eq!(at_zero.fence_cut.map(|cut| (cut.position, cut.time_micros)), Some((0, None)));
    }

    #[test]
    fn a_head_moved_anomaly_carries_cut_version_and_suspension_identity() {
        let database = [7; 16];
        let moved = Anomaly::head_moved(&MovedHead {
            database, position: 12, time_micros: Some(1_200), version: 15,
            held: Some(HeldSuspension { scope: held_scope(database), retry_key: vec![3; 16] }),
        });
        assert_eq!(anomaly_refusal(&moved), Some(Reason::HeadMoved(HeadMoved {
            head: Some(Cut { database_id: bytes::Bytes::copy_from_slice(&database), position: 12, time_micros: Some(1_200) }),
            head_version: 15,
            held: Some(SuspensionIdentity {
                retry_key: bytes::Bytes::from_static(&[3; 16]),
                scope: Some(ServingScope::placed(ScopeRef { database_id: bytes::Bytes::copy_from_slice(&database), writer_epoch: 9 }, "p", "c")),
            }),
        })));
        let unsuspended = Anomaly::head_moved(&MovedHead { database, position: 0, time_micros: None, version: 2, held: None });
        assert_eq!(anomaly_refusal(&unsuspended), Some(Reason::HeadMoved(HeadMoved {
            head: Some(Cut { database_id: bytes::Bytes::copy_from_slice(&database), position: 0, time_micros: None }),
            head_version: 2,
            held: None,
        })));
        let raced = Anomaly::from_code(Code::new("rtdb/head-moved", Kind::Conflict(ConflictKind::HeadMoved)), "another seal won");
        assert_eq!(anomaly_refusal(&raced), None);
        assert!(matches!(reason_for_anomaly(&raced), Reason::Busy(busy) if busy.code == "rtdb/head-moved"));
        let outdated = raced.with_remedy(NativeRemedy::HoldDecisionOutdated);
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
                Some(Reason::Busy(Busy { code: overload.code().to_owned() }))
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
            Some(Reason::Busy(Busy { code: PIPELINE_FULL.name.to_owned() }))
        );
    }

    #[test]
    fn a_pin_that_ends_too_early_names_the_earliest_end_and_stays_an_invalid_request_to_an_older_client() {
        use prost::Message as _;
        use rtdb_history::history_pin::expiry_refusal;
        use rtdb_value::timestamp::Timestamp;

        let late = expiry_refusal(Timestamp(20), Some(rtdb_value::lapse::WitnessedLower::from_persisted_widened(Timestamp(50))));
        let expected = proto::refusal::InvalidRequest {
            remedy: Some(proto::refusal::Remedy {
                repeat: proto::refusal::remedy::Repeat::WithOtherValues.into(),
                cause: proto::refusal::remedy::Cause::PinEndTooEarly.into(),
                earliest_until_micros: Some(51), ..Default::default()
            }),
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
            (NativeRemedy::PinSettled, Repeat::AsItIs, Cause::PinSettled, None, None),
            (NativeRemedy::PageTokenExpired, Repeat::WithOtherValues, Cause::PageTokenExpired, None, None),
            (NativeRemedy::CutPastHead { greatest: None }, Repeat::AsItIs, Cause::CutPastHead, None, None),
            (NativeRemedy::CutPastHead { greatest: Some(8) }, Repeat::AsItIs, Cause::CutPastHead, Some(8), None),
            (NativeRemedy::RestorePastHead { greatest: 8 }, Repeat::WithOtherValues, Cause::RestorePastHead, Some(8), None),
            (NativeRemedy::HoldDecisionOutdated, Repeat::WithOtherValues, Cause::HoldDecisionOutdated, None, None),
            (NativeRemedy::CutBeforeFloor { floor: 9 }, Repeat::WithOtherValues, Cause::CutBeforeFloor, None, Some(9)),
            (NativeRemedy::KeyFromFuture, Repeat::AsItIs, Cause::KeyFromFuture, None, None),
            (NativeRemedy::CursorUnusable, Repeat::WithOtherValues, Cause::CursorUnusable, None, None),
            (NativeRemedy::PredecessorMoved, Repeat::AsItIs, Cause::PredecessorMoved, None, None),
            (NativeRemedy::BoundLowered, Repeat::WithOtherValues, Cause::BoundLowered, None, None),
        ] {
            assert_eq!(told(&refusal.clone().with_remedy(remedy)), Some(proto::refusal::Remedy {
                repeat: repeat.into(), cause: cause.into(),
                greatest_position: greatest, least_position: least, ..Default::default()
            }));
        }
        assert_eq!(told(&refusal.with_remedy(NativeRemedy::RetentionTooLong { greatest_seconds: 60 })), Some(proto::refusal::Remedy {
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
            anomaly_refusal(&Anomaly::from_code(Kind::Incorrect(IncorrectKind::LimitExceeded(AnomalyLimit::SeriesBytes)).code(), "limit")),
            Some(Reason::LimitExceeded(LimitExceeded {
                kind: LimitKind::SeriesBytes.into(),
                limit: Some(64 << 20),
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
            (Kind::Conflict(ConflictKind::Fenced), Reason::Fenced(Fenced { fence: None, current: None, raised_at: None, epoch: Some(3) })),
            (Kind::Conflict(ConflictKind::NameTaken), Reason::NameTaken(NameTaken { name: "orders".into() })),
            (Kind::Conflict(ConflictKind::ForkNeverAdmitted), Reason::ForkNeverAdmitted(Empty {})),
            (Kind::Conflict(ConflictKind::ForkAttachSelected), Reason::ForkAttachSelected(Empty {})),
            (Kind::Conflict(ConflictKind::ForkDiscardSelected), Reason::ForkDiscardSelected(Empty {})),
            (Kind::Conflict(ConflictKind::ForkIdSpent), Reason::ForkIdSpent(Empty {})),
            (Kind::Conflict(ConflictKind::BirthEndedUnborn), Reason::BirthEndedUnborn(Empty {})),
            (Kind::Conflict(ConflictKind::BirthPoolUncovered), Reason::BirthPoolUncovered(Empty {})),
            (Kind::Busy(rtdb_value::error::BusyKind::NoBirthPool), Reason::NoBirthPool(Empty {})),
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
            (Kind::Incorrect(IncorrectKind::ErasedAggregateField), Reason::ErasedAggregateField(Empty {})),
            (Kind::Forbidden(ForbiddenKind::LedgerClass), Reason::LedgerClass(Empty {})),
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
