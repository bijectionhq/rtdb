//! The adapter refusals a route's anomaly names (Logkeeper endgame SPEC §11.1 and §9.2).

use rtdb_value::error::public;
use rtdb_domain::pool::need::{PoolNeed, PoolWork};
use rtdb_history::history_pin::{earliest_until, latest_until};
use rtdb_value::error::{
    Anomaly, BusyKind, ConflictKind, ForbiddenKind, HeldScope, IncorrectKind, Kind, LimitKind as AnomalyLimit, NotFoundKind,
    Remedy,
};
use rtdb_wire::error_codec::table::{self, RemedyForm};

use crate::v1::tables as proto;
use proto::{
    Cut, Empty, ScopeRef, ServingScope, SuspensionIdentity,
    Moved, Reason, WriterEpochStale, Busy, Fenced, HeadMoved, NameTaken, OutOfWindow, Overloaded, Suspended, Unsupported, VectorUncalibrated, VectorWork, refusal::{CapacityExceeded, Conflict, Duplicate, Erased, Expired, Gone, GoneCause, LimitExceeded, LimitKind, Undone, UnknownTable, Unauthorized, conflict::Standing},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod anomaly_step;
use anomaly_step::Early;
use super::{refusal_step::{self, Absence, Fallback, Limit, Missing, Pressure, QueryLeaf}, storage::class_told};

impl proto::refusal::InvalidPredicateDetail {
    pub fn from_anomaly(error: &Anomaly) -> Self {
        Self {
            code: error.diagnostic_code().to_owned(),
            detail: refusal_step::specific_step(error.message.as_deref(), "").to_owned(),
        }
    }

    pub fn from_status(status: rtdb_wire::status::Status) -> Self {
        let decoded = super::decode_refusal(&status).map(|refusal| match refusal.and_then(|r| r.evidence) {
            Some(proto::refusal::Evidence::InvalidPredicate(cause)) => Some((cause.code, cause.detail)),
            _ => None,
        });
        let (code, detail) = anomaly_step::predicate_status_step(
            decoded, rtdb_schema::errors::INVALID_PREDICATE.name, status.message(),
        );
        Self { code, detail }
    }
}

pub fn busy_refusal(kind: BusyKind, detail: Option<public::Detail>, code: &str) -> Reason {
    match refusal_step::pressure(kind, detail, code) {
        Pressure::Overloaded(dimension) => Reason::Overloaded(Overloaded { dimension: table::overload_number(dimension) }),
        Pressure::SpanBusy => Reason::SpanBusy(Empty {}),
        Pressure::NoBirthPool => Reason::NoBirthPool(Empty {}),
        Pressure::StagingExhausted => Reason::StagingExhausted(Empty {}),
        Pressure::ErasureBehind => Reason::ErasureBehind(Empty {}),
        Pressure::EraseStagingHeld => Reason::EraseStagingHeld(Empty {}),
        Pressure::ErasureFenced => Reason::ErasureFenced(Empty {}),
        Pressure::Busy(code) => Reason::Busy(Busy {
            code: code.to_owned(),
            class: class_told(refusal_step::specific_step(
                detail.map(|cause| cause.code().unapplied_class()), Kind::Busy(kind).unapplied_class(),
            )),
        }),
    }
}

/// The typed refusal for an anomaly a route raised before any effect, chosen by its kind.
/// Busy uses its dedicated arm or carries its code; overload names the dimension its kind carries.
/// `Gone` is for a gone route and for a database that its own record says is absent ([`refusal_step::absent_database`]), `NotWriter` is for a node without the
/// writer epoch, `Unsupported` for any unsupported anomaly, naming its `feature` context or else its code, one refusal
/// per decision leaf (fenced, stale writer epoch, quarantine, retry key conflict or expiry, unknown table, predicate,
/// hold and window refusals, a taken name, a settled fork, an immutable lineage), `InvalidRequest` for any other incorrect
/// request, `Unauthorized` for a refusal on authority and `Forbidden` for a target outside the caller's scope.
/// The anomaly's context only fills the refusal's payload (scope, cut, epoch, name); it never chooses the refusal.
pub fn anomaly_refusal(error: &Anomaly) -> Option<Reason> {
    if let Fallback::Busy(kind) = refusal_step::fallback(&error.kind) {
        return Some(busy_refusal(kind, error.code.detail, error.diagnostic_code()));
    }
    non_busy_anomaly_refusal(error)
}

/// A conflict of the whole request with what stands, where RTDB tells it.
fn conflict(standing: Option<Standing>) -> Reason {
    Reason::Conflict(Conflict { standing, ..Default::default() })
}

fn non_busy_anomaly_refusal(error: &Anomaly) -> Option<Reason> {
    use refusal_step::NonBusy;
    match refusal_step::non_busy_step(early_refusal(error), &error.kind) {
        NonBusy::Early(reason) => Some(reason),
        NonBusy::Conflict(kind) => conflict_refusal(error, kind),
        NonBusy::Incorrect(kind) => Some(incorrect_refusal(error, kind)),
        NonBusy::Forbidden(kind) => forbidden_refusal(error, kind),
        NonBusy::NotFound(missing) => missing_refusal(error, missing),
        NonBusy::Service => service_refusal(error),
    }
}

fn conflict_refusal(error: &Anomaly, kind: &ConflictKind) -> Option<Reason> {
    use refusal_step::ConflictLeaf;
    Some(match refusal_step::conflict_leaf(kind, error.code.detail)? {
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
        Leaf::Suspended => suspended(error),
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
    }
}

fn publication_conflict(leaf: refusal_step::PublicationConflict) -> Reason {
    use refusal_step::PublicationConflict as Leaf;
    match leaf {
        Leaf::Unstated => conflict(None),
        Leaf::EndedAt(position) => conflict(Some(Standing::Version(position))),
        Leaf::RetryUnverifiable(position) => Reason::RetryUnverifiable(proto::RetryUnverifiable { position }),
        Leaf::RetryBirthRebound => Reason::RetryBirthRebound(Empty {}),
        Leaf::RetryHistoryLost => Reason::RetryHistoryLost(Empty {}),
        Leaf::RetryAnotherPlace => Reason::RetryAnotherPlace(Empty {}),
    }
}

fn administration_conflict(error: &Anomaly, leaf: refusal_step::AdministrationConflict) -> Reason {
    use refusal_step::AdministrationConflict as Leaf;
    match leaf {
        Leaf::PoolNotEmpty => Reason::PoolNotEmpty(refusal_step::specific_step(
            PoolNeed::of(error).map(wire_pool_need), proto::PoolNotEmpty::default(),
        )),
        Leaf::PoolClosed => Reason::PoolClosed(Empty {}),
        Leaf::GrantRootRotationStale => conflict(error.current_root_version().map(Standing::Version)),
        Leaf::NameTaken => Reason::NameTaken(NameTaken {
            name: refusal_step::specific_step(error.taken_name(), "").to_owned(),
        }),
    }
}

fn incorrect_refusal(error: &Anomaly, kind: IncorrectKind) -> Reason {
    use refusal_step::IncorrectLeaf;
    match refusal_step::incorrect_step(error.code.detail, kind) {
        IncorrectLeaf::MemberIpv4 => Reason::MemberIpv4(Empty {}),
        IncorrectLeaf::PublicationWrongDatabase => Reason::PublicationWrongDatabase(Empty {}),
        IncorrectLeaf::FounderAuthorityIntegrity => Reason::FounderAuthorityIntegrity(Empty {}),
        IncorrectLeaf::NotAFounder => Reason::NotAFounder(Empty {}),
        IncorrectLeaf::Query(leaf) => query_refusal(error, leaf),
    }
}

fn query_refusal(error: &Anomaly, leaf: QueryLeaf) -> Reason {
    match leaf {
        QueryLeaf::Predicate => Reason::InvalidPredicate(proto::refusal::InvalidPredicateDetail::from_anomaly(error)),
        QueryLeaf::Unbounded => Reason::RowPageUnbounded(Empty {}),
        QueryLeaf::Witness => Reason::InvalidReadWitness(proto::refusal::InvalidReadWitness {
            guard_index: None, answer_floor: error.answer_floor(),
        }),
        QueryLeaf::Aggregate => Reason::ErasedAggregateField(Empty {}),
        QueryLeaf::Pin => Reason::PinConflict(Empty {}),
        QueryLeaf::Window => Reason::OutOfWindow(OutOfWindow {
            latest_until_micros: latest_until(error).map(|latest| latest.0),
            earliest_until_micros: earliest_until(error).map(|earliest| earliest.0),
        }),
        QueryLeaf::Limit(class) => limit_reason(error, class),
        QueryLeaf::Invalid => invalid_request(error),
    }
}

fn forbidden_refusal(error: &Anomaly, kind: ForbiddenKind) -> Option<Reason> {
    use refusal_step::ForbiddenLeaf;
    Some(match refusal_step::forbidden_leaf(kind, error.code.detail)? {
        ForbiddenLeaf::NoStableActor => Reason::NoStableActor(Empty {}),
        ForbiddenLeaf::ConfigurationDrift => Reason::ConfigurationDrift(Empty {}),
        ForbiddenLeaf::GrantRootRotationNotAuthorized => Reason::GrantRootRotationNotAuthorized(Empty {}),
        ForbiddenLeaf::ProtectedRowUnreadable => Reason::ProtectedRowUnreadable(Empty {}),
        ForbiddenLeaf::ConstraintAboveWriter => Reason::ConstraintAboveWriter(Empty {}),
        ForbiddenLeaf::Unauthorized => unauthorized(error),
        ForbiddenLeaf::Forbidden => Reason::Forbidden(Empty {}),
    })
}

fn unknown_table(error: &Anomaly) -> Reason {
    let parsed = error.table().map(|name| rtdb_schema::model::TableName::try_from(name.to_owned()));
    let table = anomaly_step::table_name_step(parsed);
    Reason::UnknownTable(UnknownTable { table: table.as_ref().map(crate::table_name::table_to_wire) })
}

fn missing_refusal(error: &Anomaly, missing: NotFoundKind) -> Option<Reason> {
    Some(match refusal_step::missing_leaf(missing, error.code.detail)? {
        Missing::Founder => Reason::FounderUndeclared(Empty {}),
        Missing::Table => unknown_table(error),
        Missing::Expired => Reason::KeyExpired(Empty {}),
        Missing::Incomplete => Reason::IncompleteHistory(Empty {}),
        Missing::Retired => Reason::BasisRetired(Default::default()),
        Missing::Gone => Reason::Gone(Gone::default()),
    })
}

fn service_refusal(error: &Anomaly) -> Option<Reason> {
    use refusal_step::ServiceLeaf;
    Some(match refusal_step::service_leaf(&error.kind)? {
        ServiceLeaf::Withdrawn => Reason::Withdrawn(Empty {}),
        ServiceLeaf::UnrecordableDecision => Reason::UnrecordableDecision(Empty {}),
        ServiceLeaf::KeyMissing => Reason::KeyMissing(Empty {}),
        ServiceLeaf::ReplicationDiffers => Reason::ReplicationDiffers(Empty {}),
        ServiceLeaf::VectorUncalibrated => Reason::VectorUncalibrated(VectorUncalibrated {
            expected_calibration_bound: error.expected_calibration_bound(),
        }),
    })
}

/// The refusal that an anomaly names by its route or by a feature, whatever the leaf of its kind is.
fn early_refusal(error: &Anomaly) -> Option<Reason> {
    match anomaly_step::early_step(&error.kind, error.code.detail) {
        Early::Moved(pool, route_generation) => Some(Reason::Moved(Moved { pool: pool.to_owned(), route_generation })),
        Early::Gone => Some(gone(error)),
        Early::NotSeat => Some(Reason::NotSeat(Empty {})),
        Early::NoWriter => Some(Reason::NotWriter(Empty {})),
        Early::ReservationDisabled => Some(Reason::ReservationDisabled(Empty {})),
        Early::Unsupported => Some(unsupported(error)),
        Early::ByLeaf => None,
    }
}

const _: () = {
    assert!(GoneCause::Ended as i32 == anomaly_step::ENDED);
    assert!(GoneCause::Unspecified as i32 == anomaly_step::UNSPECIFIED);
};

fn gone(error: &Anomaly) -> Reason {
    let cause = error.context.get("cause").and_then(|cause| cause.as_str()).map(str::as_bytes);
    Reason::Gone(Gone {
        cause: anomaly_step::gone_cause_step(cause, b"ended"), rescope: None, current_scope: scope_told(error),
    })
}

/// Names the feature of the anomaly's context, or else its code.
fn unsupported(error: &Anomaly) -> Reason {
    let feature = error.context.get("feature").and_then(|feature| feature.as_str());
    Reason::Unsupported(Unsupported { feature: refusal_step::specific_step(feature, error.code.name).to_owned() })
}

fn has_code(error: &Anomaly, name: &str) -> bool { anomaly_step::same_text(error.code.name.as_bytes(), name.as_bytes()) }

fn names_pins(error: &Anomaly) -> bool {
    anomaly_step::names_pins(
        rtdb_history::history_pin::refused_class(error).is_some(), rtdb_history::history_pin::refused_account(error).is_some(),
    )
}

fn limit_reason(error: &Anomaly, class: AnomalyLimit) -> Reason {
    let detail = refusal_step::limit_step(
        class, names_pins(error), has_code(error, rtdb_index::errors::VECTOR_WORK.name),
        has_code(error, rtdb_schema::errors::READ_PAGE_BYTES.name),
    );
    let (kind, limit) = match detail {
        Limit::Pins => return full_pins(error),
        Limit::Vector => return Reason::VectorWork(VectorWork {
            expected_calibration_bound: error.expected_calibration_bound(),
        }),
        Limit::Page => (LimitKind::PageBytes.into(), rtdb_schema::errors::max_page_bytes(error)),
        Limit::Context(original) =>
            (table::refused_limit_number(original), error.context.get("limit").and_then(|value| value.as_u64())),
        Limit::Ordinary(original) => (table::refused_limit_number(original), None),
    };
    Reason::LimitExceeded(LimitExceeded { kind, limit, feed_item: None })
}

/// The refusal of a pin whose class or account is full.
fn full_pins(error: &Anomaly) -> Reason {
    let account = rtdb_history::history_pin::refused_account(error);
    let class = rtdb_history::history_pin::refused_class(error).map(|class| class.number());
    let (pin_class, id) = anomaly_step::pin_fields_step(class, account.as_ref().map(|id| id.as_slice()));
    Reason::CapacityExceeded(CapacityExceeded {
        pin_class,
        pin_account: bytes::Bytes::copy_from_slice(id),
        ..CapacityExceeded::default()
    })
}

/// The refusal on authority. It names the grant root that was refused, if one was.
fn unauthorized(error: &Anomaly) -> Reason {
    let fields = anomaly_step::root_fields_step(error.rejected_grant_root().map(|root| {
        (root.id, root.version, root.current_version, root.pool)
    }));
    Reason::Unauthorized(Unauthorized {
        root_id: fields.id.map(str::to_owned),
        root_version: fields.version,
        current_root_version: fields.current,
        root_pool: fields.pool.map(str::to_owned),
        outside_footprint_audience: false,
        outside_pool_ceiling: false,
    })
}

fn wire_pool_need(need: PoolNeed) -> proto::PoolNotEmpty {
    use proto::pool_not_empty::Kind as Work;
    let kind = match need.work {
        PoolWork::Route => Work::Route,
        PoolWork::Attach => Work::Attach,
        PoolWork::Timer => Work::Timer,
    };
    proto::PoolNotEmpty {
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

fn suspended(error: &Anomaly) -> Reason {
    let scope = error.held_scope();
    let fence = anomaly_step::suspension_cut(scope.as_ref().map(|held| held.database), error.suspension_fence());
    Reason::Suspended(Suspended {
        scope: scope.as_ref().map(serving_scope),
        fence_cut: fence.map(|(database, cut)| wire_cut(database, cut)),
    })
}

fn cut_undone(error: &Anomaly) -> Option<Reason> {
    let undone = error.undone()?;
    let (marker, cap) = anomaly_step::restore_told(undone.marker, undone.cap, undone.cap_time_micros);
    Some(Reason::Undone(Undone {
        restored_marker: Some(wire_cut(undone.database, marker)), cap: Some(wire_cut(undone.database, cap)),
    }))
}

/// The refusal of a missing thing that names no more than its leaf.
pub fn absent_reason(missing: NotFoundKind, detail: Option<public::Detail>) -> Reason {
    match refusal_step::absence(missing, detail) {
        Absence::Gone => Reason::Gone(Gone::default()),
        Absence::Retired => Reason::BasisRetired(Default::default()),
        Absence::Incomplete => Reason::IncompleteHistory(Empty {}),
        Absence::Unavailable => Reason::Unavailable(Empty {}),
        Absence::Invalid => Reason::InvalidRequest(proto::refusal::InvalidRequest {
            class: class_told(Kind::NotFound(missing).unapplied_class()), ..Default::default()
        }),
    }
}

/// The refusal of a conflict whose leaf names none. A request that may be repeated is `Busy`: called invalid, it would never be
/// asked again. So is one that lost the race for the head, which did nothing and is sent again as it is. An expected head that
/// was wrong is told with the one that stands.
fn conflict_reason(error: &Anomaly) -> Reason {
    match anomaly_step::conflict_busy_step(
        error.kind.retry(), error.code.detail, error.code.is(&rtdb_domain::errors::TABLE_VERSIONS_MOVED),
        error.remedy(), error.diagnostic_code(),
    ) {
        Some(diagnostic) => Reason::Busy(Busy { code: diagnostic.to_owned(), class: class_told(error.unapplied_class()) }),
        None => invalid_request(error),
    }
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
        Fallback::Busy(kind) => return busy_refusal(kind, error.code.detail, error.diagnostic_code()),
        Fallback::Request(request) => request_fallback(error, request),
        Fallback::Gone => Reason::Gone(Gone::default()),
        Fallback::Unavailable => Reason::Unavailable(Empty {}),
        Fallback::Cancelled => Reason::Cancelled(Empty {}),
        Fallback::Internal => Reason::Internal(Empty {}),
    };
    refusal_step::specific_step(non_busy_anomaly_refusal(error), fallback)
}

fn request_fallback(error: &Anomaly, request: refusal_step::RequestFallback) -> Reason {
    use refusal_step::RequestFallback;
    match request {
        RequestFallback::Conflict => conflict_reason(error),
        RequestFallback::Incorrect => Reason::InvalidRequest(Default::default()),
        RequestFallback::Forbidden => Reason::Forbidden(Empty {}),
        RequestFallback::NotFound(missing) => absent_reason(missing, error.code.detail),
        RequestFallback::Unsupported => Reason::Unsupported(Unsupported { feature: error.code.name.to_owned() }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_wire::error::v1::OverloadDimension;
    use rtdb_value::error::{Code, FaultKind, HeldSuspension, InterruptedKind, MovedHead, Overload, RouteRefusal, UnavailableKind, UnsupportedKind};

    #[test]
    fn a_refused_grant_keeps_its_identity_and_independent_observations() {
        use rtdb_value::error::RejectedGrantRoot;

        for current_version in [None, Some(u64::MAX)] {
            for pool in [None, Some("source")] {
                let root = RejectedGrantRoot { id: "reader", version: 0, current_version, pool };
                let error = Anomaly::from_code(CAPABILITY_REFUSED, "").with_rejected_grant_root(root);
                assert_eq!(anomaly_refusal(&error), Some(Reason::Unauthorized(Unauthorized {
                    root_id: Some("reader".into()),
                    root_version: Some(0),
                    current_root_version: current_version,
                    root_pool: pool.map(str::to_owned),
                    ..Default::default()
                })));
            }
        }
    }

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
        use proto::{PoolNotEmpty, pool_not_empty::Kind as Work};

        let refusal = Anomaly::from_code(public::POOL_NOT_EMPTY.code(), "refused");
        let told = |error: &Anomaly| match reason_for_anomaly(error) {
            Reason::PoolNotEmpty(told) => told,
            other => panic!("{other:?}"),
        };
        assert_eq!(told(&refusal), PoolNotEmpty::default(), "an earlier build names nothing, and the kind is absent");
        for (work, kind) in [
            (PoolWork::Route, Work::Route), (PoolWork::Attach, Work::Attach), (PoolWork::Timer, Work::Timer),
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
    fn only_a_missing_feature_uses_the_unsupported_code() {
        let error = Anomaly::from_code(ERASE_FAMILY, "later");
        let expected = |name: &str| Reason::Unsupported(Unsupported { feature: name.to_owned() });
        assert_eq!(reason_for_anomaly(&error), expected(ERASE_FAMILY.name));
        assert_eq!(reason_for_anomaly(&error.with_context("feature", "".into())), expected(""));
    }

    #[test]
    fn only_the_exact_route_cause_reports_an_ended_database() {
        for (error, expected) in [
            (Anomaly::ended(), GoneCause::Ended),
            (Anomaly::gone("ended"), GoneCause::Unspecified),
            (Anomaly::gone("ended").with_context("cause", "ended-later".into()), GoneCause::Unspecified),
        ] {
            assert_eq!(anomaly_refusal(&error), Some(Reason::Gone(Gone { cause: expected.into(), ..Default::default() })));
        }
    }

    #[test]
    fn route_and_reservation_precedence_uses_the_original_kind_and_detail() {
        use anomaly_step::early_step;

        let moved = Kind::Route(RouteRefusal::Moved { pool: "pool-a".into(), generation: u64::MAX });
        let disabled = Some(public::RESERVATION_DISABLED);
        assert!(matches!(early_step(&moved, disabled), Early::Moved("pool-a", u64::MAX)));
        assert!(matches!(early_step(&Kind::Route(RouteRefusal::Gone), disabled), Early::Gone));
        let seat = Kind::Route(RouteRefusal::NotSeat);
        let writer = Kind::Route(RouteRefusal::NoWriter);
        assert!(matches!(early_step(&seat, None), Early::NotSeat));
        assert!(matches!(early_step(&writer, None), Early::NoWriter));
        for kind in [seat, writer] {
            assert!(matches!(early_step(&kind, Some(public::TABLE)), Early::ByLeaf));
            assert!(matches!(early_step(&kind, disabled), Early::ReservationDisabled));
        }
        let feature = Kind::Unsupported(UnsupportedKind::Unsupported);
        assert!(matches!(early_step(&feature, disabled), Early::ReservationDisabled));
        assert!(matches!(early_step(&feature, None), Early::Unsupported));
    }

    #[test]
    fn invalid_predicate_preserves_cause_through_status() {
        use prost::Message;
        let error = Anomaly::from_code(rtdb_schema::errors::INVALID_PREDICATE, "bounded read rejected");
        let refusal = proto::Refusal::new(reason_for_anomaly(&error), proto::RefusalEffect::NotApplied);
        let status = rtdb_wire::status::Status::with_details(rtdb_wire::status::Code::InvalidArgument, "outer message", refusal.encode_to_vec().into());
        let cause = proto::refusal::InvalidPredicateDetail::from_status(status);
        assert_eq!(cause.code, error.code.name);
        assert_eq!(cause.detail, "bounded read rejected");
    }

    #[test]
    fn missing_malformed_or_unrelated_evidence_uses_the_outer_predicate_message() {
        use prost::Message;
        let other = proto::Refusal::new(Reason::Forbidden(Empty {}), proto::RefusalEffect::NotApplied);
        for bytes in [Vec::new(), vec![0xff], other.encode_to_vec()] {
            let status = rtdb_wire::status::Status::with_details(
                rtdb_wire::status::Code::InvalidArgument, "outer message", bytes.into(),
            );
            let cause = proto::refusal::InvalidPredicateDetail::from_status(status);
            assert_eq!(cause.code, rtdb_schema::errors::INVALID_PREDICATE.name);
            assert_eq!(cause.detail, "outer message");
        }
    }

    #[test]
    fn row_window_is_a_kind_independent_of_diagnostics() {
        let row = rtdb_value::errors::ROW_PAGE_UNBOUNDED;
        let error = Anomaly::from_code(row.clone(), "invalid predicate");
        assert!(matches!(reason_for_anomaly(&error), Reason::RowPageUnbounded(_)));
        let decoded = rtdb_wire::error_codec::decode_anomaly(&rtdb_wire::error_codec::encode_anomaly(&error));
        assert_eq!(decoded.kind, Kind::Incorrect(IncorrectKind::LimitExceeded(AnomalyLimit::RequestSize)));
        let name_only = public::INVALID_PREDICATE.named(row.name);
        assert!(matches!(reason_for_anomaly(&Anomaly::from_code(name_only, row.name)), Reason::InvalidPredicate(_)));
    }

    #[test]
    fn only_withdrawal_and_unrecordable_decisions_override_cancelled_and_internal() {
        for (kind, specific, expected) in [
            (Kind::Interrupted(InterruptedKind::Withdrawn), true, Reason::Withdrawn(Empty {})),
            (Kind::Interrupted(InterruptedKind::Cancelled), false, Reason::Cancelled(Empty {})),
            (Kind::Fault(FaultKind::UnrecordableDecision), true, Reason::UnrecordableDecision(Empty {})),
            (Kind::Fault(FaultKind::Internal), false, Reason::Internal(Empty {})),
        ] {
            let error = Anomaly::from_code(kind.code(), "refused");
            assert_eq!(anomaly_refusal(&error).as_ref(), specific.then_some(&expected));
            assert_eq!(reason_for_anomaly(&error), expected);
        }
    }

    #[test]
    fn data_replies_preserve_absence_floor_and_native_budget() {
        let reason = |code: Code| reason_for_anomaly(&Anomaly::from_code(code, "refused"));
        assert!(matches!(reason(Kind::Unavailable(UnavailableKind::KeyMissing).code()), Reason::KeyMissing(_)));
        assert!(matches!(reason(public::SEGMENT_EXPIRED.code()), Reason::Unavailable(_)));
        assert!(matches!(reason(public::GENERATION_BELOW_FLOOR.code()),
            Reason::GenerationBelowFloor(floor) if floor == Default::default()));
        // Unrun.
        use proto::refusal::StorageRefusal::{GuardConflict, Unspecified};
        for (later, class) in [
            (ConflictKind::ReadExpired, Unspecified), (ConflictKind::OptimisticConflict, GuardConflict),
            (ConflictKind::SerializationFailure, GuardConflict),
        ] {
            let code = Kind::Conflict(later.clone()).name().to_owned();
            assert_eq!(reason(Kind::Conflict(later).code()), Reason::Busy(Busy { code, class: class.into() }));
        }
        assert!(matches!(reason(Kind::Conflict(ConflictKind::Conflict).code()), Reason::InvalidRequest(_)));
        for class in [AnomalyLimit::MemoryBudget, AnomalyLimit::Configuration, AnomalyLimit::Program,
            AnomalyLimit::MessageSize, AnomalyLimit::RequestSize, AnomalyLimit::QuerySpill, AnomalyLimit::KeySize,
            AnomalyLimit::RowCount, AnomalyLimit::RecordSize, AnomalyLimit::BatchSize, AnomalyLimit::SeriesBytes,
            AnomalyLimit::PinCount] {
            let number = table::refused_limit_number(class);
            assert_eq!(table::refused_limit_of(number), Some(class));
            assert_eq!(format!("{:?}", LimitKind::try_from(number).unwrap()), format!("{class:?}"), "the table and the schema give one name");
            match reason(Kind::Incorrect(IncorrectKind::LimitExceeded(class)).code()) {
                Reason::LimitExceeded(bound) => assert_eq!(table::refused_limit_of(bound.kind), Some(class)),
                Reason::CapacityExceeded(capacity) => assert!(capacity.pin_class != 0 || !capacity.pin_account.is_empty()),
                other => panic!("Lost {class:?} in {other:?}"),
            }
        }
    }

    #[test]
    fn only_a_valid_qualified_name_identifies_the_missing_table() {
        let missing = Anomaly::from_code(public::TABLE.code(), "unknown table");
        let table = |error: &Anomaly| match reason_for_anomaly(error) {
            Reason::UnknownTable(detail) => detail.table,
            other => panic!("{other:?}"),
        };
        assert_eq!(table(&missing), None);
        assert_eq!(table(&missing.clone().with_table("notes")), None);
        assert_eq!(table(&missing.with_table("app.notes")), Some(proto::Table {
            schema: "app".into(), name: "notes".into(),
        }));
    }

    #[test]
    fn pin_capacity_keeps_class_and_account_independently() {
        let full = Anomaly::from_code(Kind::Incorrect(IncorrectKind::LimitExceeded(AnomalyLimit::PinCount)).code(), "full");
        let fields = |error: &Anomaly| match reason_for_anomaly(error) {
            Reason::CapacityExceeded(detail) => (detail.pin_class, detail.pin_account.to_vec()),
            other => panic!("{other:?}"),
        };
        let class = full.clone().with_context("pin-class", "read".into());
        let account = full.with_context("pin-account", "00".repeat(32).into());
        let number = rtdb_history::history_pin::refused_class(&class).unwrap().number();
        assert_eq!(fields(&class), (number, vec![]));
        assert_eq!(fields(&account), (0, vec![0; 32]));
        assert_eq!(fields(&account.with_context("pin-class", "read".into())), (number, vec![0; 32]));
    }

    #[test]
    fn only_a_database_that_is_absent_is_refused_gone() {
        let reason = |kind: Code| reason_for_anomaly(&Anomaly::from_code(kind, "refused"));
        for kind in [Kind::NotFound(NotFoundKind::Database).code(), public::NO_HEAD.code()] {
            assert!(matches!(reason(kind.clone()), Reason::Gone(_)), "{kind:?}");
        }
        for kind in [Kind::NotFound(NotFoundKind::NotFound).code(), public::FOUNDER_UNDECLARED.code(), public::TABLE.code(),
            public::MISSING_OBJECT.code(), Kind::NotFound(NotFoundKind::KeyExpired).code(), public::CUT_RETIRED.code(), Kind::NotFound(NotFoundKind::NotRetained).code(),
            public::CUT_UNSEALABLE.code(), public::INCOMPLETE_HISTORY.code()] {
            assert!(!matches!(reason(kind.clone()), Reason::Gone(_)), "{kind:?}");
        }
        assert!(matches!(reason(public::MISSING_OBJECT.code()), Reason::Unavailable(_)), "a missing object may only be out of reach");
        assert!(matches!(reason(Kind::NotFound(NotFoundKind::NotRetained).code()), Reason::BasisRetired(_)));
    }

    const CAPABILITY_REFUSED: Code = Code::new("rtdb.auth/workload-grant", Kind::Forbidden(ForbiddenKind::PermissionDenied));
    const CLAIMED_ID_TAKEN: Code = public::ID_TAKEN.named("rtdb.multi/claimed-id-taken");
    const ERASE_FAMILY: Code = Code::new("rtdb/erase-family", Kind::Unsupported(UnsupportedKind::Unsupported));
    const FRAME_UNAVAILABLE: Code = public::INCOMPLETE_HISTORY.named("rtdb.adapter/frame-unavailable");
    const IDEMPOTENCY_KEY: Code = public::KEY_CONFLICT.named("rtdb/idempotency-key");
    const KEY_EXPIRED: Code = Code::new("rtdb/key-expired", Kind::NotFound(NotFoundKind::KeyExpired));
    const NO_WRITER: Code = Code::new("rtdb/no-writer", Kind::Route(RouteRefusal::NoWriter));
    const PIN_CONFLICT: Code = public::PIN_CONFLICT.named("rtdb/pin-conflict");
    const PIN_OUT_OF_WINDOW: Code = public::OUT_OF_WINDOW.named("rtdb/pin-out-of-window");
    const PIPELINE_FULL: Code = Code::new("rtdb/pipeline-full", Kind::Busy(rtdb_value::error::BusyKind::Busy));
    const WRITER_QUARANTINED: Code = public::QUARANTINED.named("rtdb/writer-quarantined");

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
    fn a_fence_without_a_complete_scope_still_reports_suspension_but_no_cut() {
        let mut error = Anomaly::suspended(&held_scope([7; 16]), Some((40, Some(4_000))));
        assert!(error.context.remove("writer-epoch").is_some());
        assert!(error.suspension_fence().is_some());
        assert_eq!(anomaly_refusal(&error), Some(Reason::Suspended(Suspended::default())));
    }

    #[test]
    fn only_a_delayed_retry_or_an_unremedied_head_race_repeats_the_request() {
        use anomaly_step::conflict_retry_step;
        use rtdb_value::outcome::Retry;

        for retry in [Retry::Never, Retry::Now, Retry::ResolveFirst] {
            assert!(!conflict_retry_step(retry, false, false, None::<()>));
            assert!(conflict_retry_step(retry, true, false, None::<()>));
            assert!(!conflict_retry_step(retry, true, true, None::<()>));
            assert!(!conflict_retry_step(retry, true, false, Some(Remedy::LastCommitOutdated)));
        }
        assert!(conflict_retry_step(Retry::Later, false, true, Some(Remedy::LastCommitOutdated)));
    }

    #[test]
    fn a_version_mismatch_and_a_head_race_share_a_detail_but_only_the_race_retries() {
        let changed = Anomaly::from_code(rtdb_domain::errors::TABLE_VERSIONS_MOVED, "");
        let raced = Anomaly::from_code(public::HEAD_MOVED.code(), "");
        assert_eq!(changed.code.detail, raced.code.detail);
        assert!(matches!(reason_for_anomaly(&changed), Reason::InvalidRequest(_)));
        assert!(matches!(reason_for_anomaly(&raced), Reason::Busy(busy) if busy.code == raced.diagnostic_code()));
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
        let raced = Anomaly::from_code(public::HEAD_MOVED.named("rtdb/head-moved"), "another seal won");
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
    }

    #[test]
    fn unrelated_limits_ignore_numeric_context_even_at_the_row_boundary() {
        for class in [AnomalyLimit::BatchSize, AnomalyLimit::RecordSize, AnomalyLimit::MemoryBudget] {
            let code = Kind::Incorrect(IncorrectKind::LimitExceeded(class)).code();
            let error = Anomaly::from_code(code, "limit").with_context("limit", 0u64.into());
            assert_eq!(anomaly_refusal(&error), Some(Reason::LimitExceeded(LimitExceeded {
                kind: table::refused_limit_number(class), limit: None, feed_item: None,
            })));
        }
        let vector = Anomaly::from_code(rtdb_index::errors::VECTOR_WORK, "work").with_context("limit", 42u64.into());
        assert_eq!(anomaly_refusal(&vector), Some(Reason::VectorWork(VectorWork { expected_calibration_bound: None })));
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
            (Kind::Conflict(ConflictKind::Fenced).code(), Reason::Fenced(Fenced { epoch: Some(3) })),
            (public::NAME_TAKEN.code(), Reason::NameTaken(NameTaken { name: "orders".into() })),
            (public::FORK_ID_SPENT.code(), Reason::ForkIdSpent(Empty {})),
            (public::BIRTH_ENDED_UNBORN.code(), Reason::BirthEndedUnborn(Empty {})),
            (Kind::Conflict(ConflictKind::BirthPoolUncovered).code(), Reason::BirthPoolUncovered(Empty {})),
            (public::NO_BIRTH_POOL.code(), Reason::NoBirthPool(Empty {})),
            (Kind::Unavailable(UnavailableKind::ReplicationDiffers).code(), Reason::ReplicationDiffers(Empty {})),
            (Kind::Fault(FaultKind::UnrecordableDecision).code(), Reason::UnrecordableDecision(Empty {})),
            (public::RESTORE_GIVEN_UP.code(), Reason::RestoreGivenUp(Empty {})),
            (Kind::Conflict(ConflictKind::Erased { unit: b"subject".to_vec() }).code(), Reason::Erased(Erased { mutation_index: None, unit: b"subject".to_vec().into() })),
            (public::EXPIRED.code(), Reason::Expired(Expired { mutation_index: None })),
            (Kind::Interrupted(InterruptedKind::Withdrawn).code(), Reason::Withdrawn(Empty {})),
            (public::CAPACITY_EXCEEDED.code(), Reason::CapacityExceeded(CapacityExceeded::default())),
            (public::POOL_NOT_EMPTY.code(), Reason::PoolNotEmpty(Default::default())),
            (public::POOL_CLOSED.code(), Reason::PoolClosed(Empty {})),
            (public::TABLE.code(), Reason::UnknownTable(UnknownTable { table: None })),
            (public::ASSERT_FAILED.code(), Reason::AssertFailed(Default::default())),
            (public::RESERVATION_DISABLED.code(), Reason::ReservationDisabled(Empty {})),
            (public::INVALID_PREDICATE.code(), Reason::InvalidPredicate(proto::refusal::InvalidPredicateDetail { code: "rtdb.test/any-text".into(), detail: String::new() })),
            (public::MEMBER_IPV4.code(), Reason::MemberIpv4(Empty {})),
            (public::INVALID_READ_WITNESS.code(), Reason::InvalidReadWitness(Default::default())),
            (Kind::Incorrect(IncorrectKind::RowPageUnbounded).code(), Reason::RowPageUnbounded(Empty {})),
            (public::ERASED_AGGREGATE_FIELD.code(), Reason::ErasedAggregateField(Empty {})),
            (public::PROTECTED_ROW_UNREADABLE.code(), Reason::ProtectedRowUnreadable(Empty {})),
            (public::CONSTRAINT_ABOVE_WRITER.code(), Reason::ConstraintAboveWriter(Empty {})),
        ];
        for (kind, reason) in cases {
            let error = Anomaly::from_code(Code { name: "rtdb.test/any-text", ..kind.clone() }, "")
                .with_epoch_in_force(3).with_taken_name("orders");
            assert_eq!(anomaly_refusal(&error), Some(reason), "{kind:?}");
        }
        let stale = Anomaly::from_code(public::WRITER_EPOCH_STALE.named("rtdb.test/any-text"), "")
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
