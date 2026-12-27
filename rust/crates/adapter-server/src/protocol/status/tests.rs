use super::*;
use crate::protocol::{
    proto::{self, Cut, refusal::{self, Gone, GoneCause, OverloadDimension, Overloaded}},
    fields,
};
const ROW_DEADLINE_LIMIT: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.adapter/row-deadline-limit", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::LimitExceeded(rtdb_value::error::LimitKind::RowDeadlines)));

#[test]
fn malformed_predicates_have_distinct_cursor_subscription_and_lifecycle_answers() {
    use rtdb_value::error::{ForbiddenKind, IncorrectKind};

    let invalid = Anomaly::from_code(Kind::Incorrect(IncorrectKind::InvalidPredicate).code(), "predicate");
    assert!(matches!(routed_refusal(RefusalSite::SectionCursor, &invalid), Reason::RankedContinuationStale(_)));
    assert!(matches!(crate::protocol::watch::watch_subscription_refusal(&invalid), Reason::InvalidRequest(_)));
    assert!(matches!(crate::protocol::lifecycle::refusal(&invalid), Reason::InvalidPredicate(_)));
    let denied = Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(), "denied");
    assert!(matches!(crate::protocol::watch::watch_subscription_refusal(&denied), Reason::Forbidden(_)));
    assert!(matches!(crate::protocol::lifecycle::refusal(&denied), Reason::Unauthorized(_)));
}

#[test]
fn only_an_unrecorded_open_refusal_inherits_the_exchange_append_fact() {
    use crate::protocol::SubmitResult;
    for recorded in [true, false] {
        for effect in [RefusalEffect::MayHaveApplied, RefusalEffect::NotApplied] {
            for prior in [true, false] {
                let result = SubmitResult::Refused {
                    recorded_at: recorded.then(Cut::default), reason: Reason::Unavailable(Empty {}), site: None,
                    effect, evidence: None, appended_nothing: prior,
                }.of_exchange(!prior);
                let SubmitResult::Refused { recorded_at, appended_nothing, .. } = result else { panic!("refusal") };
                assert_eq!(recorded_at.is_some(), recorded);
                assert_eq!(appended_nothing != prior, !recorded && effect == RefusalEffect::MayHaveApplied);
            }
        }
    }
}

#[test]
fn only_a_feed_that_asked_for_a_pin_ends_unsettled() {
    use refusal::{Effect, Reason};

    let lost = || rtdb_adapter_api::status::invalid_request_status("the feed ended");
    for (pin, expected) in [(FeedPin::Unasked, Effect::NotApplied), (FeedPin::Asked, Effect::MayHaveApplied), (FeedPin::Held, Effect::MayHaveApplied)] {
        let status = feed_status(pin, lost());
        assert_eq!((status.code(), status.message()), (tonic::Code::InvalidArgument, "the feed ended"));
        let refusal = decode_status_refusal(&status).unwrap();
        assert_eq!(refusal.effect(), expected);
        assert!(matches!(refusal.reason, Some(Reason::InvalidRequest(_))));
        assert_eq!(decode_status_refusal(&feed_open_status(pin, lost())).unwrap().effect(), Effect::NotApplied);
    }
    let bare = decode_status_refusal(&feed_open_status(FeedPin::Asked, Status::unavailable("lost"))).unwrap();
    assert_eq!(bare.effect(), Effect::MayHaveApplied);
}

#[test]
fn every_adapter_rpc_has_a_verb_or_an_operator_owned_outcome() {
    use std::collections::BTreeSet;

    let declared: BTreeSet<_> = [
        include_str!("../../../../../proto/rtdb.data.v1.proto"),
        include_str!("../../../../../proto/rtdb.cell.v1.proto"),
        include_str!("../../../../../proto/rtdb.admin.v1.proto"),
        include_str!("../../../../../proto/rtdb.operator.v1.proto"),
    ].into_iter().flat_map(|source| {
        source.lines().filter_map(|line| line.trim_start().strip_prefix("rpc "))
            .filter_map(|line| line.split_once('(').map(|(name, _)| name))
    }).collect();
    let classified: BTreeSet<_> = Verb::ALL.iter().map(|verb| verb.name()).collect();
    let operator_owned = BTreeSet::from([
        "Admin", "Drain", "FinishBlock", "Move", "ReadStoreAdmission", "SetReservationLimits", "SetStoreAdmission",
    ]);
    assert!(classified.is_disjoint(&operator_owned));
    let covered: BTreeSet<_> = classified.union(&operator_owned).copied().collect();
    assert_eq!(declared, covered);
}

#[test]
fn retired_reaction_sources_require_reevaluation_after_a_definite_refusal() {
    use rtdb_value::error::{ConflictKind, Kind, Retry};

    let error = Anomaly::from_code(Kind::Conflict(ConflictKind::ReactionSourcesRetired).code(),
        "The owner retired refused sources from the firing");
    assert_eq!(error.retry(), Retry::Never);
    let status = status_from_anomaly(error, RefusalEffect::NotApplied);
    assert_eq!(status.code(), Code::FailedPrecondition);
    let refusal = decode_status_refusal(&status).unwrap();
    assert_eq!(refusal.effect(), Effect::NotApplied);
    let reason = refusal.reason.unwrap();
    assert_eq!(reason, Reason::ReactionSourcesRetired(Empty {}));
    assert_eq!(WriteRefused::settled(reason).effect(Verb::Submit), RefusalEffect::NotApplied);
}

#[test]
fn stable_actor_and_configuration_drift_refusals_are_distinct_definite_permission_refusals() {
    use rtdb_value::error::{ForbiddenKind, Kind, Retry};

    for (leaf, expected) in [
        (ForbiddenKind::NoStableActor, Reason::NoStableActor(Empty {})),
        (ForbiddenKind::ConfigurationDrift, Reason::ConfigurationDrift(Empty {})),
    ] {
        let error = Anomaly::from_code(Kind::Forbidden(leaf).code(), "refused");
        assert_eq!(error.retry(), Retry::Never);
        let status = status_from_anomaly(error, RefusalEffect::NotApplied);
        assert_eq!(status.code(), Code::PermissionDenied);
        let refusal = decode_status_refusal(&status).unwrap();
        assert_eq!(refusal.effect(), Effect::NotApplied);
        let reason = refusal.reason.unwrap();
        assert_eq!(reason, expected);
        assert_ne!(reason, Reason::Unauthorized(Default::default()));
        assert_eq!(status_code(&reason), Code::PermissionDenied);
        assert_eq!(WriteRefused::settled(reason).effect(Verb::Submit), RefusalEffect::NotApplied);
    }
}

fn all_reasons() -> Vec<Reason> {
    vec![
        Reason::RetryUnverifiable(refusal::RetryUnverifiable { position: 1 }),
        Reason::BasisRetired(refusal::BasisRetired {
            cause: refusal::RetiredCause::Floor.into(),
            floor: Some(1),
            guard_index: None,
        }),
        Reason::CursorExpired(refusal::CursorExpired {
            end: None,
            restores: None,
        }),
        Reason::LogRegressed(refusal::LogRegressed { head: None }),
        Reason::BackupErased(refusal::BackupErased { erase_at: 1 }),
        Reason::Fenced(refusal::Fenced { fence: None, current: None, raised_at: None, epoch: Some(2) }),
        Reason::NotAfterPredecessor(refusal::NotAfterPredecessor {
            predecessor_micros: Some(10),
        }),
        Reason::LeadsTooFar(Empty {}),
        Reason::AssertFailed(refusal::AssertFailed {
            guard_index: Some(0),
            dedicated_turn: Some(proto::DedicatedTurnGrant {
                ticket: Some(proto::DedicatedTurnTicket {
                    database_id: Bytes::from_static(&[9; 16]), sequence: 4, lapse_micros: Some(30),
                }),
                lease_micros: 10,
            }),
            competitor_version: None,
        }),
        Reason::KeyConflict(Empty {}),
        Reason::KeyExpired(Empty {}),
        Reason::KeyMissing(Empty {}),
        Reason::Unavailable(Empty {}),
        Reason::ReplicationDiffers(Empty {}),
        Reason::Unauthorized(refusal::Unauthorized {
            root_id: Some("operator".into()), root_version: Some(3), current_root_version: Some(5), root_pool: None, outside_footprint_audience: false, outside_pool_ceiling: false,
        }),
        Reason::HistoryTruncated(Cut::default()),
        Reason::Unindexed(Empty {}),
        Reason::CounterBound(refusal::CounterBound { mutation_index: 0 }),
        Reason::Withheld(Empty {}),
        Reason::IncompleteHistory(Empty {}),
        Reason::ClockExhausted(Empty {}),
        Reason::BasisAfterPredecessor(refusal::BasisAfterPredecessor {
            guard_index: Some(0),
            predecessor: 1,
        }),
        Reason::CounterType(refusal::CounterType { mutation_index: 0 }),
        Reason::ZeroVector(refusal::ZeroVector { mutation_index: 0, code: "rtdb.vector/zero-norm".into() }),
        Reason::EpochExhausted(Empty {}),
        Reason::Overloaded(Overloaded {
            dimension: OverloadDimension::Connections.into(),
        }),
        Reason::Gone(Gone {
            cause: GoneCause::Dropped.into(),
            rescope: None,
            current_scope: None,
        }),
        Reason::Moved(refusal::Moved { pool: "p2".into(), route_generation: 2 }),
        Reason::NotWriter(Empty {}),
        Reason::NotSeat(Empty {}),
        Reason::GenerationEnded(Empty {}),
        Reason::Withdrawn(Empty {}),
        Reason::UnitErasedSinceDecision(Empty {}),
        Reason::EraseRetired(Empty {}),
        Reason::ErasureBehind(Empty {}),
        Reason::EraseStagingHeld(Empty {}),
        Reason::ErasureFenced(Empty {}),
        Reason::Redirect(refusal::Redirect {
            node: Some("n1".into()),
            addr: None,
        }),
        Reason::NotResident(refusal::NotResident {
            hint: Some(refusal::Redirect {
                node: Some("n2".into()),
                addr: Some("10.0.0.2:443".into()),
            }),
        }),
        Reason::OutOfWindow(refusal::OutOfWindow {
            latest_until_micros: Some(100), earliest_until_micros: Some(50),
        }),
        Reason::UnknownTable(refusal::UnknownTable { table: None }),
        Reason::NotErasable(Empty {}),
        Reason::InvalidPredicate(refusal::InvalidPredicateDetail { code: rtdb_typed::errors::INVALID_PREDICATE.name.into(), detail: "invalid filter".into() }),
        Reason::UnitIdTooShort(Empty {}),
        Reason::RowPageUnbounded(Empty {}),
        Reason::HoldUnfound(refusal::HoldUnfound { mutation_index: Some(1), places: vec![0, 2] }),
        Reason::FencesUnconfirmed(refusal::FencesUnconfirmed::default()),
        Reason::FencesUnenrolled(refusal::FencesUnenrolled::default()),
        Reason::IncarnationChanged(Empty {}),
        Reason::FenceLineageSuperseded(refusal::FenceLineageSuperseded::default()),
        Reason::Busy(refusal::Busy { code: "rtdb/fence-registers-unavailable".into(), ..Default::default() }),
        Reason::FenceEnrolledCellMove(Empty {}),
        Reason::Forbidden(Empty {}),
        Reason::DatabaseIdTaken(Empty {}),
        Reason::Unsupported(Unsupported {
            feature: "test.feature".into(),
        }),
        Reason::PinConflict(Empty {}),
        Reason::FeedPinLapsed(Empty {}),
        Reason::NameTaken(refusal::NameTaken {
            name: "orders".into(),
        }),
        Reason::NoDecision(Empty {}),
        Reason::HeadMoved(refusal::HeadMoved {
            head: None,
            head_version: 0,
            held: None,
        }),
        Reason::NotForkedAt(refusal::NotForkedAt { fork_cut: None }),
        Reason::Terminal(refusal::Terminal {
            successor_database_id: Bytes::new(),
            r#final: None,
        }),
        Reason::SealUnavailable(refusal::SealUnavailable { cut: None }),
        Reason::Suspended(refusal::Suspended {
            scope: None,
            fence_cut: None,
        }),
        Reason::WriterQuarantined(Empty {}),
        Reason::WriterEpochStale(refusal::WriterEpochStale {
            current_scope: None,
        }),
        Reason::CutRetired(refusal::CutRetired { cut: None }),
        Reason::CutUnsealable(refusal::CutUnsealable { cut: None, inherited_through: None }),
        Reason::CertificateRequired(refusal::CertificateRequired { cut: None }),
        Reason::Undone(refusal::Undone {
            restored_marker: None,
            cap: None,
        }),
        Reason::ForkReservationMissing(Empty {}),
        Reason::SplitChildRejected(refusal::SplitChildRejected {
            child_database_id: Bytes::new(),
            cause: refusal::split_child_rejected::Cause::NotReserved.into(),
        }),
        Reason::AppendEnvelopeExceeded(Empty {}),
        Reason::ForkAttachSelected(Empty {}),
        Reason::ForkDiscardSelected(Empty {}),
        Reason::ForkIdSpent(Empty {}),
        Reason::BirthEndedUnborn(Empty {}),
        Reason::BirthPoolUncovered(Empty {}),
        Reason::NoBirthPool(Empty {}),
        Reason::LifecycleCapabilityRequired(Empty {}),
        Reason::UnrecordableDecision(Empty {}),
        Reason::RestoreGivenUp(Empty {}),
        Reason::PoolHeadReplayHistoryLoss(refusal::PoolHeadReplayHistoryLoss {
            interval: None,
        }),
        Reason::LimitExceeded(LimitExceeded {
            kind: LimitKind::RowDeadlines.into(),
            limit: Some(rtdb_history::row_deadline::MAX_ROW_DEADLINES as u64),
            feed_item: None,
        }),
        crate::protocol::change_feed::feed_item_bytes_refusal(
            refusal::feed_item_position::Position::Cell(refusal::feed_item_position::Cell {
                database_id: Bytes::from_static(&[7; 16]), head_version: 11, source_id: 3, source_sequence: 4,
            }),
            crate::protocol::change_feed::MAX_GRPC_MESSAGE_BYTES,
        ),
        crate::protocol::change_feed::feed_item_bytes_refusal(
            refusal::feed_item_position::Position::Row(refusal::feed_item_position::Row {
                commit: Some(crate::protocol::proto::Cut {
                    database_id: Bytes::from_static(&[7; 16]), position: Some(11), time_micros: Some(33),
                }),
                event: Some(crate::protocol::proto::ChangeEventPosition { event_key: Bytes::from_static(&[4; 32]), interest: 2 }),
            }),
            crate::protocol::change_feed::MAX_GRPC_MESSAGE_BYTES,
        ),
        Reason::OutsideWindow(refusal::OutsideWindow {
            side: refusal::outside_window::Side::Early.into(),
        }),
        Reason::InvalidRequest(Default::default()),
        Reason::InvalidMutation(refusal::InvalidMutation { mutation_index: 0 }),
        Reason::IncompatibleDefinition(refusal::IncompatibleDefinition { mutation_index: 0, table: None }),
        Reason::IndexBuilding(refusal::IndexBuilding { mutation_index: 0, coverage: None }),
        Reason::LedgerClass(Empty {}),
        Reason::Erased(refusal::Erased { mutation_index: Some(0), unit: b"subject".to_vec().into() }),
        Reason::GenerationBelowFloor(refusal::GenerationBelowFloor {
            mutation_index: Some(0), protection: Bytes::from_static(&[9; 32]), generation: Some(7), minimum_generation: Some(8),
        }),
        Reason::Expired(refusal::Expired { mutation_index: Some(0) }),
        Reason::RowAbsent(refusal::RowAbsent { mutation_index: Some(0) }),
        Reason::Duplicate(refusal::Duplicate::default()),
        Reason::ScopedEvidenceMoved(Empty {}),
        Reason::CapacityExceeded(refusal::CapacityExceeded::default()),
        Reason::ConstraintAboveWriter(Empty {}),
        Reason::PoolNotEmpty(refusal::PoolNotEmpty::default()),
        Reason::PoolClosed(Empty {}),
        Reason::GrantRootRotationStale(Default::default()),
        Reason::GrantRootRotationNotAuthorized(Empty {}),
        Reason::ProtectedRowUnreadable(Empty {}),
        Reason::InvalidReadWitness(Default::default()),
        Reason::ErasedAggregateField(Empty {}),
        Reason::ClientAdmissionTagInvalid(Empty {}),
        Reason::ClientAdmissionTagTooLarge(Empty {}),
        Reason::RetryBirthRebound(Empty {}),
        Reason::RetryHistoryLost(Empty {}),
        Reason::RetryAnotherPlace(Empty {}),
        Reason::ReactionAuthorityRevoked(Empty {}),
        Reason::NoStableActor(Empty {}),
        Reason::ConfigurationDrift(Empty {}),
        Reason::ReactionSourcesRetired(Empty {}),
        Reason::HistoryLost(Default::default()),
        Reason::NothingLost(Empty {}),
        Reason::ReadOvertaken(Empty {}),
        Reason::ErasureIssuedByAncestor(refusal::ErasureIssuedByAncestor { issuer_database_id: Some(Bytes::from_static(&[7; 16])) }),
        Reason::VectorUncalibrated(refusal::VectorUncalibrated { expected_calibration_bound: Some(0.25) }),
        Reason::VectorWork(refusal::VectorWork { expected_calibration_bound: Some(0.25) }),
        Reason::Internal(Empty {}),
        Reason::Cancelled(Empty {}),
        Reason::FounderUndeclared(Empty {}),
        Reason::FounderAuthorityIntegrity(Empty {}),
        Reason::NotAFounder(Empty {}),
    ]
}

fn is_ambiguous_after_write_handoff(reason: &Reason) -> bool {
    matches!(
        reason,
        Reason::Unavailable(_)
            | Reason::ReplicationDiffers(_)
            | Reason::SealUnavailable(_)
            | Reason::RetryUnverifiable(_)
            | Reason::RetryHistoryLost(_)
            | Reason::RetryAnotherPlace(_)
            | Reason::KeyExpired(_)
            | Reason::KeyMissing(_)
            | Reason::Cancelled(_)
            | Reason::Internal(_)
    )
}

#[test]
fn a_submit_session_ends_on_a_refusal_against_its_binding_or_of_a_request_that_can_still_apply() {
    for reason in all_reasons() {
        let against_the_binding = matches!(
            reason,
            Reason::Unavailable(_)
                | Reason::ReplicationDiffers(_)
                | Reason::Fenced(refusal::Fenced { fence: None, .. })
                | Reason::WriterEpochStale(_)
                | Reason::LogRegressed(_)
                | Reason::HistoryTruncated(_)
                | Reason::Gone(_)
                | Reason::Moved(_)
                | Reason::NotWriter(_)
                | Reason::Redirect(_)
        );
        let final_for_its_key =
            matches!(reason, Reason::RetryUnverifiable(_) | Reason::KeyExpired(_) | Reason::AppendEnvelopeExceeded(_));
        let ends = |effect| ends_submit_session(&Refusal::new(reason.clone(), effect));
        assert_eq!(ends(RefusalEffect::NotApplied), against_the_binding, "{reason:?}");
        assert_eq!(ends(RefusalEffect::MayHaveApplied), against_the_binding || !final_for_its_key, "{reason:?}");
    }
    let named = Reason::Fenced(refusal::Fenced { fence: Some(Default::default()), ..Default::default() });
    assert_eq!(status_code(&named), Code::FailedPrecondition);
    assert!(!ends_submit_session(&Refusal::new(named.clone(), RefusalEffect::NotApplied)));
    assert!(ends_submit_session(&Refusal::new(named, RefusalEffect::MayHaveApplied)));
}

#[test]
fn rejected_grant_root_survives_ingress_and_typed_status_rendering() {
    use rtdb_value::error::{ForbiddenKind, Kind, RejectedGrantRoot};

    let root = RejectedGrantRoot { id: "operator", version: 3, current_version: Some(5), pool: None };
    let error = Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(), "rejected")
        .with_rejected_grant_root(root);
    let status = rtdb_grpc::login::auth_error(error);
    assert_eq!(status.code(), Code::Unauthenticated);
    assert_eq!(rtdb_wire::grpc::decode_status_anomaly(&status).unwrap().rejected_grant_root(), Some(root));
    let status = status_from_external(status, RefusalEffect::NotApplied);
    assert_eq!(decode_status_refusal(&status).unwrap().reason, Some(Reason::Unauthorized(refusal::Unauthorized {
        root_id: Some("operator".into()), root_version: Some(3), current_root_version: Some(5), root_pool: None, outside_footprint_audience: false, outside_pool_ceiling: false,
    })));
}

#[test]
fn founder_opening_status_round_trips_keep_the_definite_refusal() {
    use rtdb_value::error::{IncorrectKind, Kind, NotFoundKind};
    use rtdb_wire::{error::v1::ErrorKind, error_codec::encode_anomaly, grpc};

    for (kind, error_kind, reason, code) in [
        (Kind::NotFound(NotFoundKind::FounderUndeclared), ErrorKind::NotFoundFounderUndeclared,
            Reason::FounderUndeclared(Empty {}), Code::NotFound),
        (Kind::Incorrect(IncorrectKind::FounderAuthorityIntegrity), ErrorKind::IncorrectFounderAuthorityIntegrity,
            Reason::FounderAuthorityIntegrity(Empty {}), Code::InvalidArgument),
        (Kind::Incorrect(IncorrectKind::NotAFounder), ErrorKind::IncorrectNotAFounder,
            Reason::NotAFounder(Empty {}), Code::InvalidArgument),
    ] {
        let error = Anomaly::from_code(kind.code(), "founder opening refused");
        assert_eq!(encode_anomaly(&error).kind, error_kind as i32);
        assert_eq!(reason_for_anomaly(&error), reason);
        let relayed = status_from_external(grpc::anomaly(error), RefusalEffect::NotApplied);
        assert_eq!(relayed.code(), code);
        let refused = decode_status_refusal(&relayed).unwrap();
        assert_eq!(refused.effect(), Effect::NotApplied);
        assert_eq!(refused.reason, Some(reason));
    }
}

#[test]
fn erasure_refusals_keep_their_reason_effect_and_error_kind_through_hosted_status_paths() {
    use rtdb_value::error::{BusyKind, ConflictKind, Kind};
    use rtdb_wire::{error::v1::ErrorKind, error_codec::encode_anomaly, grpc};

    for (kind, error_kind, reason, code) in [
        (Kind::Conflict(ConflictKind::UnitErasedSinceDecision), ErrorKind::ConflictUnitErasedSinceDecision,
            Reason::UnitErasedSinceDecision(Empty {}), Code::Aborted),
        (Kind::Conflict(ConflictKind::EraseRetired), ErrorKind::ConflictEraseRetired,
            Reason::EraseRetired(Empty {}), Code::Aborted),
        (Kind::Busy(BusyKind::ErasureBehind), ErrorKind::BusyErasureBehind,
            Reason::ErasureBehind(Empty {}), Code::ResourceExhausted),
        (Kind::Busy(BusyKind::EraseStagingHeld), ErrorKind::BusyEraseStagingHeld,
            Reason::EraseStagingHeld(Empty {}), Code::FailedPrecondition),
        (Kind::Busy(BusyKind::ErasureFenced), ErrorKind::BusyErasureFenced,
            Reason::ErasureFenced(Empty {}), Code::FailedPrecondition),
    ] {
        let error = Anomaly::from_code(kind.code(), "erasure refusal");
        assert_eq!(encode_anomaly(&error).kind, error_kind as i32);
        assert_eq!(reason_for_anomaly(&error), reason);
        let refusal = Refusal::for_write(Verb::Submit, WriteRefused::settled(reason));
        assert_eq!(refusal.effect(), Effect::NotApplied);
        assert_eq!(status_from_refusal(refusal.clone(), "erasure refusal").code(), code);
        let direct = status_from_anomaly(error.clone(), RefusalEffect::NotApplied);
        let relayed = status_from_external(grpc::anomaly(error), RefusalEffect::NotApplied);
        for status in [direct, relayed] {
            assert_eq!(status.code(), code);
            assert_eq!(grpc::decode_status_anomaly(&status).unwrap().kind, kind);
            assert_eq!(decode_status_refusal(&status), Some(refusal.clone()));
        }
    }
}

#[test]
fn every_reason_and_verb_sets_a_non_unspecified_effect_and_round_trips_through_status() {
    let verbs = Verb::ALL;
    let reasons = all_reasons();

    for verb in verbs {
        for reason in &reasons {
            let ended_submit = *verb == Verb::Submit && matches!(reason, Reason::GenerationEnded(_));
            let pre = Refusal::for_verb(*verb, reason.clone(), false);
            assert_eq!(pre.reason.as_ref(), Some(reason));
            // Nothing compared the key's receipt, so no reason settles an earlier attempt under it.
            assert_eq!(pre.effect(), if verb.is_repeatable() { Effect::MayHaveApplied } else { Effect::NotApplied });
            assert_eq!(pre.appended_nothing, verb.is_repeatable());

            // After hand-off a reason alone settles a read and leaves a write open.
            let bare = Refusal::for_verb(*verb, reason.clone(), true);
            assert_eq!(bare.effect(), if verb.is_mutating() { Effect::MayHaveApplied } else { Effect::NotApplied });
            assert_eq!(Refusal::for_write(*verb, reason.clone().into()), bare);

            // Where the writer refused it, mutating verbs mark ambiguous reasons MayHaveApplied.
            let post = Refusal::for_write(*verb, WriteRefused::settled(reason.clone()));
            assert_eq!(post.reason.as_ref(), Some(reason));
            let expected_post = if ended_submit || verb.is_order() || (verb.is_mutating() && is_ambiguous_after_write_handoff(reason)) {
                Effect::MayHaveApplied
            } else {
                Effect::NotApplied
            };
            assert_eq!(post.effect(), expected_post, "verb={verb:?} reason={reason:?}");
            // The backend ran, so the verb alone cannot say what it appended.
            assert!(!post.appended_nothing);

            // Every Refusal converts into a Status whose details decode back to the identical Refusal.
            let status = status_from_refusal(post.clone(), "typed refusal");
            assert_eq!(status.code(), status_code(reason));
            assert_eq!(decode_status_refusal(&status), Some(post));
        }
    }

    // Recorded Submit refusals are always definite NotApplied and preserve recorded_cut.
    let recorded = Refusal::recorded(
        Cut {
            database_id: Bytes::from_static(&[1; 16]),
            position: 7,
            time_micros: Some(51),
        },
        Reason::AssertFailed(refusal::AssertFailed { guard_index: Some(2), ..Default::default() }),
    );
    assert_eq!(recorded.effect(), Effect::NotApplied);
    assert!(recorded.recorded_cut.is_some());
    assert!(recorded.reason.is_some());
}

#[test]
fn an_order_is_not_applied_only_where_nothing_was_recorded_or_its_end_is_decided() {
    let orders: Vec<_> = Verb::ALL.iter().copied().filter(|verb| verb.is_order()).collect();
    assert_eq!(orders.len(), 12);
    for verb in orders {
        for reason in all_reasons() {
            let decided = matches!(reason, Reason::BirthEndedUnborn(_) | Reason::RestoreGivenUp(_));
            let of_the_key = matches!(reason, Reason::KeyConflict(_) | Reason::KeyExpired(_));
            let lost = is_ambiguous_after_write_handoff(&reason);
            let told = |refused| Refusal::for_order(verb, refused);
            let applied = |refusal: &Refusal| refusal.effect() == Effect::MayHaveApplied;

            let open = told(Refused::open(reason.clone()));
            assert_eq!((applied(&open), open.appended_nothing), (!decided, false), "{verb:?} {reason:?}");
            let before = told(Refused::before_order(reason.clone()));
            assert_eq!((applied(&before), before.appended_nothing), (!decided, !decided), "{verb:?} {reason:?}");
            let settled = told(Refused::settled(reason.clone()));
            assert_eq!((applied(&settled), settled.appended_nothing), (of_the_key || lost, false), "{verb:?} {reason:?}");
            let replayed = told(Refused::replayed(reason.clone()));
            let spent = matches!(reason, Reason::ForkIdSpent(_));
            assert_eq!(applied(&replayed), of_the_key || lost || spent, "{verb:?} {reason:?}");
        }
    }
}

#[test]
fn a_refused_admin_order_or_pool_retirement_may_have_applied() {
    let refused = Anomaly::from_code(Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied).code(), "the grant lapsed");
    for verb in [Verb::CreateDatabase, Verb::DeleteDatabase, Verb::RetirePool] {
        for after_handoff in [false, true] {
            let status = status_from_verb_anomaly(verb, refused.clone(), after_handoff);
            assert_eq!(decode_status_refusal(&status).unwrap().effect(), Effect::MayHaveApplied, "{verb:?}");
        }
        let before = status_before_handoff(verb, status_from_anomaly(refused.clone(), RefusalEffect::NotApplied));
        let refusal = decode_status_refusal(&before).unwrap();
        assert_eq!((refusal.effect(), refusal.appended_nothing), (Effect::MayHaveApplied, true), "{verb:?}");
    }
}

#[test]
fn a_writer_error_says_whether_the_write_stands_in_the_refusal_of_every_unkeyed_write() {
    let refused = Anomaly::from_code(Kind::Route(rtdb_value::error::RouteRefusal::NoWriter).code(), "the writer left");
    let open = refused.clone().with_prior_use_unknown();
    for verb in [Verb::PinFeed, Verb::ReleaseFeedPin, Verb::RaiseFloor, Verb::Handoff, Verb::RotateGrantRoot, Verb::DecideLossHolds] {
        for (error, effect) in [(&refused, Effect::NotApplied), (&open, Effect::MayHaveApplied)] {
            let reason = reason_for_anomaly(error);
            let refusal = Refusal::for_write(verb, WriteRefused::of(reason.clone(), error));
            assert_eq!((refusal.effect(), refusal.reason), (effect, Some(reason)), "{verb:?}");
        }
    }
}

#[test]
fn a_refusal_that_leaves_a_write_open_stays_open_after_the_handoff() {
    let error = Anomaly::from_code(Kind::Busy(rtdb_value::error::BusyKind::ErasureBehind).code(), "busy");
    let settled = status_after_handoff(Verb::RaiseFloor, status_from_anomaly(error.clone(), RefusalEffect::NotApplied));
    assert_eq!(decode_status_refusal(&settled).unwrap().effect(), Effect::NotApplied);
    let open = status_after_handoff(Verb::RaiseFloor, status_from_anomaly(error, RefusalEffect::MayHaveApplied));
    assert_eq!(decode_status_refusal(&open).unwrap().effect(), Effect::MayHaveApplied);
}

#[test]
fn decode_status_refusal_rejects_missing_or_unspecified_refusals() {
    // Empty details -> None.
    let bare = Status::with_details_and_metadata(
        Code::InvalidArgument,
        "bare",
        Bytes::new(),
        MetadataMap::new(),
    );
    assert_eq!(decode_status_refusal(&bare), None);

    // Refusal with EFFECT_UNSPECIFIED -> None.
    let unspecified = Refusal {
        reason: Some(Reason::InvalidRequest(Default::default())),
        recorded_cut: None,
        effect: Effect::Unspecified.into(),
        work: Vec::new(),
        edep_evidence: None,
        registry_owners: Vec::new(),
        appended_nothing: false,
    };
    let bad_effect = Status::with_details_and_metadata(
        Code::InvalidArgument,
        "unspecified",
        Bytes::from(unspecified.encode_to_vec()),
        MetadataMap::new(),
    );
    assert_eq!(decode_status_refusal(&bad_effect), None);

    // Refusal with missing reason -> None.
    let missing_reason = Refusal {
        reason: None,
        recorded_cut: None,
        effect: Effect::NotApplied.into(),
        work: Vec::new(),
        edep_evidence: None,
        registry_owners: Vec::new(),
        appended_nothing: false,
    };
    let no_reason = Status::with_details_and_metadata(
        Code::InvalidArgument,
        "no reason",
        Bytes::from(missing_reason.encode_to_vec()),
        MetadataMap::new(),
    );
    assert_eq!(decode_status_refusal(&no_reason), None);
}

#[test]
fn busy_refusals_keep_their_code_or_dedicated_arm_in_hosted_replies_and_grpc() {
    use rtdb_value::error::Code as AnomalyCode;

    let generic = |code: AnomalyCode| {
        let class = match code.kind {
            Kind::Busy(BusyKind::BasisAhead) => refusal::StorageRefusal::BasisAhead,
            Kind::Busy(BusyKind::ResourceExhausted | BusyKind::FlushPressure | BusyKind::LogFull) => refusal::StorageRefusal::QuotaExceeded,
            _ => refusal::StorageRefusal::Unspecified,
        };
        let expected = Reason::Busy(refusal::Busy { code: code.name.to_owned(), class: class.into() });
        (code, expected)
    };
    let mut cases = vec![
        generic(AnomalyCode::new("rtdb.shard/merge-folding", Kind::Busy(BusyKind::Busy))),
        generic(AnomalyCode::new("rtdb.shard/floor-untaken", Kind::Busy(BusyKind::Busy))),
        generic(rtdb_budget::errors::MEMORY_BUDGET_EXCEEDED),
        (rtdb_writer::errors::STAGING_EXHAUSTED, Reason::StagingExhausted(Empty {})),
        (rtdb_catalog::errors::ERASURE_BEHIND, Reason::ErasureBehind(Empty {})),
        (rtdb_erasure::errors::ERASE_STAGING_HELD, Reason::EraseStagingHeld(Empty {})),
    ];
    for leaf in [
        BusyKind::BasisAhead, BusyKind::ErasurePending, BusyKind::FlushPressure, BusyKind::LogFull,
        BusyKind::NeedReads, BusyKind::UncertifiedCoverage, BusyKind::ParkUnsettled, BusyKind::FencesUnenrolled,
        BusyKind::FenceRegistersUnavailable, BusyKind::FenceRegisterBehind, BusyKind::FenceRegisterRebuilt,
        BusyKind::FenceCensusUnsettled,
    ] {
        cases.push(generic(Kind::Busy(leaf).code()));
    }
    for (code, expected) in cases {
        let name = code.name;
        let error = Anomaly::from_code(code, "busy");
        assert_eq!(crate::protocol::anomaly_refusal(&error), Some(expected.clone()), "{name}");
        assert_eq!(crate::protocol::watch_subscription_refusal(&error), expected, "{name}");
        let native = rtdb_wire::grpc::anomaly(error.clone());
        for status in [
            status_from_anomaly(error, RefusalEffect::NotApplied),
            status_from_external(native.clone(), RefusalEffect::NotApplied),
            status_after_handoff(Verb::Submit, native),
        ] {
            let refusal = decode_status_refusal(&status).unwrap();
            assert_eq!(refusal.effect(), Effect::NotApplied, "{name}");
            assert_eq!(refusal.reason, Some(expected.clone()), "{name}");
        }
    }
}

#[test]
fn resource_exhausted_status_needs_a_typed_dimension_to_report_overload() {
    use rtdb_value::error::Overload;

    let raw = status_from_external(Status::resource_exhausted("no dimension"), RefusalEffect::NotApplied);
    assert_eq!(decode_status_refusal(&raw).unwrap().reason, Some(Reason::Busy(refusal::Busy {
        code: Kind::Busy(BusyKind::ResourceExhausted).name().to_owned(), class: refusal::StorageRefusal::QuotaExceeded.into(),
    })));
    for (dimension, wire) in [
        (Overload::Connections, OverloadDimension::Connections),
        (Overload::WatchSessionBytes, OverloadDimension::WatchSessionBytes),
    ] {
        let native = rtdb_wire::grpc::anomaly(Anomaly::overloaded(dimension, "admission limit reached"));
        let status = status_from_external(native, RefusalEffect::NotApplied);
        assert_eq!(decode_status_refusal(&status).unwrap().reason, Some(Reason::Overloaded(Overloaded { dimension: wire.into() })));
    }
}

#[test]
fn a_bare_not_found_does_not_say_that_the_database_is_gone() {
    let status = status_from_external(Status::not_found("unknown query ticket"), RefusalEffect::NotApplied);
    assert_eq!(status.code(), Code::NotFound);
    assert_eq!(decode_status_refusal(&status).unwrap().reason, Some(Reason::InvalidRequest(Default::default())));
}

#[test]
fn external_and_anomaly_statuses_always_decode_to_a_typed_refusal() {
    let all_codes = [
        Code::Ok,
        Code::Cancelled,
        Code::Unknown,
        Code::InvalidArgument,
        Code::DeadlineExceeded,
        Code::NotFound,
        Code::AlreadyExists,
        Code::PermissionDenied,
        Code::ResourceExhausted,
        Code::FailedPrecondition,
        Code::Aborted,
        Code::OutOfRange,
        Code::Unimplemented,
        Code::Internal,
        Code::Unavailable,
        Code::DataLoss,
        Code::Unauthenticated,
    ];
    for code in all_codes {
        let raw = Status::with_details_and_metadata(code, "upstream", Bytes::new(), MetadataMap::new());
        let wrapped = status_from_external(raw, RefusalEffect::NotApplied);
        let decoded = decode_status_refusal(&wrapped)
            .unwrap_or_else(|| panic!("admission_status must encode a Refusal for {code:?}"));
        assert!(decoded.reason.is_some());
        assert_eq!(decoded.effect(), Effect::NotApplied);
        assert_eq!(wrapped.code(), code);

        // Already-encoded statuses are preserved verbatim by status_from_external.
        let preserved = status_from_external(wrapped.clone(), RefusalEffect::MayHaveApplied);
        assert_eq!(decode_status_refusal(&preserved), Some(decoded));
    }

    // Anomaly metadata carried in an external status is decoded into the exact typed Reason.
    let limit = Anomaly::from_code(ROW_DEADLINE_LIMIT, "at capacity");
    let raw_anomaly = rtdb_wire::grpc::anomaly(limit);
    let wrapped_anomaly = status_from_external(raw_anomaly, RefusalEffect::NotApplied);
    let decoded = decode_status_refusal(&wrapped_anomaly).expect("anomaly status decodes");
    assert_eq!(
        decoded,
        Refusal::new(
            Reason::LimitExceeded(LimitExceeded {
                kind: LimitKind::RowDeadlines.into(),
                limit: Some(rtdb_history::row_deadline::MAX_ROW_DEADLINES as u64),
                feed_item: None,
            }),
            RefusalEffect::NotApplied,
        )
    );

    // Post-handoff wrapping upgrades mutating ambiguous failures to MayHaveApplied and keeps reads NotApplied.
    let write_fail = status_after_handoff(
        Verb::Submit,
        internal_status("backend error", RefusalEffect::NotApplied),
    );
    assert_eq!(
        decode_status_refusal(&write_fail),
        Some(Refusal::new(Reason::Internal(Empty {}), RefusalEffect::MayHaveApplied))
    );
    let read_fail = status_after_handoff(
        Verb::Read,
        internal_status("backend error", RefusalEffect::NotApplied),
    );
    assert_eq!(
        decode_status_refusal(&read_fail),
        Some(Refusal::new(Reason::Internal(Empty {}), RefusalEffect::NotApplied))
    );
}

#[test]
fn validator_statuses_decode_to_typed_refusals_with_closed_limit_kinds() {
    let assert_refusal = |status: Status, expected: Reason| {
        let decoded = decode_status_refusal(&status)
            .unwrap_or_else(|| panic!("status {status:?} missing typed Refusal"));
        assert_eq!(decoded.effect(), Effect::NotApplied);
        assert_eq!(decoded.reason, Some(expected));
    };

    // Limit checks across the verbs' checks emit LimitExceeded with closed LimitKind (never Unsupported strings).
    assert_refusal(
        crate::protocol::decode::data::DecodedPendingRowDues::try_from(proto::PendingRowDuesRequest {
            database_id: Bytes::from_static(&[1; 16]),
            range: None,
            continuation: None,
            limit: 129,
            ..Default::default()
        })
        .unwrap_err(),
        Reason::LimitExceeded(LimitExceeded {
            kind: LimitKind::PageSize.into(),
            limit: Some(128),
            feed_item: None,
        }),
    );

    let max_intervals = rtdb_log::feed_key::MAX_FEED_INTERVALS;
    assert_refusal(
        fields::pool_feed_scope(
            "pool",
            &(0u32..=max_intervals as u32)
                .map(|index| proto::FeedKeyInterval {
                    start: Bytes::copy_from_slice(&index.to_be_bytes()),
                    end: Some(Bytes::copy_from_slice(&(index + 1).to_be_bytes())),
                })
                .collect::<Vec<_>>(),
        )
        .unwrap_err(),
        Reason::LimitExceeded(LimitExceeded {
            kind: LimitKind::FeedIntervals.into(),
            limit: Some(max_intervals as u64),
            feed_item: None,
        }),
    );

    let max_feed_key = rtdb_log::feed_key::MAX_FEED_KEY;
    assert_refusal(
        fields::pool_feed_scope(
            "pool",
            &[proto::FeedKeyInterval {
                start: Bytes::from(vec![b'a'; max_feed_key + 1]),
                end: None,
            }],
        )
        .unwrap_err(),
        Reason::LimitExceeded(LimitExceeded {
            kind: LimitKind::FeedKeyBytes.into(),
            limit: Some(max_feed_key as u64),
            feed_item: None,
        }),
    );

    assert_refusal(
        crate::protocol::decode::cell::DecodedHeadsRequest::try_from(&proto::HeadsRequest {
            databases: (1u128..=1025)
                .map(|id| proto::HeadQuery {
                    database_id: Bytes::copy_from_slice(&id.to_be_bytes()),
                    incarnation_name: None,
                })
                .collect(),
            writer_epoch: None,
            challenge: None,
        })
        .unwrap_err(),
        Reason::LimitExceeded(LimitExceeded {
            kind: LimitKind::BatchSize.into(),
            limit: Some(1024),
            feed_item: None,
        }),
    );

    let max_caller_label =
        rtdb_cell_records::records::MAX_DROP_CALLER_LABEL_BYTES;
    assert_refusal(
        crate::protocol::decode::cell::DecodedDrop::try_from(proto::DropRequest {
            scope: Some(proto::ScopeRef {
                database_id: Bytes::from_static(&[1; 16]),
                writer_epoch: 1,
            }),
            retry_key: Bytes::from_static(&[2; 16]),
            caller_label: Bytes::from(vec![b'x'; max_caller_label + 1]),
            holds: None,
            owed_counters_abandoned: false,
        })
        .unwrap_err(),
        Reason::LimitExceeded(LimitExceeded {
            kind: LimitKind::CallerLabelBytes.into(),
            limit: Some(max_caller_label as u64),
            feed_item: None,
        }),
    );

    let max_split_children = logkeeper_contract::MAX_SPLIT_SUCCESSORS;
    let decoded = crate::protocol::decode::cell::DecodedSealTerminal::try_from(&proto::SealTerminalRequest {
        database_id: Bytes::from_static(&[1; 16]),
        expected_head: Some(proto::NamedCut {
            database_id: Bytes::from_static(&[1; 16]),
            position: Some(1),
            time_micros: Some(10),
        }),
        capture_digest: Bytes::from_static(&[9; 32]),
        retry_key: Bytes::from_static(&[2; 16]),
        mode: proto::LifecycleMode::Order.into(),
        retain_for: Some(0),
        cause: Some(proto::seal_terminal_request::Cause::Split(
            proto::TerminalSplit {
                source: None,
                children: (2u128..=(max_split_children as u128 + 2))
                    .map(|id| proto::SplitChild {
                        database_id: Bytes::copy_from_slice(&id.to_be_bytes()),
                        filter_digest: Bytes::from_static(&[3; 32]),
                    })
                    .collect(),
            },
        )),
    });
    let Err(crate::protocol::decode::cell::LifecycleDecodeError::Malformed(status)) = decoded else {
        panic!("an oversized split must fail transport admission");
    };
    assert_refusal(
        status,
        Reason::LimitExceeded(LimitExceeded {
            kind: LimitKind::SplitChildren.into(),
            limit: Some(max_split_children as u64),
            feed_item: None,
        }),
    );
}

#[test]
fn read_status_preserves_and_joins_refusal_evidence() {
    use rtdb_adapter_api::evidence::edep;
    let status = status_from_refusal(Refusal::new(Reason::Withheld(Empty {}), RefusalEffect::NotApplied), "withheld");
    let refused = |status| decode_status_refusal(&status).unwrap();
    assert_eq!(refused(read_status(status.clone(), &ReadReport::default())).edep_evidence, None);
    let remote = ReadReport::default();
    remote.observe_cover(Some(0)).unwrap();
    remote.observe_registry_cover(2, None).unwrap();
    let peer = read_status(status.clone(), &remote);
    assert_eq!(refused(peer.clone()).edep_evidence, edep::encode_refused(Some(0), edep::Opening::SingleLog).unwrap());
    let local = ReadReport::default();
    local.observe_cover(Some(41)).unwrap();
    local.observe_registry_cover(3, None).unwrap();
    let reply = refused(read_status(peer, &local));
    assert_eq!(reply.reason, Some(Reason::Withheld(Empty {})));
    assert_eq!(reply.edep_evidence, edep::encode_refused(Some(41), edep::Opening::SingleLog).unwrap());
    assert_eq!(reply.registry_owners, [
        crate::protocol::proto::refusal::RegistryOwnerEvidence { owner: Some(2), edep_evidence: None },
        crate::protocol::proto::refusal::RegistryOwnerEvidence { owner: Some(3), edep_evidence: None },
    ]);

    let placed = ReadReport::default();
    placed.observe_registry_cover(2, Some(0)).unwrap();
    let reply = refused(read_status(status, &placed));
    let Some(Reason::Unsupported(unsupported)) = reply.reason else { panic!("expected unsupported cut evidence") };
    assert_eq!(unsupported.feature, rtdb_adapter_api::evidence::certificate::UNSUPPORTED_CUT_EXTENSION.name);
}

#[test]
    fn a_lapsed_reservation_is_expired_without_a_mutation_index() {
        let error = rtdb_tx::transact::reservation_refused(rtdb_typed::reservation::Refusal::Expired);
        assert_eq!(rtdb_adapter_api::status::anomaly_refusal(&error), Some(Reason::Expired(proto::refusal::Expired { mutation_index: None })));
    }

/// The writer refused its own record before the append. The client reads a fault of the server, and that nothing was applied.
#[test]
fn a_decision_that_the_writer_cannot_append_is_a_fault_that_applied_nothing() {
    use rtdb_value::outcome::Fate;

    for code in [rtdb_tx::errors::UNRECORDABLE_DECISION, rtdb_tx::errors::STORED_CONTRADICTION] {
        let error = Anomaly::from_code(code, "refused");
        assert!(error.fate_after_send() == Fate::Refused);
        let reason = reason_for_anomaly(&error);
        assert_eq!(reason, Reason::UnrecordableDecision(Empty {}));
        for verb in [Verb::Submit, Verb::Publish] { assert_eq!(WriteRefused::settled(reason.clone()).effect(verb), RefusalEffect::NotApplied); }
        assert_eq!(status_code(&reason), Code::Internal);
    }
}

#[test]
fn a_mutation_whose_error_leaves_its_fate_unknown_is_never_answered_as_not_applied() {
    use rtdb_value::error::{Anomaly, ConflictKind, FaultKind, InterruptedKind, Kind, UnavailableKind};
    use rtdb_value::outcome::Fate;

    let kinds = [
        InterruptedKind::CompletionUnknown, InterruptedKind::Cancelled, InterruptedKind::DeadlineExceeded, InterruptedKind::Equivocated,
    ].map(Kind::Interrupted).into_iter().chain([
        UnavailableKind::Unavailable, UnavailableKind::Stopping, UnavailableKind::PeerIo, UnavailableKind::TerminalUnsealed,
        UnavailableKind::KeyMissing, UnavailableKind::ReadRestartsExhausted, UnavailableKind::OutcomeUnknown,
        UnavailableKind::LogUnavailable, UnavailableKind::SegmentExpired, UnavailableKind::ReplicationDiffers,
    ].map(Kind::Unavailable)).chain([
        FaultKind::Internal, FaultKind::CorruptObject, FaultKind::KeyLost, FaultKind::Regressed, FaultKind::PlainCommitment,
        FaultKind::NonEraseRecord, FaultKind::DisposedMarkLost, FaultKind::ErasureIncident,
    ].map(Kind::Fault)).chain([
        ConflictKind::RetryUnverifiable { position: 7 }, ConflictKind::RetryHistoryLost, ConflictKind::RetryAnotherPlace,
    ].map(Kind::Conflict));
    for kind in kinds {
        let error = Anomaly::from_code(kind.code(), "refused");
        assert!(matches!(error.fate_after_send(), Fate::Unknown { .. }), "{kind:?}");
        assert_eq!(WriteRefused::of(reason_for_anomaly(&error), &error).effect(Verb::Publish), RefusalEffect::MayHaveApplied, "{kind:?}");
    }
}
