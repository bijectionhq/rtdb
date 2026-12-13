use std::fs;
use std::path::Path;

use super::*;
use crate::protocol::{
    proto::{self, Cut, refusal::{self, OverloadDimension, Overloaded}},
    verbs::directory,
};
const ROW_DEADLINE_LIMIT: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.adapter/row-deadline-limit", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::LimitExceeded(rtdb_value::error::LimitKind::RowDeadlines)));

fn all_verbs() -> Vec<Verb> {
    vec![
        Verb::Submit,
        Verb::Read,
        Verb::Changes,
        Verb::SealedChanges,
        Verb::SealedRead,
        Verb::PendingRowDues,
        Verb::ReactionDebt,
        Verb::PinFeed,
        Verb::ReleaseFeedPin,
        Verb::Handoff,
        Verb::EraseStatus,
        Verb::Heads,
        Verb::RetainedFootprint,
        Verb::RestorableFloors,
        Verb::RetainedFloor,
        Verb::RaiseFloor,
        Verb::LogicalCensus,
        Verb::PoolWatch,
        Verb::PoolHeadReplay,
        Verb::ArmedDeadlines,
        Verb::FiredDeadlines,
        Verb::FeedPosition,
        Verb::SealsAfter,
        Verb::RestoreChain,
        Verb::ForkFilterOpening,
        Verb::GrantRoots,
        Verb::RotateGrantRoot,
        Verb::Capabilities,
        Verb::ServingScope,
        Verb::Route,
        Verb::RouteChanges,
        Verb::RouteSnapshot,
        Verb::PoolEnvelope,
        Verb::RetirePool,
        Verb::ConfirmScopes,
        Verb::WatchSession,
        Verb::Create,
        Verb::Drop,
        Verb::Fork,
        Verb::DiscardFork,
        Verb::Attach,
        Verb::Restore,
        Verb::SealTerminal,
        Verb::Suspend,
        Verb::ReadSuspension,
        Verb::Resume,
    ]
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
            floor: None,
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
        }),
        Reason::KeyConflict(Empty {}),
        Reason::KeyExpired(Empty {}),
        Reason::Unavailable(Empty {}),
        Reason::Unauthorized(refusal::Unauthorized {
            root_id: Some("operator".into()), root_version: Some(3), current_root_version: Some(5), root_pool: None,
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
            latest_until_micros: Some(100),
        }),
        Reason::UnknownTable(refusal::UnknownTable { table: None }),
        Reason::NotErasable(Empty {}),
        Reason::InvalidPredicate(Empty {}),
        Reason::UnitIdTooShort(Empty {}),
        Reason::FencesUnconfirmed(refusal::FencesUnconfirmed::default()),
        Reason::FencesUnenrolled(refusal::FencesUnenrolled::default()),
        Reason::IncarnationChanged(Empty {}),
        Reason::FenceLineageSuperseded(refusal::FenceLineageSuperseded::default()),
        Reason::Busy(refusal::Busy { code: "rtdb/fence-registers-unavailable".into() }),
        Reason::FenceEnrolledCellMove(Empty {}),
        Reason::Forbidden(Empty {}),
        Reason::Unsupported(Unsupported {
            feature: "test.feature".into(),
        }),
        Reason::PinConflict(Empty {}),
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
        Reason::CutUnsealable(refusal::CutUnsealable { cut: None }),
        Reason::CertificateRequired(refusal::CertificateRequired { cut: None }),
        Reason::Undone(refusal::Undone {
            restored_marker: None,
            cap: None,
        }),
        Reason::ForkNeverAdmitted(Empty {}),
        Reason::SplitChildRejected(refusal::SplitChildRejected {
            child_database_id: Bytes::new(),
            cause: refusal::split_child_rejected::Cause::NotReserved.into(),
        }),
        Reason::AppendEnvelopeExceeded(Empty {}),
        Reason::ForkAttachSelected(Empty {}),
        Reason::ForkDiscardSelected(Empty {}),
        Reason::PoolHeadReplayHistoryLoss(refusal::PoolHeadReplayHistoryLoss {
            interval: None,
        }),
        Reason::LimitExceeded(LimitExceeded {
            kind: LimitKind::RowDeadlines.into(),
            limit: Some(rtdb_history::row_deadline::MAX_ROW_DEADLINES as u64),
        }),
        Reason::OutsideWindow(refusal::OutsideWindow {
            side: refusal::outside_window::Side::Early.into(),
        }),
        Reason::InvalidRequest(Empty {}),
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
        Reason::CapacityExceeded(refusal::CapacityExceeded::default()),
        Reason::ConstraintAboveWriter(Empty {}),
        Reason::PoolNotEmpty(Empty {}),
        Reason::PoolClosed(Empty {}),
        Reason::GrantRootRotationStale(Default::default()),
        Reason::GrantRootRotationNotAuthorized(Empty {}),
        Reason::ProtectedRowUnreadable(Empty {}),
        Reason::InvalidReadWitness(Empty {}),
        Reason::ErasedAggregateField(Empty {}),
        Reason::VectorUncalibrated(refusal::VectorUncalibrated { expected_calibration_bound: Some(0.25) }),
        Reason::VectorWork(refusal::VectorWork { expected_calibration_bound: Some(0.25) }),
        Reason::Internal(Empty {}),
        Reason::Cancelled(Empty {}),
    ]
}

fn is_ambiguous_after_write_handoff(reason: &Reason) -> bool {
    matches!(
        reason,
        Reason::Unavailable(_)
            | Reason::SealUnavailable(_)
            | Reason::RetryUnverifiable(_)
            | Reason::KeyExpired(_)
            | Reason::Cancelled(_)
            | Reason::Internal(_)
    )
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
        root_id: Some("operator".into()), root_version: Some(3), current_root_version: Some(5), root_pool: None,
    })));
}

#[tokio::test]
async fn stale_keyed_order_is_indeterminate_in_hosted_submit_and_status() {
    use crate::protocol::{SubmitAnswer, WriterBinding, native::{DecodedSubmit, receipt_submit}, verbs::SubmitSession};
    use rtdb_typed::submit::{AdapterReceipt, Evidence, Refusal as TypedRefusal, WindowSide};
    use rtdb_value::{coord::{Cut as Basis, DatabaseId, LogId, WriterEpoch}, timestamp::Timestamp};

    let database = DatabaseId([4; 16]);
    let writer = WriterBinding { database, db_log: LogId::of(database), epoch: WriterEpoch(1) };
    let mut session = SubmitSession::new(Ok(writer), None);
    let request = proto::SubmitRequest {
        database_id: Bytes::copy_from_slice(&database.0), retry_key: Bytes::from_static(&[9; 16]), ..Default::default()
    };
    let receipt = |evidence| AdapterReceipt {
        basis: Basis::new(database.0, 8), system_time: Timestamp(40), adapter: Some(evidence),
        reservation_guard: None, extension: None,
    };
    let stale = rtdb_tx::transact::reservation_order_refusal(
        rtdb_tx::transact::reservation_restored(database.0, 12, 8, Some(40)),
    );
    let undone = reason_for_anomaly(&stale);
    assert!(matches!(&undone, Reason::Undone(details) if details.cap.as_ref().is_some_and(|cut| cut.position == 8)));
    let answers = [
        (Ok(indeterminate_submit(&stale)), undone.clone(), Effect::MayHaveApplied),
        (receipt_submit(database, &receipt(Evidence::Unrecorded(TypedRefusal::IncarnationChanged))),
            Reason::IncarnationChanged(Empty {}), Effect::MayHaveApplied),
        (receipt_submit(database, &receipt(Evidence::Refused(TypedRefusal::OutsideWindow(WindowSide::Late)))),
            Reason::OutsideWindow(refusal::OutsideWindow { side: refusal::outside_window::Side::Late.into() }),
            Effect::NotApplied),
    ];
    for (outcome, reason, effect) in answers {
        let decoded = DecodedSubmit::decode(&request, 128).unwrap();
        let answer = session.submit(decoded, |_, _| std::future::ready(SubmitAnswer { outcome, work: None })).await.unwrap();
        let Some(proto::submit_reply::Outcome::Refusal(refusal)) = answer.reply.outcome else { panic!("expected a refusal") };
        assert_eq!(refusal.effect(), effect);
        assert_eq!(refusal.recorded_cut.is_some(), effect == Effect::NotApplied);
        assert_eq!(refusal.reason, Some(reason));
    }

    let status = status_from_anomaly(stale, RefusalEffect::NotApplied);
    for converted in [status.clone(), status_after_handoff(Verb::Publish, status)] {
        let refusal = decode_status_refusal(&converted).unwrap();
        assert_eq!(refusal.effect(), Effect::MayHaveApplied);
        assert_eq!(refusal.reason, Some(undone.clone()));
    }
    let cut_read = Anomaly::cut_undone(database.0, 12, 8, Some(40));
    let status = status_from_anomaly(cut_read, RefusalEffect::NotApplied);
    assert_eq!(decode_status_refusal(&status).unwrap(), proto::Refusal::new(undone, RefusalEffect::NotApplied));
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
        let refusal = Refusal::for_verb(Verb::Submit, reason, true);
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
    let verbs = all_verbs();
    let reasons = all_reasons();

    for verb in &verbs {
        for reason in &reasons {
            // Before hand-off is always NotApplied for every verb and every reason.
            let pre = Refusal::for_verb(*verb, reason.clone(), false);
            assert_eq!(pre.reason.as_ref(), Some(reason));
            assert_eq!(pre.effect(), Effect::NotApplied);

            // After hand-off: read verbs stay NotApplied; mutating verbs mark ambiguous reasons MayHaveApplied.
            let post = Refusal::for_verb(*verb, reason.clone(), true);
            assert_eq!(post.reason.as_ref(), Some(reason));
            let expected_post = if verb.is_mutating() && is_ambiguous_after_write_handoff(reason) {
                Effect::MayHaveApplied
            } else {
                Effect::NotApplied
            };
            assert_eq!(post.effect(), expected_post, "verb={verb:?} reason={reason:?}");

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
        reason: Some(Reason::InvalidRequest(Empty {})),
        recorded_cut: None,
        effect: Effect::Unspecified.into(),
        work: Vec::new(),
        edep_evidence: None,
        registry_owners: Vec::new(),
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

    let coded = |code: &str| Reason::Busy(refusal::Busy { code: code.to_owned() });
    let generic = |code: AnomalyCode| {
        let expected = coded(code.name);
        (code, expected)
    };
    let mut cases = vec![
        (rtdb_tx::errors::MERGE_FOLDING, coded("rtdb.shard/merge-folding")),
        generic(AnomalyCode::new("rtdb.shard/floor-untaken", Kind::Busy(BusyKind::Busy))),
        generic(rtdb_budget::errors::MEMORY_BUDGET_EXCEEDED),
        (rtdb_writer::errors::STAGING_EXHAUSTED, Reason::StagingExhausted(Empty {})),
        (rtdb_fold_persisted::errors::ERASURE_BEHIND, Reason::ErasureBehind(Empty {})),
        (rtdb_erasure::errors::ERASE_STAGING_HELD, Reason::EraseStagingHeld(Empty {})),
        (rtdb_shard::SPAN_BUSY, Reason::SpanBusy(Empty {})),
    ];
    for leaf in [
        BusyKind::BasisAhead, BusyKind::ErasurePending, BusyKind::FlushPressure, BusyKind::LogFull,
        BusyKind::NeedReads, BusyKind::UncertifiedCoverage, BusyKind::ParkUnsettled, BusyKind::FencesUnenrolled,
        BusyKind::FenceRegistersUnavailable, BusyKind::FenceRegisterBehind, BusyKind::FenceRegisterRebuilt,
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
        code: Kind::Busy(BusyKind::ResourceExhausted).name().to_owned(),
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
        crate::data::decode::DecodedPendingRowDues::try_from(proto::PendingRowDuesRequest {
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
        }),
    );

    let max_intervals = rtdb_log::feed_key::MAX_FEED_INTERVALS;
    assert_refusal(
        directory::pool_feed_scope(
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
        }),
    );

    let max_feed_key = rtdb_log::feed_key::MAX_FEED_KEY;
    assert_refusal(
        directory::pool_feed_scope(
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
        }),
    );

    assert_refusal(
        crate::cell::decode::DecodedHeadsRequest::try_from(&proto::HeadsRequest {
            databases: (1u128..=1025)
                .map(|id| proto::HeadQuery {
                    database_id: Bytes::copy_from_slice(&id.to_be_bytes()),
                    incarnation_name: None,
                })
                .collect(),
            writer_epoch: None,
        })
        .unwrap_err(),
        Reason::LimitExceeded(LimitExceeded {
            kind: LimitKind::BatchSize.into(),
            limit: Some(1024),
        }),
    );

    let max_caller_label =
        rtdb_cell::records::MAX_DROP_CALLER_LABEL_BYTES;
    assert_refusal(
        crate::cell::decode::DecodedDrop::try_from(proto::DropRequest {
            scope: Some(proto::ScopeRef {
                database_id: Bytes::from_static(&[1; 16]),
                writer_epoch: 1,
            }),
            retry_key: Bytes::from_static(&[2; 16]),
            caller_label: Bytes::from(vec![b'x'; max_caller_label + 1]),
        })
        .unwrap_err(),
        Reason::LimitExceeded(LimitExceeded {
            kind: LimitKind::CallerLabelBytes.into(),
            limit: Some(max_caller_label as u64),
        }),
    );

    let max_split_children = logkeeper_contract::MAX_SPLIT_SUCCESSORS;
    let decoded = crate::cell::decode::DecodedSealTerminal::try_from(&proto::SealTerminalRequest {
        database_id: Bytes::from_static(&[1; 16]),
        expected_head: Some(Cut {
            database_id: Bytes::from_static(&[1; 16]),
            position: 1,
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
    let Err(crate::cell::decode::LifecycleDecodeError::Malformed(status)) = decoded else {
        panic!("an oversized split must fail transport admission");
    };
    assert_refusal(
        status,
        Reason::LimitExceeded(LimitExceeded {
            kind: LimitKind::SplitChildren.into(),
            limit: Some(max_split_children as u64),
        }),
    );
}

fn collect_rs_files(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
    for entry in fs::read_dir(dir).expect("read src dir") {
        let path = entry.expect("dir entry").path();
        if path.is_dir() {
            collect_rs_files(&path, out);
        } else if path.extension().and_then(|ext| ext.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}

fn contains_word_token(line: &str, token: &str) -> bool {
    let mut start = 0;
    while let Some(offset) = line[start..].find(token) {
        let index = start + offset;
        let before_ok = index == 0
            || !line[..index]
                .chars()
                .next_back()
                .is_some_and(|ch| ch.is_ascii_alphanumeric() || ch == '_');
        if before_ok {
            return true;
        }
        start = index + token.len();
    }
    false
}

#[test]
fn adapter_server_production_code_constructs_status_and_refusal_only_through_protocol_status() {
    let src_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let status_file = src_root.join("protocol").join("status.rs");
    let mut files = Vec::new();
    collect_rs_files(&src_root, &mut files);
    assert!(!files.is_empty());

    let mut status_violations = Vec::new();
    let mut refusal_violations = Vec::new();
    let mut flight_error_violations = Vec::new();

    for path in files {
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or_default();
        if name == "tests.rs" || name.ends_with("_tests.rs") {
            continue;
        }
        let is_status_module = path == status_file;
        let source = fs::read_to_string(&path).expect("read source file");

        let mut pending_cfg_test = false;
        let mut cfg_test_depth: usize = 0;

        for (line_no, raw_line) in source.lines().enumerate() {
            let trimmed = raw_line.trim();
            let code = trimmed.split("//").next().unwrap_or("").trim();

            if cfg_test_depth > 0 {
                for ch in code.chars() {
                    if ch == '{' {
                        cfg_test_depth += 1;
                    } else if ch == '}' {
                        cfg_test_depth = cfg_test_depth.saturating_sub(1);
                    }
                }
                continue;
            }
            if trimmed.starts_with("#[cfg(test)]") {
                pending_cfg_test = true;
                continue;
            }
            if pending_cfg_test {
                if trimmed.starts_with("#[") || code.is_empty() {
                    continue;
                }
                let opens = code.chars().filter(|&ch| ch == '{').count();
                let closes = code.chars().filter(|&ch| ch == '}').count();
                if opens > closes {
                    cfg_test_depth = opens - closes;
                    pending_cfg_test = false;
                    continue;
                }
                if code.ends_with(';') || (opens > 0 && opens == closes) {
                    pending_cfg_test = false;
                    continue;
                }
                continue;
            }

            if contains_word_token(code, "Status::") {
                let allowed = is_status_module && code.contains("Status::with_details_and_metadata(");
                if !allowed {
                    status_violations.push(format!("{}:{}: {}", path.display(), line_no + 1, trimmed));
                }
            }

            if contains_word_token(code, "flight::error::") && !is_status_module {
                flight_error_violations.push(format!("{}:{}: {}", path.display(), line_no + 1, trimmed));
            }

            if contains_word_token(code, "Refusal {") || contains_word_token(code, "Refusal{") {
                let allowed = is_status_module
                    || code.contains("matches!(")
                    || code.contains("impl Refusal");
                if !allowed {
                    refusal_violations.push(format!("{}:{}: {}", path.display(), line_no + 1, trimmed));
                }
            }
        }
    }

    assert!(
        status_violations.is_empty(),
        "raw tonic::Status construction outside protocol::status::status_with_metadata:\n{}",
        status_violations.join("\n")
    );
    assert!(
        flight_error_violations.is_empty(),
        "direct flight::error::* construction outside protocol::status:\n{}",
        flight_error_violations.join("\n")
    );
    assert!(
        refusal_violations.is_empty(),
        "raw Refusal struct literal outside protocol::status constructors:\n{}",
        refusal_violations.join("\n")
    );
}

#[test]
fn read_status_preserves_and_joins_refusal_evidence() {
    use rtdb_adapter_api::evidence::edep;
    let verifier = Some(&rtdb_shard_proof::PlacedCutVerifier as &'static dyn CutVerifier);
    let status = status_from_refusal(Refusal::new(Reason::Withheld(Empty {}), RefusalEffect::NotApplied), "withheld");
    let refused = |status| decode_status_refusal(&status).unwrap();
    assert_eq!(refused(read_status(status.clone(), &ReadReport::default(), verifier)).edep_evidence, None);
    let remote = ReadReport::default();
    remote.observe_registry_cover(2, Some(0)).unwrap();
    let peer = read_status(status, &remote, verifier);
    let local = ReadReport::default();
    local.observe_cover(Some(41)).unwrap();
    local.observe_registry_cover(3, None).unwrap();
    let reply = refused(read_status(peer, &local, verifier));
    let placed = edep::Opening::CriticalPlaced;
    assert_eq!(reply.edep_evidence, edep::encode(Some(41), placed, verifier).unwrap());
    assert_eq!(reply.registry_owners, [
        crate::protocol::proto::refusal::RegistryOwnerEvidence { owner: 2, edep_evidence: edep::encode(Some(0), placed, verifier).unwrap() },
        crate::protocol::proto::refusal::RegistryOwnerEvidence { owner: 3, edep_evidence: None },
    ]);
}
