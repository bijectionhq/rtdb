//! The typed RTDB error carried in gRPC status metadata.

use prost::Message;
use rtdb_value::error::{Anomaly, BusyKind, ConflictKind, ForbiddenKind, InterruptedKind, Kind, RouteRefusal};
use tonic::{Code, Status, metadata::MetadataValue};

use crate::{error::v1::Error, error_codec};

pub mod pool;

pub fn grpc_code(kind: &Kind) -> Code {
    match kind {
        Kind::Incorrect(_) => Code::InvalidArgument,
        Kind::Unsupported(_) => Code::Unimplemented,
        // A moved database is not in the addressed pool; the rtdb-error-bin detail names the pool that holds it.
        Kind::NotFound(_) | Kind::Route(RouteRefusal::Gone | RouteRefusal::Moved { .. }) => Code::NotFound,
        Kind::Forbidden(ForbiddenKind::AuthenticationFailed | ForbiddenKind::NoMatchingRule) => {
            Code::Unauthenticated
        }
        Kind::Forbidden(
            ForbiddenKind::PermissionDenied
            | ForbiddenKind::OutOfScope
            | ForbiddenKind::IdTaken
            | ForbiddenKind::LedgerClass
            | ForbiddenKind::NotOwner
            | ForbiddenKind::GrantRootRotationNotAuthorized
            | ForbiddenKind::ProtectedRowUnreadable
            | ForbiddenKind::ConstraintAboveWriter
            | ForbiddenKind::FenceEnrolledCellMove
            | ForbiddenKind::ReactionAuthorityRevoked
            | ForbiddenKind::NoStableActor
            | ForbiddenKind::ConfigurationDrift,
        ) => Code::PermissionDenied,
        Kind::Conflict(ConflictKind::Duplicate | ConflictKind::CapacityExceeded | ConflictKind::GenerationEnded
            | ConflictKind::GenerationBelowFloor | ConflictKind::RetryBirthRebound | ConflictKind::RetryHistoryLost
            | ConflictKind::RetryAnotherPlace | ConflictKind::ReactionSourcesRetired) => Code::FailedPrecondition,
        Kind::Conflict(ConflictKind::ReservationStockExhausted(_)) => Code::ResourceExhausted,
        Kind::Conflict(_) => Code::Aborted,
        Kind::Busy(BusyKind::EraseStagingHeld | BusyKind::ErasureFenced) => Code::FailedPrecondition,
        Kind::Busy(BusyKind::FencesUnenrolled | BusyKind::FenceRegistersUnavailable
            | BusyKind::FenceRegisterBehind | BusyKind::FenceRegisterRebuilt | BusyKind::FenceCensusUnsettled
            | BusyKind::NoBirthPool) => Code::Unavailable,
        Kind::Busy(_) => Code::ResourceExhausted,
        Kind::Unavailable(_)
        | Kind::Route(
            RouteRefusal::NotHere { .. } | RouteRefusal::WriterClosing | RouteRefusal::NoWriter | RouteRefusal::NotSeat,
        ) => Code::Unavailable,
        Kind::Interrupted(InterruptedKind::Cancelled | InterruptedKind::Withdrawn | InterruptedKind::Equivocated) => Code::Cancelled,
        Kind::Interrupted(InterruptedKind::DeadlineExceeded) => Code::DeadlineExceeded,
        Kind::Interrupted(InterruptedKind::CompletionUnknown) => Code::Unknown,
        Kind::Fault(_) => Code::Internal,
    }
}

pub fn as_status(kind: &Kind, detail: Error) -> Status {
    let status = Status::new(grpc_code(kind), &detail.message);
    with_error_detail(status, detail)
}

pub fn with_error_detail(mut status: Status, detail: Error) -> Status {
    status.metadata_mut().insert_bin(
        "rtdb-error-bin",
        MetadataValue::from_bytes(&detail.encode_to_vec()),
    );
    status
}

pub fn anomaly(native: Anomaly) -> Status {
    let kind = native.kind.clone();
    as_status(&kind, detail(native))
}

/// Decodes the typed `Anomaly` from `rtdb-error-bin` on a gRPC `Status`, if present.
pub fn decode_status_anomaly(status: &Status) -> Option<Anomaly> {
    status
        .metadata()
        .get_bin("rtdb-error-bin")
        .and_then(|value| value.to_bytes().ok())
        .and_then(|bytes| error_codec::decode_error_bytes(&bytes).ok())
}

pub fn detail(native: Anomaly) -> Error {
    error_codec::encode_anomaly(&native)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use rtdb_value::error::Code as ErrorCode;
    use crate::error::v1::OutcomeEffect as WireEffect;

    #[test]
    fn keyed_stale_order_keeps_its_indeterminate_effect_through_native_grpc() {
        use rtdb_value::error::{OutcomeEffect, Retry};

        let cut_read = Anomaly::cut_undone([4; 16], 12, 8, Some(40));
        let read_error = decode_status_anomaly(&anomaly(cut_read.clone())).unwrap();
        assert_eq!(read_error.effect(), OutcomeEffect::NotApplied);

        let refusal = cut_read.with_prior_use_unknown();
        assert_eq!(detail(refusal.clone()).diagnostics.unwrap().effect, WireEffect::MayHaveApplied as i32);
        let decoded = decode_status_anomaly(&anomaly(refusal)).unwrap();
        assert_eq!(decoded.kind, Kind::Conflict(ConflictKind::CutUndone));
        assert_eq!(decoded.effect(), OutcomeEffect::MayHaveApplied);
        assert_eq!(decoded.retry(), Retry::ResolveFirst);
    }

    #[test]
    fn a_native_receipt_reply_can_refuse_delivery_without_losing_its_outcome_effect() {
        use rtdb_value::error::{OutcomeEffect, Retry};

        let moved = Anomaly::moved("successor", 7);
        let before = decode_status_anomaly(&anomaly(moved.clone())).unwrap();
        assert_eq!(before.kind, moved.kind);
        assert_eq!(before.effect(), OutcomeEffect::NotApplied);

        let status = anomaly(moved.with_prior_use_unknown());
        let after = decode_status_anomaly(&status).unwrap();
        assert_eq!(after.kind, before.kind);
        assert_eq!(after.effect(), OutcomeEffect::MayHaveApplied);
        assert_eq!(after.retry(), Retry::ResolveFirst);
    }

    #[test]
    fn grpc_retains_every_non_overload_busy_kind_and_its_producer_code() {
        for (leaf, producer_code) in [
            (BusyKind::Busy, "rtdb.shard/merge-folding"),
            (BusyKind::Busy, "rtdb.shard/floor-untaken"),
            (BusyKind::ResourceExhausted, "rtdb/memory-budget-exceeded"),
            (BusyKind::StagingExhausted, "rtdb/staging-exhausted"),
            (BusyKind::BasisAhead, "rtdb/basis-ahead"),
            (BusyKind::ErasurePending, "rtdb/erasure-pending"),
            (BusyKind::ErasureBehind, "rtdb/erasure-behind"),
            (BusyKind::EraseStagingHeld, "rtdb.erasure/erase-staging-held"),
            (BusyKind::FlushPressure, "rtdb/flush-pressure"),
            (BusyKind::LogFull, "rtdb/log-full"),
            (BusyKind::NeedReads, "rtdb/need-reads"),
            (BusyKind::UncertifiedCoverage, "rtdb/uncertified-coverage"),
            (BusyKind::ParkUnsettled, "rtdb/park-unsettled"),
            (BusyKind::FencesUnenrolled, "rtdb/fences-unenrolled"),
            (BusyKind::FenceRegistersUnavailable, "rtdb/fence-registers-unavailable"),
            (BusyKind::FenceRegisterBehind, "rtdb/fence-register-behind"),
            (BusyKind::FenceRegisterRebuilt, "rtdb/fence-register-rebuilt"),
            (BusyKind::FenceCensusUnsettled, "rtdb/fence-census-unsettled"),
            (BusyKind::SpanBusy, "rtdb/span-busy"),
            (BusyKind::NoBirthPool, "rtdb.multi/no-birth-pool"),
        ] {
            let kind = Kind::Busy(leaf);
            let status = anomaly(Anomaly::from_code(ErrorCode::new(producer_code, kind.clone()), "busy"));
            let decoded = decode_status_anomaly(&status).unwrap();
            assert_eq!(decoded.kind, kind, "{producer_code}");
            assert_eq!(decoded.busy_code(), Some(producer_code));
            assert_eq!(detail(decoded).busy_code.as_deref(), Some(producer_code));
        }
    }

    #[test]
    fn grpc_overload_carries_its_dimension_without_a_busy_diagnostic() {
        let native = Anomaly::overloaded(rtdb_value::error::Overload::Connections, "limit reached");
        let mut wire = detail(native.clone());
        assert_eq!(wire.busy_code, None);
        wire.busy_code = Some("rtdb.shard/merge-folding".into());
        let forwarded = error_codec::decode_anomaly(&wire);
        assert_eq!(forwarded.kind, native.kind);
        assert_eq!(forwarded.busy_code(), None);
    }

    #[test]
    fn interrupted_leaves_map_to_three_distinct_grpc_codes_and_effects() {
        for (leaf, grpc, effect) in [
            (
                InterruptedKind::Cancelled,
                Code::Cancelled,
                WireEffect::NotApplied,
            ),
            (
                InterruptedKind::DeadlineExceeded,
                Code::DeadlineExceeded,
                WireEffect::NotApplied,
            ),
            (
                InterruptedKind::CompletionUnknown,
                Code::Unknown,
                WireEffect::MayHaveApplied,
            ),
        ] {
            let status = anomaly(Anomaly::from_code(
                ErrorCode::new("rtdb.session/interrupted", Kind::Interrupted(leaf)),
                "interrupted",
            ));
            assert_eq!(status.code(), grpc);
            let bytes = status
                .metadata()
                .get_bin("rtdb-error-bin")
                .unwrap()
                .to_bytes()
                .unwrap();
            let decoded = Error::decode(bytes).unwrap();
            let diag = decoded.diagnostics.unwrap();
            assert_eq!(diag.effect, effect as i32);
            assert!(diag.retry_after.is_none());
        }
    }

    #[test]
    fn retry_after_is_present_only_when_diagnosed_with_no_fabricated_default() {
        let undiagnosed = detail(Anomaly::from_code(
            ErrorCode::new("rtdb/erased-since-basis", Kind::Busy(BusyKind::Busy)),
            "Rewrite pending",
        ));
        assert!(undiagnosed.diagnostics.as_ref().unwrap().retry_after.is_none());

        let diagnosed = detail(
            Anomaly::from_code(ErrorCode::new("rtdb/window-pending", Kind::Busy(BusyKind::Busy)), "Not open yet")
                .with_retry_after(Duration::from_millis(42)),
        );
        let delay = diagnosed
            .diagnostics
            .as_ref()
            .unwrap()
            .retry_after
            .as_ref()
            .unwrap();
        assert_eq!((delay.seconds, delay.nanos), (0, 42_000_000));
    }

}
