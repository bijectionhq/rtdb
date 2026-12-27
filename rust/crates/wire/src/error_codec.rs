//! Single construction and decode point for `rtdb.error.v1.Error` (Pass N §3.2 & DEVIATIONS Amendment 9).
//!
//! [`table`] decodes the behavioral kind and [`public`] preserves the exact public code of a plain row.

/// Binary metadata on a gRPC status carrying an RTDB anomaly.
pub const ERROR_HEADER: &str = "rtdb-error-bin";

use rtdb_value::error::public;
use std::time::Duration;

use prost::Message;
use rtdb_value::error::{
    Anomaly, BusyKind, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, InterruptedKind, Kind, NotFoundKind,
    Remedy as NativeRemedy, UnavailableKind, UnsupportedKind,
};

use crate::error::v1::{Error, ErrorDiagnostics, ErrorKind, KeyState, Remedy as WireRemedy, StagingRelease};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod foreign_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod table;

use table::{Release, RemedyForm};

fn key_state(native: &Anomaly) -> KeyState {
    match native.kind {
        Kind::NotFound(NotFoundKind::KeyExpired) | Kind::Conflict(ConflictKind::RetryHistoryLost) => KeyState::Expired,
        Kind::Conflict(ConflictKind::RetryUnverifiable { .. }) => KeyState::Unverifiable,
        Kind::Conflict(ConflictKind::RetryAnotherPlace) => KeyState::OtherAnchor,
        _ if native.has_detail(public::KEY_CONFLICT) => KeyState::Occupied,
        _ => KeyState::Unspecified,
    }
}

fn proto_duration(delay: Duration) -> prost_types::Duration {
    let (seconds, nanos) = table::duration_to_wire(delay.as_secs(), delay.subsec_nanos());
    prost_types::Duration { seconds, nanos }
}

fn native_duration(delay: &prost_types::Duration) -> Option<Duration> {
    table::duration_from_wire(delay.seconds, delay.nanos).map(|(secs, nanos)| Duration::new(secs, nanos))
}

fn wire_remedy(remedy: NativeRemedy) -> WireRemedy {
    let RemedyForm { repeat, cause, earliest_until_micros, greatest_position, least_position, greatest_retain_seconds, restore_id } =
        table::remedy_form(remedy);
    WireRemedy {
        repeat, cause, earliest_until_micros, greatest_position, least_position, greatest_retain_seconds,
        restore_id: table::restore_field(restore_id),
    }
}

fn native_remedy(wire: &WireRemedy) -> Option<NativeRemedy> {
    let &WireRemedy {
        repeat, cause, earliest_until_micros, greatest_position, least_position, greatest_retain_seconds, ref restore_id,
    } = wire;
    // Half an id is no id, and it does not say that no restore hides the head.
    let restore_id = table::optional_exact32(restore_id.as_deref())?;
    table::remedy_told(RemedyForm {
        repeat, cause, earliest_until_micros, greatest_position, least_position, greatest_retain_seconds, restore_id,
    })
}

/// Canonical single encoder from Foundation `Anomaly` to `rtdb.error.v1.Error`.
pub fn encode_anomaly(native: &Anomaly) -> Error {
    let form = table::kind_form(&native.kind);
    let message = native.message.as_deref().unwrap_or_else(|| native.diagnostic_code());
    let root = native.rejected_grant_root();
    Error {
        kind: native.class() as i32,
        diagnostic_code: native.diagnostic_code().to_owned(),
        key_state: key_state(native) as i32,
        fork_id_spent: native.has_detail(public::FORK_ID_SPENT),
        message: message.to_owned(),
        diagnostics: Some(ErrorDiagnostics {
            retry_after: native.retry_after().map(proto_duration),
            effect: table::effect_number(native.effect()),
            limit: form.limit,
        }),
        feature: native
            .context
            .get("feature")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned),
        overload: form.overload,
        erased_unit: form.erased_unit,
        expected_calibration_bound: native.expected_calibration_bound(),
        root_id: root.map(|root| root.id.to_owned()),
        root_version: root.map(|root| root.version),
        current_root_version: root.and_then(|root| root.current_version),
        root_pool: root.and_then(|root| root.pool).map(str::to_owned),
        busy_code: native.busy_code().map(str::to_owned),
        receipt_position: form.receipt_position,
        staging_release: form.release.map(|Release { position, cap, released_bytes }| StagingRelease { position, cap, released_bytes }),
        publication_moved_cause: form.move_cause,
        remedy: native.remedy().map(wire_remedy),
    }
}

/// Canonical single decoder from `rtdb.error.v1.Error` to Foundation `Anomaly`.
pub fn decode_anomaly(wire: &Error) -> Anomaly {
    use rtdb_value::error::LimitKind;
    let code = match (wire.kind(), wire.key_state()) {
        (ErrorKind::UnknownOutcome, KeyState::Unverifiable) => match wire.receipt_position {
            Some(position) => Kind::Conflict(ConflictKind::RetryUnverifiable { position }).code(),
            None => public::OUTCOME_UNKNOWN.code(),
        },
        (ErrorKind::UnknownOutcome, KeyState::Expired) => Kind::NotFound(NotFoundKind::KeyExpired).code(),
        (ErrorKind::UnknownOutcome, KeyState::OtherAnchor) => Kind::Conflict(ConflictKind::RetryAnotherPlace).code(),
        (ErrorKind::Conflict, KeyState::Occupied) => public::KEY_CONFLICT.code(),
        (ErrorKind::Conflict, _) if wire.fork_id_spent => public::FORK_ID_SPENT.code(),
        (ErrorKind::Conflict, _) => Kind::Conflict(ConflictKind::Conflict).code(),
        (ErrorKind::GuardFailed, _) => public::ASSERT_FAILED.code(),
        (ErrorKind::UniqueViolation, _) => public::DUPLICATE.code(),
        (ErrorKind::CounterBound, _) => public::CAPACITY_EXCEEDED.code(),
        (ErrorKind::Unauthorized, _) => Kind::Forbidden(ForbiddenKind::PermissionDenied).code(),
        (ErrorKind::NotFound, _) => Kind::NotFound(NotFoundKind::NotFound).code(),
        (ErrorKind::AlreadyExists, _) => public::NAME_TAKEN.code(),
        (ErrorKind::InvalidRequest, _) if wire.feature.is_some() => Kind::Unsupported(UnsupportedKind::Unsupported).code(),
        (ErrorKind::InvalidRequest, _) => Kind::Incorrect(IncorrectKind::Invalid).code(),
        (ErrorKind::CursorExpired, _) => Kind::Conflict(ConflictKind::RankedContinuationStale).code(),
        (ErrorKind::RetainedFloorViolated, _) => Kind::NotFound(NotFoundKind::NotRetained).code(),
        (ErrorKind::Erased, _) => match &wire.erased_unit {
            Some(unit) => Kind::Conflict(ConflictKind::Erased { unit: unit.clone() }).code(),
            None => public::UNIT_ERASED_SINCE_DECISION.code(),
        },
        (ErrorKind::LimitExceeded, _) => Kind::Incorrect(IncorrectKind::LimitExceeded(
            wire.diagnostics.as_ref().and_then(|d| d.limit).and_then(table::limit_of).unwrap_or(LimitKind::RequestSize),
        )).code(),
        (ErrorKind::Overloaded, _) => Kind::Busy(wire.overload.and_then(table::overload_of)
            .map_or(BusyKind::Busy, BusyKind::Overloaded)).code(),
        (ErrorKind::Unavailable, _) => Kind::Unavailable(UnavailableKind::Unavailable).code(),
        (ErrorKind::UnknownOutcome | ErrorKind::Unspecified, _) => public::OUTCOME_UNKNOWN.code(),
    };
    let kind = code.kind.clone();
    let mut anomaly = Anomaly::from_code(code, wire.message.clone());
    if matches!(wire.kind(), ErrorKind::UnknownOutcome | ErrorKind::Unspecified) || table::marks_prior_use_unknown(anomaly.effect(), wire.diagnostics.as_ref().map(|diagnostics| diagnostics.effect)) {
        anomaly = anomaly.with_prior_use_unknown();
    }
    if let Some(code) = &wire.busy_code {
        anomaly = anomaly.with_busy_code(code.clone());
    }
    if let Some(remedy) = wire.remedy.as_ref().and_then(native_remedy) {
        anomaly = anomaly.with_remedy(remedy);
    }
    attach_diagnostics(anomaly, &kind, wire)
}

fn attach_diagnostics(mut anomaly: Anomaly, kind: &Kind, wire: &Error) -> Anomaly {
    if let Some(delay) = wire.diagnostics.as_ref().and_then(|diag| diag.retry_after.as_ref()).and_then(native_duration) {
        anomaly = anomaly.with_retry_after(delay);
    }
    if let Some(bound) = wire.expected_calibration_bound
        && anomaly.admits_calibration_bound()
    {
        anomaly = anomaly.with_expected_calibration_bound(bound);
    }
    if anomaly.code.detail.is_none()
        && let Some((id, version, current_version, pool)) = table::rejected_root(
        kind, wire.root_id.as_deref(), wire.root_version, wire.current_root_version, wire.root_pool.as_deref(),
    ) {
        anomaly = anomaly.with_rejected_grant_root(rtdb_value::error::RejectedGrantRoot {
            id, version, current_version, pool,
        });
    }
    if let Some(feature) = &wire.feature {
        anomaly = anomaly.with_context("feature", serde_json::Value::String(feature.clone()));
    }
    anomaly
}

pub fn encode_error_bytes(native: &Anomaly) -> Vec<u8> {
    encode_anomaly(native).encode_to_vec()
}

pub fn decode_error_bytes(bytes: &[u8]) -> Result<Anomaly, prost::DecodeError> {
    if rtdb_buggify::buggify!("wire::fragment_error_detail") {
        let (first, rest) = bytes.split_at(bytes.len() / 2);
        return Error::decode(bytes::Buf::chain(first, rest)).map(|wire| decode_anomaly(&wire));
    }
    Error::decode(bytes).map(|wire| decode_anomaly(&wire))
}

/// The kind of a failure that arrived as the gRPC status `number` alone, from a proxy or a library and not from a server of RTDB.
/// It is the only reading of a bare number. [`table::grpc_code_number`] is the way out, which is not its inverse, because many
/// kinds leave under one number.
pub fn foreign_kind(number: i32) -> Kind {
    use foreign_step::{Access, End, Failure, Request, Service};
    match foreign_step::classify(number) {
        Failure::Request(Request::Incorrect) => Kind::Incorrect(IncorrectKind::Invalid),
        Failure::Request(Request::Unsupported) => Kind::Unsupported(UnsupportedKind::Unsupported),
        Failure::Request(Request::NotFound) => Kind::NotFound(NotFoundKind::NotFound),
        Failure::Access(Access::Unauthenticated) => Kind::Forbidden(ForbiddenKind::AuthenticationFailed),
        Failure::Access(Access::Forbidden) => Kind::Forbidden(ForbiddenKind::PermissionDenied),
        Failure::Service(Service::Conflict) => Kind::Conflict(ConflictKind::Conflict),
        Failure::Service(Service::Busy) => Kind::Busy(BusyKind::ResourceExhausted),
        Failure::Service(Service::Unavailable) => Kind::Unavailable(UnavailableKind::Unavailable),
        Failure::End(End::Deadline) => Kind::Interrupted(InterruptedKind::DeadlineExceeded),
        Failure::End(End::Cancelled) => Kind::Interrupted(InterruptedKind::Cancelled),
        Failure::End(End::Unknown) => Kind::Interrupted(InterruptedKind::CompletionUnknown),
        Failure::End(End::Fault) => Kind::Fault(FaultKind::Internal),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::v1::OutcomeEffect as WireEffect;
    use rtdb_value::error::OutcomeEffect as NativeEffect;

    #[test]
    fn a_bare_number_reads_as_a_kind_that_leaves_under_it() {
        // 11, 6 and 15 have no kind of their own, and 9 says of a foreign server only that it failed.
        for number in [1, 2, 3, 4, 5, 7, 8, 10, 12, 13, 14, 16] {
            assert_eq!(table::grpc_code_number(&foreign_kind(number), None), number);
        }
        for (number, read_as) in [(11, 3), (6, 10), (15, 13), (9, 13), (0, 13), (17, 13)] {
            assert_eq!(foreign_kind(number), foreign_kind(read_as));
        }
    }

    /// A write whose error does not say its effect may have been made, so its key is resolved and not used again.
    #[test]
    fn an_error_that_does_not_say_its_effect_is_never_told_as_not_applied() {
        let kind = public::ASSERT_FAILED.code();
        let wire = encode_anomaly(&Anomaly::from_code(kind.clone(), "refused"));
        assert_eq!(decode_anomaly(&wire).effect(), NativeEffect::NotApplied);
        for effect in [WireEffect::Unspecified as i32, WireEffect::MayHaveApplied as i32, 3, -1] {
            let unsaid = Error { diagnostics: Some(ErrorDiagnostics { effect, ..Default::default() }), ..wire.clone() };
            assert_eq!(decode_anomaly(&unsaid).code, kind);
            assert_eq!(decode_anomaly(&unsaid).effect(), NativeEffect::MayHaveApplied);
        }
        assert_eq!(decode_anomaly(&Error { diagnostics: None, ..wire }).effect(), NativeEffect::MayHaveApplied);
    }

    #[test]
    fn fragmented_detail_preserves_uncertain_outcomes_and_rejects_truncation() {
        use rtdb_buggify::{BUGGIFY_PPM_SCALE, BuggifyConfig, BuggifyGuard};

        let kind = Kind::Conflict(ConflictKind::RetryUnverifiable { position: 300 });
        let bytes = encode_error_bytes(&Anomaly::from_code(kind.code(), "receipt history expired"));
        let _guard = BuggifyGuard::enter(33, BuggifyConfig::always_active(BUGGIFY_PPM_SCALE));
        let decoded = decode_error_bytes(&bytes).unwrap();
        assert_eq!(decoded.kind, kind);
        assert_eq!(decoded.effect(), NativeEffect::MayHaveApplied);
        assert!(decode_error_bytes(&[0x0a, 0x02, 0x01]).is_err());
    }

    #[test]
    fn a_remedy_crosses_with_its_values_and_one_that_is_unknown_is_left_out() {
        use rtdb_value::timestamp::Timestamp;

        let refusal = Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "refused");
        assert_eq!(encode_anomaly(&refusal).remedy, None);
        for remedy in [
            NativeRemedy::PinEndTooEarly { earliest: Timestamp(51) }, NativeRemedy::PinSettled, NativeRemedy::PageTokenExpired,
            NativeRemedy::CutPastHead { greatest: None }, NativeRemedy::CutPastHead { greatest: Some(8) },
            NativeRemedy::RestorePastHead { greatest: 8 }, NativeRemedy::CutBeforeFloor { floor: 9 }, NativeRemedy::LastCommitOutdated,
            NativeRemedy::KeyFromFuture, NativeRemedy::CursorUnusable, NativeRemedy::RetentionTooLong { greatest_seconds: 60 },
            NativeRemedy::PredecessorMoved, NativeRemedy::BoundLowered, NativeRemedy::HoldsOverRestore { restore: None },
            NativeRemedy::HoldsOverRestore { restore: Some([0; 32]) },
            NativeRemedy::HoldsOverRestore { restore: Some([7; 32]) },
            NativeRemedy::HoldsOverRestore { restore: Some(std::array::from_fn(|i| i as u8)) },
        ] {
            let wire = encode_anomaly(&refusal.clone().with_remedy(remedy));
            assert_eq!(decode_anomaly(&wire).remedy(), Some(remedy));
            let canonical = wire_remedy(remedy);
            let padded = WireRemedy {
                repeat: 0,
                least_position: canonical.least_position.or(Some(u64::MAX)),
                greatest_retain_seconds: canonical.greatest_retain_seconds.or(Some(0)),
                ..canonical.clone()
            };
            assert_eq!(native_remedy(&padded).map(wire_remedy), Some(canonical));
            let newer = Error { remedy: wire.remedy.map(|remedy| WireRemedy { cause: 99, ..remedy }), ..wire };
            assert_eq!(decode_anomaly(&newer).remedy(), None);
        }
        let named = encode_anomaly(&refusal.with_remedy(NativeRemedy::HoldsOverRestore { restore: Some([7; 32]) }));
        for width in [0, 16, 31, 33] {
            let mut malformed = named.clone();
            malformed.remedy.as_mut().unwrap().restore_id = Some(vec![7; width]);
            assert_eq!(decode_anomaly(&malformed).remedy(), None, "{width}");
        }
    }

    #[test]
    fn caller_actions_survive_while_diagnostic_text_has_no_authority() {
        for (code, expected) in [
            (public::ASSERT_FAILED.code(), ErrorKind::GuardFailed),
            (public::DUPLICATE.code(), ErrorKind::UniqueViolation),
            (public::CAPACITY_EXCEEDED.code(), ErrorKind::CounterBound),
            (public::WRITER_EPOCH_STALE.code(), ErrorKind::Unavailable),
            (public::NAME_TAKEN.code(), ErrorKind::AlreadyExists),
            (public::CUT_RETIRED.code(), ErrorKind::RetainedFloorViolated),
            (public::OUTCOME_UNKNOWN.code(), ErrorKind::UnknownOutcome),
        ] {
            let mut wire = encode_anomaly(&Anomaly::from_code(code, "diagnosis"));
            assert_eq!(wire.kind(), expected);
            wire.diagnostic_code = public::DUPLICATE.name().into();
            assert_eq!(decode_anomaly(&wire).class() as i32, expected as i32);
        }
    }

    #[test]
    fn a_redirect_discloses_no_destination() {
        let wire = encode_anomaly(&Anomaly::moved("private-pool".to_owned(), 22));
        assert_eq!(wire.kind(), ErrorKind::Unavailable);
        assert!(matches!(decode_anomaly(&wire).kind, Kind::Unavailable(_)));
    }

    #[test]
    fn unknown_classes_never_settle_a_write() {
        let wire = Error { kind: 999, diagnostics: Some(ErrorDiagnostics {
            effect: WireEffect::NotApplied.into(), ..Default::default()
        }), ..Default::default() };
        assert_eq!(decode_anomaly(&wire).effect(), NativeEffect::MayHaveApplied);
    }
}
