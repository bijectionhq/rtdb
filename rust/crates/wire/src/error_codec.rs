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

use crate::error::v1::{Error, ErrorDiagnostics, ErrorKind, KeyState, Remedy as WireRemedy};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod foreign_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod table;

use table::RemedyForm;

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

pub(crate) fn message(native: &Anomaly) -> &str {
    table::message_or_code(native.message.as_deref(), native.diagnostic_code())
}

pub fn encode_anomaly(native: &Anomaly) -> Error {
    encode_with_message(native, message(native).to_owned())
}

#[cfg(feature = "grpc")]
pub(crate) fn encode_owned(mut native: Anomaly) -> Error {
    let message = native.message.take().unwrap_or_else(|| native.diagnostic_code().to_owned());
    encode_with_message(&native, message)
}

/// Canonical single encoder from Foundation `Anomaly` to `rtdb.error.v1.Error`.
fn encode_with_message(native: &Anomaly, message: String) -> Error {
    let form = table::kind_form(&native.kind);
    let root = native.rejected_grant_root();
    Error {
        kind: native.class() as i32,
        diagnostic_code: native.diagnostic_code().to_owned(),
        key_state: key_state(native) as i32,
        fork_id_spent: native.has_detail(public::FORK_ID_SPENT),
        birth_ended_unborn: native.has_detail(public::BIRTH_ENDED_UNBORN),
        message,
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
        remedy: native.remedy().map(wire_remedy),
    }
}

fn decoded_code(wire: &Error) -> rtdb_value::error::Code {
    use table::Decoded;
    if table::ended_birth(wire.kind, wire.key_state, wire.fork_id_spent, wire.birth_ended_unborn) {
        return public::BIRTH_ENDED_UNBORN.code();
    }
    let limit = wire.diagnostics.as_ref().and_then(|d| d.limit).and_then(table::limit_of);
    let overload = wire.overload.and_then(table::overload_of);
    match table::decode_step(
        wire.kind, wire.key_state, wire.receipt_position, wire.fork_id_spent && !wire.birth_ended_unborn, wire.feature.is_some(), limit, overload,
    ) {
        Decoded::Detail(detail) => detail.code(),
        Decoded::Native(kind) => kind.code(),
        Decoded::Erased => match &wire.erased_unit {
            Some(unit) => Kind::Conflict(ConflictKind::Erased { unit: unit.clone() }).code(),
            None => public::UNIT_ERASED_SINCE_DECISION.code(),
        },
    }
}

/// Canonical single decoder from `rtdb.error.v1.Error` to Foundation `Anomaly`.
pub fn decode_anomaly(wire: &Error) -> Anomaly {
    decode_with_message(wire, wire.message.clone())
}

fn decode_owned(mut wire: Error) -> Anomaly {
    let message = std::mem::take(&mut wire.message);
    decode_with_message(&wire, message)
}

fn decode_with_message(wire: &Error, message: String) -> Anomaly {
    let mut anomaly = Anomaly::from_code(decoded_code(wire), message);
    if matches!(wire.kind(), ErrorKind::UnknownOutcome | ErrorKind::Unspecified) || table::marks_prior_use_unknown(anomaly.effect(), wire.diagnostics.as_ref().map(|diagnostics| diagnostics.effect)) {
        anomaly = anomaly.with_prior_use_unknown();
    }
    if let Some(code) = &wire.busy_code {
        anomaly = anomaly.with_busy_code(code.clone());
    }
    if let Some(remedy) = wire.remedy.as_ref().and_then(native_remedy) {
        anomaly = anomaly.with_remedy(remedy);
    }
    attach_diagnostics(anomaly, wire)
}

fn attach_diagnostics(mut anomaly: Anomaly, wire: &Error) -> Anomaly {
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
        &anomaly.kind, wire.root_id.as_deref(), wire.root_version, wire.current_root_version, wire.root_pool.as_deref(),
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
        return Error::decode(bytes::Buf::chain(first, rest)).map(decode_owned);
    }
    Error::decode(bytes).map(decode_owned)
}

/// The kind of a failure that arrived as the gRPC status `number` alone, from a proxy or a library and not from a server of RTDB.
/// It is the only reading of a bare number. [`table::grpc_code_number`] is the way out, which is not its inverse, because many
/// kinds leave under one number.
pub fn foreign_kind(number: i32) -> Kind {
    use foreign_step::{Access, Failure, Service};
    match foreign_step::classify(number) {
        Failure::Request(request) => foreign_request(request),
        Failure::Access(Access::Unauthenticated) => Kind::Forbidden(ForbiddenKind::AuthenticationFailed),
        Failure::Access(Access::Forbidden) => Kind::Forbidden(ForbiddenKind::PermissionDenied),
        Failure::Service(Service::Conflict) => Kind::Conflict(ConflictKind::Conflict),
        Failure::Service(Service::Busy) => Kind::Busy(BusyKind::ResourceExhausted),
        Failure::Service(Service::Unavailable) => Kind::Unavailable(UnavailableKind::Unavailable),
        Failure::End(end) => foreign_end(end),
    }
}

fn foreign_request(request: foreign_step::Request) -> Kind {
    use foreign_step::Request;
    match request {
        Request::Incorrect => Kind::Incorrect(IncorrectKind::Invalid),
        Request::Unsupported => Kind::Unsupported(UnsupportedKind::Unsupported),
        Request::NotFound => Kind::NotFound(NotFoundKind::NotFound),
    }
}

fn foreign_end(end: foreign_step::End) -> Kind {
    use foreign_step::End;
    match end {
        End::Deadline => Kind::Interrupted(InterruptedKind::DeadlineExceeded),
        End::Cancelled => Kind::Interrupted(InterruptedKind::Cancelled),
        End::Unknown => Kind::Interrupted(InterruptedKind::CompletionUnknown),
        End::Fault => Kind::Fault(FaultKind::Internal),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::v1::OutcomeEffect as WireEffect;
    use rtdb_value::error::OutcomeEffect as NativeEffect;

    #[test]
    fn only_a_missing_message_falls_back_to_the_diagnostic_code() {
        let mut native = Anomaly::erased(vec![3; 64]);
        for text in [Some(String::new()), Some(String::from("detail")), None] {
            native.message = text;
            let expected = native.message.as_deref().unwrap_or_else(|| native.diagnostic_code());
            assert_eq!(encode_anomaly(&native).message, expected);
            #[cfg(feature = "grpc")]
            assert_eq!(encode_owned(native.clone()).message, expected);
        }
    }

    #[test]
    fn a_decoded_detail_transfers_its_message_without_changing_diagnostics() {
        let native = Anomaly::erased(vec![3; 64]).with_retry_after(Duration::from_secs(2)).with_prior_use_unknown();
        let wire = encode_anomaly(&native);
        let expected = decode_anomaly(&wire);
        let address = wire.message.as_ptr();
        let actual = decode_owned(wire);
        assert_eq!(actual.message.as_ref().unwrap().as_ptr(), address);
        assert_eq!(actual, expected);
        assert_eq!(decode_error_bytes(&encode_error_bytes(&native)).unwrap(), expected);
    }

    #[test]
    fn a_plain_fault_has_no_kind_payload_and_position_zero_is_explicit() {
        let empty = table::KindForm::default();
        assert_eq!(empty, table::KindForm { limit: None, overload: None, receipt_position: None, erased_unit: None });
        assert_eq!(table::kind_form(&Kind::Fault(FaultKind::Internal)), empty);
        let conflict = Kind::Conflict(ConflictKind::RetryUnverifiable { position: 0 });
        assert_eq!(table::kind_form(&conflict), table::KindForm { receipt_position: Some(0), ..empty });
    }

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
    fn staged_publication_conflicts_encode_to_their_caller_actions() {
        use rtdb_value::error::PublicationMoveCause;

        for (kind, expected_wire, expected_decoded) in [
            (
                ConflictKind::PublicationMoved { cause: PublicationMoveCause::Lease },
                ErrorKind::Conflict,
                Kind::Conflict(ConflictKind::Conflict).code(),
            ),
            (
                ConflictKind::PublicationAbandoned { position: 13, released_bytes: 17 },
                ErrorKind::Conflict,
                Kind::Conflict(ConflictKind::Conflict).code(),
            ),
            (
                ConflictKind::StagedRestored { position: 13, cap: 9, released_bytes: 17 },
                ErrorKind::Conflict,
                Kind::Conflict(ConflictKind::Conflict).code(),
            ),
            (
                ConflictKind::StagedErased { position: 13, released_bytes: None },
                ErrorKind::Erased,
                public::UNIT_ERASED_SINCE_DECISION.code(),
            ),
        ] {
            let wire = encode_anomaly(&Anomaly::from_code(Kind::Conflict(kind).code(), "staged"));
            assert_eq!(wire.kind(), expected_wire);
            let decoded = decode_anomaly(&wire);
            assert_eq!(decoded.code, expected_decoded);
            assert_eq!(decoded.class() as i32, expected_wire as i32);
        }
    }

    #[test]
    fn unknown_classes_never_settle_a_write() {
        let wire = Error { kind: 999, diagnostics: Some(ErrorDiagnostics {
            effect: WireEffect::NotApplied.into(), ..Default::default()
        }), ..Default::default() };
        assert_eq!(decode_anomaly(&wire).effect(), NativeEffect::MayHaveApplied);
    }
}
