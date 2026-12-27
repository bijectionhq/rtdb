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

use crate::error::v1::{
    Error, ErrorDiagnostics, Moved as WireMoved, Remedy as WireRemedy, ReservationStockExhausted, RouteRefusal as WireRoute,
    StagingRelease, route_refusal::Refusal as WireRouteOneof,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod foreign_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod table;

use table::{KindForm, Release, RemedyForm, RouteForm};

fn wire_route(route: RouteForm) -> WireRoute {
    WireRoute {
        refusal: Some(match route {
            RouteForm::Gone => WireRouteOneof::Gone(()),
            RouteForm::Moved { pool, route_generation } => WireRouteOneof::Moved(WireMoved { pool, route_generation }),
            RouteForm::NotHere { redirect } => WireRouteOneof::NotHereRedirect(redirect),
            RouteForm::WriterClosing => WireRouteOneof::WriterClosing(()),
            RouteForm::NoWriter => WireRouteOneof::NoWriter(()),
            RouteForm::NotSeat => WireRouteOneof::NotSeat(()),
        }),
    }
}

fn route_form(route: &WireRoute) -> Option<RouteForm> {
    Some(match route.refusal.as_ref()? {
        WireRouteOneof::Gone(()) => RouteForm::Gone,
        WireRouteOneof::Moved(moved) => RouteForm::Moved { pool: moved.pool.clone(), route_generation: moved.route_generation },
        WireRouteOneof::NotHereRedirect(redirect) => RouteForm::NotHere { redirect: redirect.clone() },
        WireRouteOneof::WriterClosing(()) => RouteForm::WriterClosing,
        WireRouteOneof::NoWriter(()) => RouteForm::NoWriter,
        WireRouteOneof::NotSeat(()) => RouteForm::NotSeat,
    })
}

fn kind_form(wire: &Error) -> KindForm {
    KindForm {
        number: wire.kind,
        limit: wire.diagnostics.as_ref().and_then(|diagnostics| diagnostics.limit),
        overload: wire.overload,
        stock: wire.reservation_stock_exhausted.as_ref().map(|exhausted| exhausted.stock),
        move_cause: wire.publication_moved_cause,
        receipt_position: wire.receipt_position,
        release: wire.staging_release.as_ref().map(|&StagingRelease { position, cap, released_bytes }| Release { position, cap, released_bytes }),
        erased_unit: wire.erased_unit.clone(),
        route: wire.route.as_ref().and_then(route_form),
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
        kind: native.code.detail.map_or(form.number, |detail| i32::from(detail.number())),
        message: message.to_owned(),
        diagnostics: Some(ErrorDiagnostics {
            retry_after: native.retry_after().map(proto_duration),
            effect: table::effect_number(native.effect()),
            limit: form.limit,
        }),
        route: form.route.map(wire_route),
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
        reservation_stock_exhausted: form.stock.map(|stock| ReservationStockExhausted { stock }),
        busy_code: native.busy_code().map(str::to_owned),
        receipt_position: form.receipt_position,
        staging_release: form.release.map(|Release { position, cap, released_bytes }| StagingRelease { position, cap, released_bytes }),
        publication_moved_cause: form.move_cause,
        remedy: native.remedy().map(wire_remedy),
    }
}

/// Canonical single decoder from `rtdb.error.v1.Error` to Foundation `Anomaly`.
pub fn decode_anomaly(wire: &Error) -> Anomaly {
    // An error whose kind cannot be read is a fault of the peer, and a fault never says that nothing was applied.
    let kind = table::decoded_kind(kind_form(wire));
    // A definite kind can carry indeterminate prior use for a keyed refusal, and an error that does not say its effect
    // never says that nothing was applied.
    let code = match u8::try_from(wire.kind).ok().and_then(public::detail) {
        Some(detail) => detail.code(),
        None => kind.code(),
    };
    let mut anomaly = Anomaly::from_code(code, wire.message.clone());
    if table::marks_prior_use_unknown(anomaly.effect(), wire.diagnostics.as_ref().map(|diagnostics| diagnostics.effect)) {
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
    use crate::error::v1::{ErrorKind, LimitKind as WireLimit, OutcomeEffect as WireEffect, OverloadDimension, PublicationMovedCause,
        remedy::Cause, reservation_stock_exhausted::Stock};
    use rtdb_value::error::{
        Code, LimitKind as NativeLimit, OutcomeEffect as NativeEffect, Overload, PublicationMoveCause, ReservationStock,
        ReservationStockExhaustion, RouteRefusal as NativeRoute,
    };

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

    /// The table and the schema give one number one name.
    #[test]
    fn the_table_and_the_schema_name_the_same_numbers() {
        let named = |row: table::Row| match row {
            table::Row::Plain(kind) => format!("{kind:?}").replace(['(', ')'], ""),
            table::Row::Unknown => String::from("Unspecified"),
            row => format!("{row:?}"),
        };
        // A leaf that repeats the name of its family, or that is written in another form on the wire.
        let schema = |kind: ErrorKind| match kind {
            ErrorKind::IncorrectGrammarRejected => "IncorrectInvalid".to_owned(),
            ErrorKind::Unsupported => "UnsupportedUnsupported".to_owned(),
            ErrorKind::NotFound => "NotFoundNotFound".to_owned(),
            ErrorKind::Conflict => "ConflictConflict".to_owned(),
            ErrorKind::ConflictOptimistic => "ConflictOptimisticConflict".to_owned(),
            ErrorKind::ConflictFusionImage => "ConflictFusionImageConflict".to_owned(),
            ErrorKind::Busy => "BusyBusy".to_owned(),
            ErrorKind::BusySpan => "BusySpanBusy".to_owned(),
            ErrorKind::Unavailable => "UnavailableUnavailable".to_owned(),
            ErrorKind::IncorrectLimitExceeded => "Limit".to_owned(),
            ErrorKind::BusyOverloaded => "Overload".to_owned(),
            ErrorKind::ConflictReservationStockExhausted => "Stock".to_owned(),
            ErrorKind::ConflictPublicationMoved => "MoveCause".to_owned(),
            ErrorKind::ConflictRetryUnverifiable => "Receipt".to_owned(),
            ErrorKind::ConflictPublicationAbandoned => "Abandoned".to_owned(),
            ErrorKind::ConflictStagedErased => "StagedErased".to_owned(),
            ErrorKind::ConflictStagedRestored => "StagedRestored".to_owned(),
            ErrorKind::ConflictErased => "Unit".to_owned(),
            ErrorKind::RouteMoved => "Moved".to_owned(),
            ErrorKind::RouteNotHere => "NotHere".to_owned(),
            kind => format!("{kind:?}"),
        };
        for number in 0..=1_000 {
            if let Some(detail) = u8::try_from(number).ok().and_then(public::detail) {
                let wire = ErrorKind::try_from(number).unwrap();
                let code = detail.code();
                assert_eq!(table::row_of(number), table::Row::Plain(code.kind.clone()));
                assert_eq!(encode_anomaly(&Anomaly::from_code(code.clone(), "detail")).kind, wire as i32);
                assert_eq!(decode_anomaly(&Error { kind: number, ..Default::default() }).code, code);
                continue;
            }
            assert_eq!(named(table::row_of(number)), schema(ErrorKind::try_from(number).unwrap_or(ErrorKind::Unspecified)), "{number}");
        }
        for number in -1..=100 {
            macro_rules! same {
                ($read:expr, $wire:ident) => {
                    assert_eq!($read(number).map(|case| format!("{case:?}")),
                        $wire::try_from(number).ok().filter(|case| *case != $wire::Unspecified).map(|case| format!("{case:?}")))
                };
            }
            same!(table::limit_of, WireLimit);
            same!(table::overload_of, OverloadDimension);
            same!(table::stock_of, Stock);
            same!(table::move_cause_of, PublicationMovedCause);
            let form = RemedyForm {
                repeat: 1, cause: number, earliest_until_micros: Some(1), greatest_position: Some(1), least_position: Some(1),
                greatest_retain_seconds: Some(1), restore_id: Some([1; 32]),
            };
            assert_eq!(table::remedy_told(form).map(|remedy| format!("{remedy:?}").split(' ').next().map(str::to_owned)),
                Cause::try_from(number).ok().filter(|cause| *cause != Cause::Unspecified).map(|cause| Some(format!("{cause:?}"))));
        }
        assert_eq!(table::effect_number(NativeEffect::NotApplied), WireEffect::NotApplied as i32);
        assert_eq!(table::effect_number(NativeEffect::MayHaveApplied), WireEffect::MayHaveApplied as i32);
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
    fn a_retired_shard_movement_kind_decodes_as_unknown() {
        let wire = Error { kind: 101, ..Default::default() };
        assert_eq!(decode_anomaly(&wire).kind, Kind::Fault(FaultKind::Internal));
    }

    #[test]
    fn retained_release_unverifiable_round_trips_its_position() {
        let kind = Kind::Conflict(ConflictKind::RetryUnverifiable { position: 11 });
        let error = Anomaly::from_code(kind.code(), "The recorded body cannot be compared");
        let wire = encode_anomaly(&error);
        let decoded = decode_anomaly(&wire);
        assert_eq!(decoded.kind, kind);
        assert_eq!(decoded.effect(), NativeEffect::MayHaveApplied);
    }

    #[test]
    fn staging_release_round_trips_position_cap_and_bytes() {
        for kind in [
            ConflictKind::PublicationAbandoned { position: 11, released_bytes: 300 },
            ConflictKind::StagedErased { position: 12, released_bytes: Some(200) },
            ConflictKind::StagedErased { position: 13, released_bytes: None },
            ConflictKind::StagedRestored { position: 14, cap: 11, released_bytes: 100 },
        ] {
            let error = Anomaly::from_code(Kind::Conflict(kind).code(), "Staging settled");
            let wire = encode_anomaly(&error);
            assert_eq!(decode_anomaly(&wire).kind, error.kind);
            let malformed = Error { staging_release: None, ..wire };
            assert_eq!(decode_anomaly(&malformed).kind, Kind::Fault(FaultKind::Internal));
        }
    }

    #[test]
    fn publication_movement_round_trips_one_code_and_each_cause() {
        for cause in [PublicationMoveCause::Manifest, PublicationMoveCause::Root,
            PublicationMoveCause::Placement, PublicationMoveCause::Lease] {
            let error = Anomaly::publication_moved(cause, "Staging premise changed");
            let wire = encode_anomaly(&error);
            assert_eq!(wire.kind, ErrorKind::ConflictPublicationMoved as i32);
            assert_eq!(decode_anomaly(&wire).kind, error.kind);
            assert_eq!(decode_anomaly(&wire).code.name, "rtdb.error/conflict-publication-moved");
            let malformed = Error { publication_moved_cause: None, ..wire };
            assert_eq!(decode_anomaly(&malformed).kind, Kind::Fault(FaultKind::Internal));
        }
    }

    #[test]
    fn rejected_grant_root_round_trips_public_versions() {
        let root = rtdb_value::error::RejectedGrantRoot {
            id: "pool-signer", version: 3, current_version: Some(5), pool: Some("example"),
        };
        let kind = Kind::Forbidden(ForbiddenKind::PermissionDenied);
        let rejection = Anomaly::from_code(kind.code(), "refused").with_rejected_grant_root(root);
        let wire = encode_anomaly(&rejection);
        assert_eq!(wire.root_id.as_deref(), Some("pool-signer"));
        assert_eq!(wire.root_version, Some(3));
        assert_eq!(wire.current_root_version, Some(5));
        assert_eq!(wire.root_pool.as_deref(), Some("example"));
        assert_eq!(decode_anomaly(&wire).rejected_grant_root(), Some(root));
        for incomplete in [
            Error { root_id: None, ..wire.clone() },
            Error { root_version: None, ..wire.clone() },
        ] {
            assert_eq!(decode_anomaly(&incomplete).rejected_grant_root(), None);
        }
        let minimal = Error { root_version: Some(0), current_root_version: None, root_pool: None, ..wire.clone() };
        assert_eq!(decode_anomaly(&minimal).rejected_grant_root(), Some(rtdb_value::error::RejectedGrantRoot {
            version: 0, current_version: None, pool: None, ..root
        }));
        let unrelated = Error { kind: ErrorKind::Unavailable as i32, ..wire };
        assert_eq!(decode_anomaly(&unrelated).rejected_grant_root(), None);
    }

    #[test]
    fn vector_calibration_refusal_preserves_the_kind_and_optional_bound() {
        let kind = Kind::Unavailable(UnavailableKind::VectorUncalibrated);
        let error = Anomaly::from_code(kind.code(), "calibration required");
        let wire = encode_anomaly(&error);
        assert_eq!(wire.kind, ErrorKind::UnavailableVectorUncalibrated as i32);
        assert_eq!(wire.expected_calibration_bound, None);
        let wire = encode_anomaly(&error.with_expected_calibration_bound(0.25));
        assert_eq!(wire.expected_calibration_bound, Some(0.25));
        let decoded = decode_anomaly(&wire);
        assert!(decoded.is(&kind));
        assert_eq!(decoded.expected_calibration_bound(), Some(0.25));
        let unrelated = Error { kind: ErrorKind::Unavailable as i32, ..wire };
        assert_eq!(decode_anomaly(&unrelated).expected_calibration_bound(), None);
    }

    #[test]
    fn error_limits_and_data_refusals_use_distinct_numbers() {
        for limit in [NativeLimit::MemoryBudget, NativeLimit::BatchSize, NativeLimit::RowCount, NativeLimit::SeriesBytes] {
            let diagnostic = table::limit_number(limit);
            let refusal = table::refused_limit_number(limit);
            assert_ne!(diagnostic, refusal);
            assert_eq!(table::limit_of(diagnostic), Some(limit));
            assert_eq!(table::refused_limit_of(refusal), Some(limit));
            assert_ne!(table::limit_of(refusal), Some(limit));
            assert_ne!(table::refused_limit_of(diagnostic), Some(limit));
        }
    }

    #[test]
    fn missing_limit_evidence_never_names_a_program_budget() {
        let kind = Kind::Incorrect(IncorrectKind::LimitExceeded(NativeLimit::Program));
        let mut wire = encode_anomaly(&Anomaly::from_code(kind.code(), "limit"));
        assert_eq!(decode_anomaly(&wire).kind, kind);
        for class in [None, Some(0), Some(i32::MAX)] {
            wire.diagnostics.as_mut().unwrap().limit = class;
            assert_eq!(decode_anomaly(&wire).kind, Kind::Fault(FaultKind::Internal));
        }
    }

    #[test]
    fn vector_work_diagnostics_survive_the_existing_row_count_wire_kind() {
        let kind = Kind::Incorrect(IncorrectKind::LimitExceeded(NativeLimit::RowCount));
        let error = Anomaly::from_code(kind.code(), "vector continuation").with_expected_calibration_bound(0.25);
        let wire = encode_anomaly(&error);
        assert_eq!(wire.kind, ErrorKind::IncorrectLimitExceeded as i32);
        let decoded = decode_anomaly(&wire);
        assert!(decoded.is(&kind));
        assert_eq!(decoded.expected_calibration_bound(), Some(0.25));
    }

    #[test]
    fn anomaly_error_wire_roundtrip_preserves_kind_effect_limit_route_and_retry_after() {
        let cases = [
            Anomaly::from_code(
                Code::new(
                    "rtdb.session/interrupted",
                    Kind::Interrupted(InterruptedKind::CompletionUnknown),
                ),
                "send fate unknown",
            ),
            Anomaly::from_code(
                Code::new(
                    "rtdb.session/deadline",
                    Kind::Interrupted(InterruptedKind::DeadlineExceeded),
                ),
                "budget lapsed",
            )
            .with_retry_after(Duration::from_millis(75)),
            Anomaly::from_code(
                Code::new(
                    "rtdb.columnar/limit",
                    Kind::Incorrect(IncorrectKind::LimitExceeded(NativeLimit::RowCount)),
                ),
                "too many rows",
            ),
            Anomaly::route(
                NativeRoute::NotHere {
                    redirect: Some("node-2:5432".into()),
                },
                "database resides elsewhere",
            ),
            Anomaly::route(NativeRoute::Gone, "name rebound"),
            Anomaly::moved("pool-b", 4),
            Anomaly::route(NativeRoute::WriterClosing, "writer closing"),
            Anomaly::overloaded(Overload::Pins, "the database's holds are full"),
        ];

        for expected in cases {
            let bytes = encode_error_bytes(&expected);
            let actual = decode_error_bytes(&bytes).unwrap();
            assert_eq!(actual.kind, expected.kind);
            assert_eq!(actual.code, expected.code.public_code(), "a decoded anomaly holds its kind's own code");
            assert_eq!(actual.effect(), expected.effect());
            assert_eq!(actual.retry_after(), expected.retry_after());
            assert_eq!(actual.limit(), expected.limit());
        }
    }

    #[test]
    fn a_moved_refusal_carries_its_pool_and_route_generation_and_is_malformed_without_them() {
        let wire = encode_anomaly(&Anomaly::moved("pool-b", 7));
        assert_eq!(wire.kind, ErrorKind::RouteMoved as i32);
        assert_eq!(
            wire.route.as_ref().and_then(|route| route.refusal.clone()),
            Some(WireRouteOneof::Moved(WireMoved { pool: "pool-b".into(), route_generation: 7 })),
        );
        assert_eq!(decode_anomaly(&wire).moved_to(), Some(("pool-b", 7)));
        let bare = Error { route: None, ..wire };
        assert_eq!(decode_anomaly(&bare).kind, Kind::Fault(FaultKind::Internal));
    }

    #[test]
    fn stable_actor_and_configuration_drift_refusals_carry_their_native_codes() {
        for (code, wire_kind) in [
            (public::NO_STABLE_ACTOR.named("rtdb.auth/no-stable-actor"), ErrorKind::ForbiddenNoStableActor),
            (public::CONFIGURATION_DRIFT.named("rtdb.authz/configuration-drift"),
                ErrorKind::ForbiddenConfigurationDrift),
        ] {
            let wire = encode_anomaly(&Anomaly::from_code(code.clone(), "refused"));
            assert_eq!(wire.kind, wire_kind as i32, "{code}");
            assert_eq!(wire.feature, None, "{code} is carried by its kind, not by a feature tag");
            assert_eq!(wire.diagnostics.as_ref().unwrap().effect, WireEffect::NotApplied as i32, "{code}");
            let decoded = decode_anomaly(&wire);
            assert_eq!(decoded.code, code, "the decoded anomaly holds the native code");
            assert_eq!(decoded.retry(), rtdb_value::error::Retry::Never, "{code}");
            assert_ne!(decoded.kind, Kind::Unavailable(UnavailableKind::Unavailable), "{code} is not an unavailable grant root");
        }
    }

    #[test]
    fn a_generation_floor_conflict_keeps_its_error_kind() {
        let kind = public::GENERATION_BELOW_FLOOR.code();
        let wire = encode_anomaly(&Anomaly::from_code(kind.clone(), "The wrapping generation is below its floor"));
        assert_eq!(wire.kind, ErrorKind::ConflictGenerationBelowFloor as i32);
        assert_eq!(decode_anomaly(&wire).code, kind);
    }

    #[test]
    fn an_erased_refusal_carries_its_unit_and_is_malformed_without_it() {
        let wire = encode_anomaly(&Anomaly::erased(b"subject".to_vec()));
        assert_eq!(wire.kind, ErrorKind::ConflictErased as i32);
        assert_eq!(wire.erased_unit.as_deref(), Some(&b"subject"[..]));
        assert_eq!(encode_anomaly(&Anomaly::moved("pool-b", 7)).erased_unit, None, "only an Erased kind names a unit");
        let decoded = decode_anomaly(&wire);
        assert_eq!(decoded.erased_unit(), Some(&b"subject"[..]));
        assert_eq!(decoded.retry(), rtdb_value::error::Retry::Never);
        let bare = Error { erased_unit: None, ..wire };
        assert_eq!(decode_anomaly(&bare).kind, Kind::Fault(FaultKind::Internal));
    }

    #[test]
    fn every_decision_leaf_round_trips_on_its_own_error_kind() {
        let leaves = [
            (public::PROTOCOL_VIOLATION.code(), ErrorKind::IncorrectProtocolViolation),
            (public::TRANSACTION_CHARACTERISTICS_FIXED.code(), ErrorKind::IncorrectTransactionCharacteristicsFixed),
            (public::INPUT_OUT_OF_ORDER.code(), ErrorKind::IncorrectInputOutOfOrder),
            (public::INVALID_ENTITY_ID.code(), ErrorKind::IncorrectInvalidEntityId),
            (public::UNINDEXED_TX.code(), ErrorKind::IncorrectUnindexedTx),
            (public::INVALID_ARG_TEXT.code(), ErrorKind::IncorrectInvalidArgText),
            (public::INVALID_ARG_BINARY.code(), ErrorKind::IncorrectInvalidArgBinary),
            (public::UNKNOWN_BASIS.code(), ErrorKind::IncorrectUnknownBasis),
            (public::TABLE.code(), ErrorKind::NotFoundTable),
            (public::MISSING_OBJECT.code(), ErrorKind::NotFoundMissingObject),
            (public::ASSERT_FAILED.code(), ErrorKind::ConflictAssertFailed),
            (public::PREPARED_QUERY_OUT_OF_DATE.code(), ErrorKind::ConflictPreparedQueryOutOfDate),
            (public::KEY_CONFLICT.code(), ErrorKind::ConflictKeyConflict),
            (public::SUSPENDED.code(), ErrorKind::ConflictSuspended),
            (public::HEAD_MOVED.code(), ErrorKind::ConflictHeadMoved),
            (public::BASIS_AHEAD.code(), ErrorKind::BusyBasisAhead),
            (public::ERASURE_PENDING.code(), ErrorKind::BusyErasurePending),
            (public::READ_RESTARTS_EXHAUSTED.code(), ErrorKind::UnavailableReadRestartsExhausted),
            (public::CORRUPT_OBJECT.code(), ErrorKind::FaultCorruptObject),
            (public::GENERATION_ENDED.code(), ErrorKind::ConflictGenerationEnded),
            (public::GENERATION_BELOW_FLOOR.code(), ErrorKind::ConflictGenerationBelowFloor),
            (public::ERASURE_FENCED.code(), ErrorKind::BusyErasureFenced),
            (public::UNIT_ID_TOO_SHORT.code(), ErrorKind::IncorrectUnitIdTooShort),
            (public::INVALID_PREDICATE.code(), ErrorKind::IncorrectInvalidPredicate),
            (Kind::Incorrect(IncorrectKind::RowPageUnbounded).code(), ErrorKind::IncorrectRowPageUnbounded),
            (public::INVALID_READ_WITNESS.code(), ErrorKind::IncorrectInvalidReadWitness),
            (public::ERASED_AGGREGATE_FIELD.code(), ErrorKind::IncorrectErasedAggregateField),
            (public::PIN_CONFLICT.code(), ErrorKind::IncorrectPinConflict),
            (public::OUT_OF_WINDOW.code(), ErrorKind::IncorrectOutOfWindow),
            (public::STALE_WORK_BOUND_LOWERED.code(), ErrorKind::IncorrectStaleWorkBoundLowered),
            (public::FOUNDER_AUTHORITY_INTEGRITY.code(), ErrorKind::IncorrectFounderAuthorityIntegrity),
            (public::NOT_A_FOUNDER.code(), ErrorKind::IncorrectNotAFounder),
            (public::FOUNDER_UNDECLARED.code(), ErrorKind::NotFoundFounderUndeclared),
            (public::FENCE_REBUILD_UNKNOWN.code(), ErrorKind::NotFoundFenceRebuildUnknown),
            (Kind::NotFound(NotFoundKind::KeyExpired).code(), ErrorKind::NotFoundKeyExpired),
            (public::CUT_RETIRED.code(), ErrorKind::NotFoundCutRetired),
            (Kind::NotFound(NotFoundKind::NotRetained).code(), ErrorKind::NotFoundNotRetained),
            (public::CUT_UNSEALABLE.code(), ErrorKind::NotFoundCutUnsealable),
            (public::INCOMPLETE_HISTORY.code(), ErrorKind::NotFoundIncompleteHistory),
            (public::OUT_OF_SCOPE.code(), ErrorKind::ForbiddenOutOfScope),
            (public::FENCE_VALUE_CHANGED.code(), ErrorKind::ConflictFenceValueChanged),
            (public::FENCES_UNCONFIRMED.code(), ErrorKind::ConflictFencesUnconfirmed),
            (public::FENCES_UNENROLLED.code(), ErrorKind::BusyFencesUnenrolled),
            (Kind::Conflict(ConflictKind::IncarnationChanged).code(), ErrorKind::ConflictIncarnationChanged),
            (public::FENCE_LINEAGE_SUPERSEDED.code(), ErrorKind::ConflictFenceLineageSuperseded),
            (public::FENCE_REGISTERS_UNAVAILABLE.code(), ErrorKind::BusyFenceRegistersUnavailable),
            (public::FENCE_REGISTER_BEHIND.code(), ErrorKind::BusyFenceRegisterBehind),
            (public::FENCE_REGISTER_REBUILT.code(), ErrorKind::BusyFenceRegisterRebuilt),
            (public::SPAN_BUSY.code(), ErrorKind::BusySpan),
            (public::NO_BIRTH_POOL.code(), ErrorKind::BusyNoBirthPool),
            (public::FENCE_CENSUS_UNSETTLED.code(), ErrorKind::BusyFenceCensusUnsettled),
            (public::FENCE_ENROLLED_CELL_MOVE.code(), ErrorKind::ForbiddenFenceEnrolledCellMove),
            (public::IMMUTABLE_LINEAGE.code(), ErrorKind::ForbiddenImmutableLineage),
            (Kind::Conflict(ConflictKind::Fenced).code(), ErrorKind::ConflictFenced),
            (public::WRITER_EPOCH_STALE.code(), ErrorKind::ConflictWriterEpochStale),
            (public::QUARANTINED.code(), ErrorKind::ConflictQuarantined),
            (public::NAME_TAKEN.code(), ErrorKind::ConflictNameTaken),
            (public::FORK_RESERVATION_MISSING.code(), ErrorKind::ConflictForkReservationMissing),
            (public::FORK_ATTACH_SELECTED.code(), ErrorKind::ConflictForkAttachSelected),
            (public::FORK_DISCARD_SELECTED.code(), ErrorKind::ConflictForkDiscardSelected),
            (public::FORK_ID_SPENT.code(), ErrorKind::ConflictForkIdSpent),
            (public::BIRTH_ENDED_UNBORN.code(), ErrorKind::ConflictBirthEndedUnborn),
            (Kind::Conflict(ConflictKind::BirthPoolUncovered).code(), ErrorKind::ConflictBirthPoolUncovered),
            (public::RESTORE_GIVEN_UP.code(), ErrorKind::ConflictRestoreGivenUp),
            (public::KEY_LOST.code(), ErrorKind::FaultKeyLost),
            (public::REGRESSED.code(), ErrorKind::FaultRegressed),
            (Kind::Interrupted(InterruptedKind::Equivocated).code(), ErrorKind::InterruptedEquivocated),
            (Kind::Interrupted(InterruptedKind::Withdrawn).code(), ErrorKind::InterruptedWithdrawn),
            (Kind::Unavailable(UnavailableKind::KeyMissing).code(), ErrorKind::UnavailableKeyMissing),
            (public::OUTCOME_UNKNOWN.code(), ErrorKind::UnavailableOutcomeUnknown),
            (public::NOT_DISPOSED.code(), ErrorKind::IncorrectNotDisposed),
            (public::NOT_ENDED.code(), ErrorKind::IncorrectNotEnded),
            (public::NO_HEAD.code(), ErrorKind::NotFoundNoHead),
            (public::LEDGER_OVERTAKEN.code(), ErrorKind::ConflictLedgerOvertaken),
            (public::CLOCK_REFUSED.code(), ErrorKind::ConflictClockRefused),
            (public::SUCCESSOR_MOVED.code(), ErrorKind::ConflictSuccessorMoved),
            (public::LOSS_REFUTED.code(), ErrorKind::ConflictLossRefuted),
            (public::STANDING_STATE.code(), ErrorKind::ConflictStandingState),
            (public::EXPIRED.code(), ErrorKind::ConflictExpired),
            (public::ROW_ABSENT.code(), ErrorKind::ConflictRowAbsent),
            (public::RESERVED_COLUMN.code(), ErrorKind::IncorrectReservedColumn),
            (public::MEMBER_IPV4.code(), ErrorKind::IncorrectMemberIpv4),
            (Kind::Conflict(ConflictKind::RankedContinuationStale).code(), ErrorKind::ConflictRankedContinuationStale),
            (public::FUSION_IMAGE_CONFLICT.code(), ErrorKind::ConflictFusionImage),
            (public::DUPLICATE.code(), ErrorKind::ConflictDuplicate),
            (public::CAPACITY_EXCEEDED.code(), ErrorKind::ConflictCapacityExceeded),
            (public::PUBLICATION_WRONG_DATABASE.code(), ErrorKind::IncorrectPublicationWrongDatabase),
            (public::CLIENT_ADMISSION_TAG_INVALID.code(), ErrorKind::IncorrectClientAdmissionTagInvalid),
            (public::CLIENT_ADMISSION_TAG_TOO_LARGE.code(), ErrorKind::IncorrectClientAdmissionTagTooLarge),
            (public::RETRY_BIRTH_REBOUND.code(), ErrorKind::ConflictRetryBirthRebound),
            (Kind::Conflict(ConflictKind::RetryHistoryLost).code(), ErrorKind::ConflictRetryHistoryLost),
            (Kind::Conflict(ConflictKind::RetryAnotherPlace).code(), ErrorKind::ConflictRetryAnotherPlace),
            (public::NO_STABLE_ACTOR.code(), ErrorKind::ForbiddenNoStableActor),
            (public::CONFIGURATION_DRIFT.code(), ErrorKind::ForbiddenConfigurationDrift),
            (public::STAGING_EXHAUSTED.code(), ErrorKind::BusyStagingExhausted),
            (public::UNIT_ERASED_SINCE_DECISION.code(), ErrorKind::ConflictUnitErasedSinceDecision),
            (Kind::Conflict(ConflictKind::EraseRetired).code(), ErrorKind::ConflictEraseRetired),
            (public::ERASURE_BEHIND.code(), ErrorKind::BusyErasureBehind),
            (public::ERASE_STAGING_HELD.code(), ErrorKind::BusyEraseStagingHeld),
            (public::POOL_NOT_EMPTY.code(), ErrorKind::ConflictPoolNotEmpty),
            (public::POOL_CLOSED.code(), ErrorKind::ConflictPoolClosed),
            (public::GRANT_ROOT_ROTATION_STALE.code(), ErrorKind::ConflictGrantRootRotationStale),
            (public::FLUSH_PRESSURE.code(), ErrorKind::BusyFlushPressure),
            (public::LOG_FULL.code(), ErrorKind::BusyLogFull),
            (public::NEED_READS.code(), ErrorKind::BusyNeedReads),
            (public::UNCERTIFIED_COVERAGE.code(), ErrorKind::BusyUncertifiedCoverage),
            (public::PARK_UNSETTLED.code(), ErrorKind::BusyParkUnsettled),
            (public::LOG_UNAVAILABLE.code(), ErrorKind::UnavailableLogUnavailable),
            (public::SEGMENT_EXPIRED.code(), ErrorKind::UnavailableSegmentExpired),
            (Kind::Unavailable(UnavailableKind::ReplicationDiffers).code(), ErrorKind::UnavailableReplicationDiffers),
            (public::PLAIN_COMMITMENT.code(), ErrorKind::FaultPlainCommitment),
            (public::NON_ERASE_RECORD.code(), ErrorKind::FaultNonEraseRecord),
            (public::DISPOSED_MARK_LOST.code(), ErrorKind::FaultDisposedMarkLost),
            (public::ERASURE_INCIDENT.code(), ErrorKind::FaultErasureIncident),
            (Kind::Fault(FaultKind::UnrecordableDecision).code(), ErrorKind::FaultUnrecordableDecision),
            (public::SHARD_LATE.code(), ErrorKind::ConflictShardLate),
            (public::HOLD_GATED.code(), ErrorKind::ConflictHoldGated),
            (public::FENCE_REBUILD_CONFLICT.code(), ErrorKind::ConflictFenceRebuildConflict),
            (public::GLOBAL_CHANGED.code(), ErrorKind::ConflictGlobalChanged),
            (public::NOT_OWNER.code(), ErrorKind::ForbiddenNotOwner),
            (public::ID_TAKEN.code(), ErrorKind::ForbiddenIdTaken),
            (public::GRANT_ROOT_ROTATION_NOT_AUTHORIZED.code(), ErrorKind::ForbiddenGrantRootRotationNotAuthorized),
            (public::PROTECTED_ROW_UNREADABLE.code(), ErrorKind::ForbiddenProtectedRowUnreadable),
            (public::CONSTRAINT_ABOVE_WRITER.code(), ErrorKind::ForbiddenConstraintAboveWriter),
            (Kind::Incorrect(IncorrectKind::LimitExceeded(NativeLimit::RowDeadlines)).code(), ErrorKind::IncorrectLimitExceeded),
            (Kind::Incorrect(IncorrectKind::LimitExceeded(NativeLimit::SeriesBytes)).code(), ErrorKind::IncorrectLimitExceeded),
            (Kind::Incorrect(IncorrectKind::LimitExceeded(NativeLimit::PinRead)).code(), ErrorKind::IncorrectLimitExceeded),
            (Kind::Incorrect(IncorrectKind::LimitExceeded(NativeLimit::PinDurable)).code(), ErrorKind::IncorrectLimitExceeded),
            (Kind::Incorrect(IncorrectKind::LimitExceeded(NativeLimit::PinSystem)).code(), ErrorKind::IncorrectLimitExceeded),
            (Kind::Incorrect(IncorrectKind::LimitExceeded(NativeLimit::PinAccount)).code(), ErrorKind::IncorrectLimitExceeded),
            (Kind::Unsupported(UnsupportedKind::Unsupported).code(), ErrorKind::Unsupported),
            (public::RESERVATION_DISABLED.code(), ErrorKind::UnsupportedReservationDisabled),
            (Kind::Unsupported(UnsupportedKind::BehindSchema).code(), ErrorKind::UnsupportedBehindSchema),
        ];
        let mut seen = std::collections::BTreeSet::new();
        for (kind, wire) in leaves {
            assert_eq!(encode_anomaly(&Anomaly::from_code(kind.clone(), "leaf")).kind, wire as i32, "{kind:?}");
            assert!(seen.insert(wire as i32) || wire == ErrorKind::IncorrectLimitExceeded, "{wire:?} names one leaf");
            let decoded = decode_error_bytes(&encode_error_bytes(&Anomaly::from_code(Code { name: "rtdb.test/leaf", ..kind.clone() }, "leaf"))).unwrap();
            assert_eq!(decoded.code, kind);
            assert_eq!(decoded.limit(), kind.kind.limit());
        }
    }

    #[test]
    fn reservation_stock_preserves_count_and_lease_time_and_requires_a_known_stock() {
        for stock in [ReservationStock::Count, ReservationStock::LeaseTime] {
            let kind = Kind::Conflict(ConflictKind::ReservationStockExhausted(ReservationStockExhaustion { stock }));
            let wire = encode_anomaly(&Anomaly::from_code(kind.code(), "Reservation stock exhausted"));
            assert_eq!(wire.kind, i32::from(ErrorKind::ConflictReservationStockExhausted));
            assert_eq!(decode_anomaly(&wire).kind, kind);
            assert_eq!(decode_anomaly(&Error { reservation_stock_exhausted: None, ..wire }).kind, Kind::Fault(FaultKind::Internal));
        }
    }

    #[test]
    fn an_overload_without_a_known_dimension_decodes_as_plain_busy() {
        let mut wire = encode_anomaly(&Anomaly::overloaded(Overload::Erase, "erase queue full"));
        assert_eq!(wire.overload, Some(OverloadDimension::Erase as i32));
        wire.overload = None;
        assert_eq!(decode_anomaly(&wire).kind, Kind::Busy(BusyKind::Busy));
    }
}
