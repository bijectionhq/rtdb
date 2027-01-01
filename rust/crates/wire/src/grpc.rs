//! Shared gRPC request metadata and the typed RTDB error carried in status metadata.

use std::fmt::Write as _;

use bytes::Bytes;
use rtdb_value::error::public;
use prost::Message;
use rtdb_value::error::{Anomaly, Kind};
use tonic::{Code, Status, metadata::MetadataValue};

use crate::{error::v1::Error, error_codec, plain::Code as PlainCode};

pub mod database;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod header_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod timeout_step;

/// The scheduling lane requested for one RPC.
pub const TRAFFIC_LANE_HEADER: &str = "x-rtdb-traffic-lane";
/// Database name requested by a Flight SQL session.
pub const DATABASE_HEADER: &str = "x-rtdb-database";
/// Wire header carrying a gRPC call deadline (`<digits><unit>`).
pub const TIMEOUT_HEADER: &str = "grpc-timeout";

/// Returns the first unknown RTDB name so the service can report its own typed refusal.
pub fn refuse_unknown_rtdb_headers<'a>(
    metadata: &'a tonic::metadata::MetadataMap, known: &[&str],
) -> Result<(), &'a str> {
    for key in metadata.keys() {
        let name = match key {
            tonic::metadata::KeyRef::Ascii(key) => key.as_str(),
            tonic::metadata::KeyRef::Binary(key) => key.as_str(),
        };
        if header_step::refuses_header(header_step::has_rtdb_prefix(name.as_bytes()), known.contains(&name)) {
            return Err(name);
        }
    }
    Ok(())
}

/// Formats `timeout` as a gRPC HTTP/2 `grpc-timeout` value (up to 8 decimal digits plus unit).
pub fn encode_timeout(timeout: std::time::Duration) -> String {
    let (count, unit) = timeout_step::timeout_parts(timeout.as_secs(), timeout.subsec_nanos());
    // A full allocation can become Bytes without allocating a separate capacity record.
    let mut encoded = String::with_capacity(count.checked_ilog10().unwrap_or(0) as usize + 2);
    let _ = write!(encoded, "{count}{}", timeout_step::unit_letter(unit));
    encoded
}

/// Attaches `grpc-timeout` metadata formatted from `timeout` to `request`.
pub fn set_timeout<T>(request: &mut tonic::Request<T>, timeout: std::time::Duration) {
    if let Ok(value) = tonic::metadata::AsciiMetadataValue::try_from(Bytes::from(encode_timeout(timeout))) {
        request.metadata_mut().insert(TIMEOUT_HEADER, value);
    }
}

impl From<PlainCode> for Code {
    fn from(code: PlainCode) -> Self {
        Self::from_i32(code.number_step())
    }
}

pub fn grpc_code(kind: &Kind, detail: Option<public::Detail>) -> Code {
    PlainCode::from_i32(error_codec::table::grpc_code_number(kind, detail)).into()
}

/// The anomaly of a status that carries no RTDB error: its kind is all that its code says.
pub fn foreign_anomaly(status: &Status) -> Anomaly {
    Anomaly::from_code(error_codec::foreign_kind(i32::from(status.code())).code(), status.message())
}

pub fn as_status(kind: &Kind, detail: Error) -> Status {
    let status = Status::new(grpc_code(kind, None), &detail.message);
    with_error_detail(status, detail)
}

pub fn with_error_detail(mut status: Status, detail: Error) -> Status {
    status.metadata_mut().insert_bin(
        crate::error_codec::ERROR_HEADER,
        MetadataValue::from_bytes(&detail.encode_to_vec()),
    );
    status
}

/// A locally refused request that never reached the server.
pub fn invalid_request_status(message: impl Into<String>) -> Status {
    anomaly(Anomaly::from_code(Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(), message.into()))
}

pub fn anomaly(native: Anomaly) -> Status {
    anomaly_with_details(native, Bytes::new())
}

/// The status of `error` that also carries `details`, the encoded refusal of the protocol that answers it.
pub fn anomaly_with_details(error: Anomaly, details: Bytes) -> Status {
    let code = grpc_code(&error.kind, error.code.detail);
    let detail = detail(error);
    with_error_detail(Status::with_details(code, &detail.message, details), detail)
}

/// Decodes the typed `Anomaly` from `rtdb-error-bin` on a gRPC `Status`, if present.
pub fn decode_status_anomaly(status: &Status) -> Option<Anomaly> {
    status
        .metadata()
        .get_bin(crate::error_codec::ERROR_HEADER)
        .and_then(|value| value.to_bytes().ok())
        .and_then(|bytes| error_codec::decode_error_bytes(&bytes).ok())
}

pub fn detail(native: Anomaly) -> Error {
    error_codec::encode_owned(native)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use rtdb_value::error::{BusyKind, Code as ErrorCode, ConflictKind, InterruptedKind};
    use crate::error::v1::OutcomeEffect as WireEffect;

    #[test]
    fn a_refusal_keeps_one_typed_header_and_the_supplied_protocol_payload() {
        let native = Anomaly::capacity_exceeded().with_prior_use_unknown();
        let message = native.message.as_ref().unwrap().as_ptr();
        let expected = error_codec::encode_anomaly(&native);
        let sent = detail(native);
        assert_eq!(sent.message.as_ptr(), message);
        assert_eq!(sent, expected);

        let mut native = Anomaly::capacity_exceeded().with_prior_use_unknown();
        native.message = None;
        let encoded = error_codec::encode_anomaly(&native);
        let payload = Bytes::from(vec![9; 100]);
        let address = payload.as_ptr();
        let status = anomaly_with_details(native, payload);
        assert_eq!(status.details().as_ptr(), address);
        assert_eq!(status.message(), encoded.message.as_str());
        assert_eq!(status.metadata().get_all_bin(error_codec::ERROR_HEADER).iter().count(), 1);
        assert_eq!(decode_status_anomaly(&status), Some(error_codec::decode_anomaly(&encoded)));
    }

    #[test]
    fn reserved_namespace_requires_the_complete_prefix() {
        let mut metadata = tonic::metadata::MetadataMap::new();
        metadata.insert("x-rtdb", "short".parse().unwrap());
        metadata.insert("x-rtdbx", "other".parse().unwrap());
        assert_eq!(refuse_unknown_rtdb_headers(&metadata, &[]), Ok(()));
        metadata.insert("x-rtdb-", "bare".parse().unwrap());
        assert_eq!(refuse_unknown_rtdb_headers(&metadata, &[]), Err("x-rtdb-"));
    }

    #[test]
    fn reserved_headers_are_checked_by_name_for_both_encodings() {
        assert_eq!(TRAFFIC_LANE_HEADER, "x-rtdb-traffic-lane");
        let mut metadata = tonic::metadata::MetadataMap::new();
        metadata.insert("authorization", "token".parse().unwrap());
        metadata.insert_bin("trace-bin", MetadataValue::from_bytes(b"trace"));
        metadata.insert(TRAFFIC_LANE_HEADER, "bulk".parse().unwrap());
        assert_eq!(refuse_unknown_rtdb_headers(&metadata, &[]), Err(TRAFFIC_LANE_HEADER));
        assert_eq!(refuse_unknown_rtdb_headers(&metadata, &[TRAFFIC_LANE_HEADER]), Ok(()));
        metadata.insert_bin("x-rtdb-test-bin", MetadataValue::from_bytes(b"value"));
        assert_eq!(refuse_unknown_rtdb_headers(&metadata, &[TRAFFIC_LANE_HEADER]), Err("x-rtdb-test-bin"));
        assert_eq!(refuse_unknown_rtdb_headers(&metadata, &[TRAFFIC_LANE_HEADER, "x-rtdb-test-bin"]), Ok(()));
    }

    #[test]
    fn shared_status_codes_agree_with_tonic() {
        for number in (-1..=17).chain([i32::MIN, i32::MAX]) {
            assert_eq!(Code::from(PlainCode::from_i32(number)), Code::from_i32(number), "{number}");
        }
    }

    #[test]
    fn keyed_stale_order_keeps_its_indeterminate_effect_through_native_grpc() {
        use rtdb_value::error::{OutcomeEffect, Retry};

        let cut_read = Anomaly::cut_undone([4; 16], 12, 8, Some(40));
        let read_error = decode_status_anomaly(&anomaly(cut_read.clone())).unwrap();
        assert_eq!(read_error.effect(), OutcomeEffect::NotApplied);

        for tag in [None, Some(0), Some(-1), Some(i32::MAX)] {
            let mut wire = detail(cut_read.clone());
            match tag {
                None => wire.diagnostics = None,
                Some(number) => wire.diagnostics.as_mut().unwrap().effect = number,
            }
            let replaced = with_error_detail(anomaly(cut_read.clone()), wire);
            assert_eq!(replaced.metadata().get_all_bin(error_codec::ERROR_HEADER).iter().count(), 1);
            let first = decode_status_anomaly(&replaced).unwrap();
            assert_eq!(first.effect(), OutcomeEffect::MayHaveApplied);
            let forwarded = decode_status_anomaly(&anomaly(first)).unwrap();
            assert_eq!(forwarded.kind, cut_read.kind);
            assert_eq!(forwarded.effect(), OutcomeEffect::MayHaveApplied);
            assert_eq!(forwarded.retry(), Retry::ResolveFirst);
        }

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
            (Kind::Busy(BusyKind::Busy).code(), "rtdb.shard/merge-folding"),
            (Kind::Busy(BusyKind::Busy).code(), "rtdb.shard/floor-untaken"),
            (Kind::Busy(BusyKind::ResourceExhausted).code(), "rtdb/memory-budget-exceeded"),
            (public::STAGING_EXHAUSTED.code(), "rtdb/staging-exhausted"),
            (public::BASIS_AHEAD.code(), "rtdb/basis-ahead"),
            (public::ERASURE_PENDING.code(), "rtdb/erasure-pending"),
            (public::ERASURE_BEHIND.code(), "rtdb/erasure-behind"),
            (public::ERASE_STAGING_HELD.code(), "rtdb.erasure/erase-staging-held"),
            (public::FLUSH_PRESSURE.code(), "rtdb/flush-pressure"),
            (public::LOG_FULL.code(), "rtdb/log-full"),
            (public::NEED_READS.code(), "rtdb/need-reads"),
            (public::UNCERTIFIED_COVERAGE.code(), "rtdb/uncertified-coverage"),
            (public::PARK_UNSETTLED.code(), "rtdb/park-unsettled"),
            (public::SPAN_BUSY.code(), "rtdb/span-busy"),
            (public::NO_BIRTH_POOL.code(), "rtdb.multi/no-birth-pool"),
        ] {
            let kind = leaf;
            let status = anomaly(Anomaly::from_code(ErrorCode { name: producer_code, ..kind.clone() }, "busy"));
            let decoded = decode_status_anomaly(&status).unwrap();
            assert_eq!(decoded.code, kind, "{producer_code}");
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
                .get_bin(crate::error_codec::ERROR_HEADER)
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

    #[test]
    fn timeout_headers_use_the_whole_allocation_for_every_digit_count() {
        let mut request = tonic::Request::new(());
        for nanos in [0, 9, 10, 999, 1000, 99_999, 100_000, 9_999_999, 99_999_999, 100_000_000, u64::MAX] {
            let timeout = Duration::from_nanos(nanos);
            let encoded = encode_timeout(timeout);
            assert_eq!(encoded.capacity(), encoded.len());
            set_timeout(&mut request, timeout);
            let headers = request.metadata().get_all(TIMEOUT_HEADER);
            assert_eq!(headers.iter().count(), 1);
            assert_eq!(headers.iter().next().unwrap().as_encoded_bytes(), encoded.as_bytes());
        }
    }

    #[test]
    fn grpc_timeout_encodes_every_magnitude_within_eight_digits() {
        assert_eq!(encode_timeout(Duration::ZERO), "0n");
        assert_eq!(encode_timeout(Duration::from_nanos(42)), "42n");
        assert_eq!(encode_timeout(Duration::from_millis(50)), "50000000n");
        assert_eq!(encode_timeout(Duration::from_millis(250)), "250000u");
        assert_eq!(encode_timeout(Duration::from_secs(30)), "30000000u");
        assert_eq!(encode_timeout(Duration::from_secs(120)), "120000m");
        assert_eq!(encode_timeout(Duration::from_secs(200_000)), "200000S");
        assert_eq!(encode_timeout(Duration::from_secs(200_000_000)), "3333333M");
        assert_eq!(encode_timeout(Duration::MAX), "99999999H");

        assert_eq!(encode_timeout(Duration::from_nanos(99_999_999)), "99999999n");
        assert_eq!(encode_timeout(Duration::from_nanos(100_000_999)), "100000u");
        assert_eq!(encode_timeout(Duration::from_secs(99_999_999 * 3_600 + 3_599)), "99999999H");

        let mut request = tonic::Request::new(());
        set_timeout(&mut request, Duration::from_secs(5));
        assert_eq!(request.metadata().get(TIMEOUT_HEADER).unwrap().to_str().unwrap(), "5000000u");
    }
}
