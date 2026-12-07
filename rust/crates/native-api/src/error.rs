use prost::Message;
use rtdb_tx::transaction_api::{LATE_DURABILITY, REQUIREMENT_FAILED};
use rtdb_value::error::{Anomaly, AnomalyCategory as Native};
use tonic::{Code, Status, metadata::MetadataValue};

use crate::v1::{AnomalyCategory as Category, Error};

pub fn incorrect(message: &str) -> Status {
    error(
        Category::Incorrect,
        "rtdb/invalid-request",
        message,
        None,
        None,
    )
}
pub fn unsupported(feature: &str) -> Status {
    error(
        Category::Unsupported,
        "rtdb/unsupported",
        "Feature is unavailable",
        Some(feature),
        None,
    )
}
pub fn not_found(code: &str, message: &str) -> Status {
    error(Category::NotFound, code, message, None, None)
}
pub fn unavailable(message: &str) -> Status {
    error(
        Category::Unavailable,
        "rtdb/unavailable",
        message,
        None,
        None,
    )
}

fn error(
    category: Category,
    code: &str,
    message: &str,
    feature: Option<&str>,
    retry_after_millis: Option<u64>,
) -> Status {
    as_status(Error {
        category: category as i32,
        code: code.into(),
        message: message.into(),
        feature: feature.map(str::to_owned),
        retry_after_millis,
    })
}

fn as_status(detail: Error) -> Status {
    let grpc = match detail.category() {
        Category::Incorrect => Code::InvalidArgument,
        Category::Unsupported => Code::Unimplemented,
        Category::NotFound => Code::NotFound,
        Category::Forbidden => Code::PermissionDenied,
        Category::Conflict => Code::Aborted,
        Category::Busy => Code::ResourceExhausted,
        Category::Unavailable => Code::Unavailable,
        Category::Interrupted => Code::Cancelled,
        Category::Fault | Category::Unspecified => Code::Internal,
    };
    let status = Status::new(grpc, &detail.message);
    with_error_detail(status, detail)
}

fn with_error_detail(mut status: Status, detail: Error) -> Status {
    status.metadata_mut().insert_bin(
        "rtdb-error-bin",
        MetadataValue::from_bytes(&detail.encode_to_vec()),
    );
    status
}

fn code(category: Category) -> &'static str {
    match category {
        Category::Incorrect => "rtdb/invalid-request",
        Category::Unsupported => "rtdb/unsupported",
        Category::NotFound => "rtdb/not-found",
        Category::Forbidden => "rtdb/forbidden",
        Category::Conflict => "rtdb/conflict",
        Category::Busy => "rtdb/busy",
        Category::Unavailable => "rtdb/unavailable",
        Category::Interrupted => "rtdb/interrupted",
        Category::Fault | Category::Unspecified => "rtdb/fault",
    }
}

pub fn funding_kernel_unavailable() -> Status {
    anomaly(rtdb_tx::transaction_api::funding_kernel_unavailable())
}

pub fn anomaly(native: Anomaly) -> Status {
    as_status(detail(native))
}

/// Whether `status` carries a file gone from under a read, which restarts the read on the newest root.
pub fn restarts_read(status: &Status, restarts_code: impl FnOnce(&str) -> bool) -> bool {
    status.metadata().get_bin("rtdb-error-bin")
        .and_then(|value| value.to_bytes().ok())
        .and_then(|bytes| Error::decode(bytes).ok())
        .is_some_and(|error| restarts_code(&error.code))
}

pub fn purge_floor(native: Anomaly) -> Status {
    let stable = (native.code.starts_with("rtdb.store/purge-")
        || matches!(native.code.as_str(), "rtdb.store/outside-grant" | "rtdb.store/stale-writer" | "rtdb/no-writer"
            | "rtdb/basis-ahead" | "rtdb/unknown-basis" | "rtdb/foreign-basis"))
        .then(|| native.code.clone());
    let mut error = detail(native);
    if let Some(code) = stable { error.code = code; }
    as_status(error)
}

pub fn timed_append(native: Anomaly) -> Status {
    let stable = (native.code == "rtdb/no-writer").then(|| native.code.clone());
    let mut error = detail(native);
    if let Some(code) = stable { error.code = code; }
    as_status(error)
}

pub fn follower(native: Anomaly) -> Status {
    let stable = matches!(native.code.as_str(), "rtdb/basis-ahead" | "rtdb/foreign-basis" | "rtdb/unknown-basis"
        | "rtdb/cursor-expired" | "rtdb/follower-assignment" | "rtdb/follower-unavailable" | "rtdb/follower-progress-unavailable"
        | rtdb_value::error::CUT_UNDONE)
        .then(|| native.code.clone());
    let mut error = detail(native);
    if let Some(code) = stable { error.code = code; }
    as_status(error)
}

pub fn detail(native: Anomaly) -> Error {
    let category = match native.category {
        _ if matches!(
            native.code.as_str(),
            "rtdb/erased-under-view" | "xtdb/unknown-db"
        ) =>
        {
            Category::NotFound
        }
        Native::Incorrect => Category::Incorrect,
        Native::Unsupported => Category::Unsupported,
        Native::NotFound => Category::NotFound,
        Native::Forbidden => Category::Forbidden,
        Native::Conflict => Category::Conflict,
        Native::Busy => Category::Busy,
        Native::Unavailable => Category::Unavailable,
        Native::Interrupted => Category::Interrupted,
        Native::Fault => Category::Fault,
    };
    let stable = match native.code.as_str() {
        "rtdb/erased-under-view" | "rtdb/unit-unreadable" | "rtdb/history-window" | "rtdb/cursor-expired" | "rtdb/page-token-expired" | "rtdb/unknown-branch"
        | "rtdb.store/hold-deadline" | "rtdb.store/hold-quota" | "rtdb.store/hold-unavailable"
        | "rtdb.store/hold-unsupported"
        | "rtdb.store/derivation-work-bound"
        | "rtdb.store/derivative-building"
        | "rtdb.store/stale-writer"
        | "rtdb/no-writer" | "rtdb.store/writer-prefix-unsettled" | "rtdb/erasure-pending" | "rtdb/erased-since-basis" | "rtdb/transaction-pending"
        | "rtdb.store/timed-append-ordered" | "rtdb.store/timed-append-protocol" | "rtdb.store/timed-append-disconnected"
        | "rtdb.store/timed-append-shape" | "rtdb.store/timed-append-refused"
        | "rtdb/timed-store-unavailable" | "rtdb/timed-store-authorization" | "rtdb/cell-limits-unset"
        | "rtdb/default-serving-classic-history" | "rtdb/idempotency-key" | "rtdb/key-reclamation"
        | "rtdb/window-expired" | "rtdb/timed-transaction-refused"
        | "rtdb/funded-appointment" | "rtdb/funding-kernel-unavailable"
        | "rtdb/already-present" | "rtdb/count-constraint" | "rtdb/grouped-count-constraint"
        | "rtdb.storage/missing-object" | "rtdb/read-restarts-exhausted" | "rtdb/root-collected"
        | rtdb_value::error::CUT_UNDONE
        | REQUIREMENT_FAILED | LATE_DURABILITY => {
            native.code.as_str()
        }
        _ => code(category),
    };
    let retry = (category == Category::Busy).then(|| {
        native
            .context
            .get("retry-after-millis")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(100)
    });
    let message = native.message.as_deref().unwrap_or(stable);
    Error {
        category: category as i32,
        code: stable.to_owned(),
        message: message.to_owned(),
        feature: native
            .context
            .get("feature")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned),
        retry_after_millis: retry,
    }
}

#[derive(serde::Deserialize)]
struct FlightAnomaly {
    category: Native,
    code: Option<String>,
    message: Option<String>,
    #[serde(default)]
    data: std::collections::BTreeMap<String, serde_json::Value>,
}

pub fn map_read_status(status: Status) -> Status {
    if status.code() != Code::Unauthenticated {
        return map_status(status);
    }
    if status.metadata().get_bin("rtdb-error-bin").is_some() {
        return status;
    }
    let detail = Error {
        category: Category::Forbidden as i32,
        code: code(Category::Forbidden).into(),
        message: status.message().into(),
        feature: None,
        retry_after_millis: None,
    };
    with_error_detail(status, detail)
}

pub fn map_status(status: Status) -> Status {
    if status.metadata().get_bin("rtdb-error-bin").is_some() {
        return status;
    }
    if let Some(bytes) = status.metadata().get_bin("xtdb-anomaly-bin")
        && let Ok(bytes) = bytes.to_bytes()
        && let Ok(native) = serde_json::from_slice::<FlightAnomaly>(&bytes)
    {
        let mut decoded = Anomaly::new_nullable(native.category, native.code.unwrap_or_default(), native.message);
        decoded.context = native.data;
        decoded.kind = rtdb_value::error::AnomalyKind::from_wire_code(&decoded.code);
        return anomaly(decoded);
    }
    let category = match status.code() {
        Code::InvalidArgument | Code::OutOfRange => Category::Incorrect,
        Code::Unimplemented => Category::Unsupported,
        Code::NotFound => Category::NotFound,
        Code::Unauthenticated | Code::PermissionDenied => Category::Forbidden,
        Code::Aborted | Code::AlreadyExists => Category::Conflict,
        Code::ResourceExhausted => Category::Busy,
        Code::Unavailable | Code::DeadlineExceeded => Category::Unavailable,
        Code::Cancelled => Category::Interrupted,
        _ => Category::Fault,
    };
    let mut mapped = error(
        category,
        code(category),
        status.message(),
        None,
        (category == Category::Busy).then_some(100),
    );
    for key in ["set-cookie", "authorization"] {
        if let Some(value) = status.metadata().get(key) {
            mapped.metadata_mut().insert(key, value.clone());
        }
    }
    mapped
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writer_refusal_codes_survive_native_flight() {
        for (native, code, grpc) in [
            (Native::Unavailable, "rtdb/no-writer", Code::Unavailable),
            (Native::Busy, "rtdb.store/writer-prefix-unsettled", Code::ResourceExhausted),
            (Native::Busy, "rtdb.store/derivation-work-bound", Code::ResourceExhausted),
            (Native::Busy, "rtdb/erasure-pending", Code::ResourceExhausted),
            (Native::Busy, "rtdb/erased-since-basis", Code::ResourceExhausted),
            (Native::Busy, "rtdb/transaction-pending", Code::ResourceExhausted),
        ] {
            let status = map_status(anomaly(Anomaly::new(native, code, "Writer unavailable")));
            let bytes = status.metadata().get_bin("rtdb-error-bin").unwrap().to_bytes().unwrap();
            assert_eq!(status.code(), grpc);
            assert_eq!(Error::decode(bytes).unwrap().code, code);
        }
    }

    #[test]
    fn historical_read_refusals_keep_their_codes_through_native_flight() {
        for (native, code, category, grpc) in [
            (Native::Fault, "rtdb/unit-unreadable", Category::Fault, Code::Internal),
            (Native::Incorrect, "rtdb/history-window", Category::Incorrect, Code::InvalidArgument),
            (Native::Incorrect, "rtdb/page-token-expired", Category::Incorrect, Code::InvalidArgument),
        ] {
            let status = map_status(crate::flight::error::status(Anomaly::new(native, code, "Historical read refused")));
            let bytes = status.metadata().get_bin("rtdb-error-bin").unwrap().to_bytes().unwrap();
            let detail = Error::decode(bytes).unwrap();
            assert_eq!(status.code(), grpc);
            assert_eq!(detail.code, code);
            assert_eq!(detail.category, category as i32);
        }
    }

    #[test]
    fn a_pending_erasure_carries_a_retry_delay_and_a_destroyed_unit_none() {
        let pending = detail(Anomaly::new(Native::Busy, "rtdb/erasure-pending", "Rewrite pending"));
        assert_eq!((pending.code.as_str(), pending.retry_after_millis), ("rtdb/erasure-pending", Some(100)));
        let unreadable = detail(Anomaly::new(Native::Fault, "rtdb/unit-unreadable", "Key lost"));
        assert_eq!((unreadable.code.as_str(), unreadable.retry_after_millis), ("rtdb/unit-unreadable", None));
        assert_eq!(map_status(crate::flight::error::status(Anomaly::new(Native::Fault, "rtdb/unit-unreadable", "Key lost"))).code(),
            Code::Internal);
    }

    #[test]
    fn a_late_durability_refusal_keeps_its_code_in_a_receipt() {
        let refusal = Anomaly::new(Native::Conflict, LATE_DURABILITY, "Durable too late");
        let detail = detail(refusal);
        assert_eq!(detail.code, LATE_DURABILITY);
        assert_eq!(detail.category, Category::Conflict as i32);
    }

    #[test]
    fn timed_append_preserves_derivation_work_bound_code() {
        let refusal = Anomaly::new(Native::Busy, "rtdb.store/derivation-work-bound", "Derivation work exceeded its bound");
        let status = map_status(timed_append(refusal));
        let bytes = status.metadata().get_bin("rtdb-error-bin").unwrap().to_bytes().unwrap();
        assert_eq!(status.code(), Code::ResourceExhausted);
        assert_eq!(Error::decode(bytes).unwrap().code, "rtdb.store/derivation-work-bound");
    }
}
