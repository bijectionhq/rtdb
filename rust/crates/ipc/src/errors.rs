//! The codes this crate raises, each bound to its kind at declaration.

#[path = "errors_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod errors_step;

use rtdb_value::error::{Anomaly, Code, FaultKind, IncorrectKind, Kind, UnsupportedKind};

/// What a failed read of a file says. Bytes that end too early are a matter of the file, which `short` states. A failure of
/// the store or of the disk keeps its own kind, because the next read may succeed.
pub fn unread(error: std::io::Error, short: impl FnOnce(std::io::Error) -> Anomaly) -> Anomaly {
    let ended_early = error.kind() == std::io::ErrorKind::UnexpectedEof;
    match errors_step::read_failure(error.downcast::<Anomaly>(), ended_early) {
        Ok(anomaly) => anomaly,
        Err((errors_step::FailedRead::Short, error)) => short(error),
        Err((errors_step::FailedRead::Unseen, error)) => Anomaly::from_code(READ_FAILED, error.to_string()),
    }
}

/// A batch to send has a null where its schema declares none.
pub const NULL_IN_REQUIRED_COLUMN: Code = Code::new("rtdb.format/null-in-required-column", Kind::Fault(FaultKind::Internal));
/// A local read of a stored file or of its scratch copy failed, and its bytes were not seen.
pub const READ_FAILED: Code = Code::new("rtdb.format/read-failed", Kind::Fault(FaultKind::Internal));
pub const ARROW_SCHEMA: Code = Code::new(
    "rtdb.format/arrow-schema",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const DECIMAL_METADATA: Code = Code::new(
    "rtdb.format/decimal-metadata",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const PATCHED_PAGE_OUTGROWN: Code = Code::new(
    "rtdb.format/patched-page-outgrown",
    Kind::Fault(FaultKind::Internal),
);
pub const BYTE_RESERVATION: Code = Code::new(
    "rtdb.tx/byte-reservation",
    Kind::Fault(FaultKind::Internal),
);
