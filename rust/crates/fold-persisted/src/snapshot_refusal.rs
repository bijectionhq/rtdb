//! How a register snapshot that does not hold what its schema asks for is refused.

use rtdb_storage_encoding::record_reader::RecordReader;
use rtdb_value::error::Anomaly;

pub(crate) const SNAPSHOT: RecordReader = RecordReader::new(crate::errors::FOLD_INVALID_SNAPSHOT, "A register snapshot");

pub(super) fn malformed(error: prost::DecodeError) -> Anomaly { invalid(error.to_string()) }

/// Bytes that are not the message of the section that names them.
pub(super) fn unread(error: rtdb_storage_encoding::proto_field::FieldError) -> Anomaly { invalid(format!("A section does not decode: {error}")) }

pub(super) fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::FOLD_INVALID_SNAPSHOT, message)
}
