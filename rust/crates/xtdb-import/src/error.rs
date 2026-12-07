use std::fmt;

use rtdb_value::value::Value;
use rtdb_xtdb_wire::TransitRefusal;

/// Typed refusal produced when decoding an XTDB pgwire page or source cell.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ImportRefusal {
    /// Source cell carried a JVM-only or unknown Transit value rejected by [`rtdb_xtdb_wire::TransitCodec`].
    UnsupportedTransit(TransitRefusal),
    /// Malformed or truncated pgwire message frame.
    MalformedPgwireFrame(String),
    /// Source query did not include a required system/valid temporal column or `_id`.
    MissingRequiredColumn(&'static str),
    /// Row cell count disagreed with the `RowDescription` header.
    ColumnCountMismatch { expected: usize, actual: usize },
    /// Required `_id` cell was SQL NULL.
    NullEntityId,
    /// Required `_system_from` or `_valid_from` timestamp was SQL NULL or unparseable.
    InvalidTimestamp { column: &'static str, detail: String },
    /// Invalid source table identifier.
    InvalidTableName(String),
    /// Scalar text cell could not be parsed for its declared PostgreSQL OID.
    InvalidScalarCell { column: String, oid: u32, detail: String },
}

impl fmt::Display for ImportRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedTransit(refusal) => write!(f, "unsupported XTDB Transit value: {refusal}"),
            Self::MalformedPgwireFrame(detail) => write!(f, "malformed pgwire frame: {detail}"),
            Self::MissingRequiredColumn(col) => write!(f, "source page missing required column '{col}'"),
            Self::ColumnCountMismatch { expected, actual } => {
                write!(f, "pgwire DataRow has {actual} columns, expected {expected}")
            }
            Self::NullEntityId => f.write_str("source row has NULL _id"),
            Self::InvalidTimestamp { column, detail } => {
                write!(f, "invalid timestamp in column '{column}': {detail}")
            }
            Self::InvalidTableName(name) => write!(f, "invalid source table name '{name}'"),
            Self::InvalidScalarCell { column, oid, detail } => {
                write!(f, "invalid cell in column '{column}' (oid {oid}): {detail}")
            }
        }
    }
}

impl std::error::Error for ImportRefusal {}

impl From<TransitRefusal> for ImportRefusal {
    fn from(refusal: TransitRefusal) -> Self {
        Self::UnsupportedTransit(refusal)
    }
}

/// Typed verification mismatch between replayed source history and observed target history.
///
/// A mismatch leaves the target to be discarded, never repaired in place.
#[derive(Clone, Debug, PartialEq)]
pub struct HistoryMismatch {
    pub table: String,
    pub id: Value,
    pub system_time: i64,
    pub expected: Option<crate::grouping::ReplayRow>,
    pub actual: Option<crate::grouping::ReplayRow>,
}

impl fmt::Display for HistoryMismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "history mismatch on table '{}' id={:?} system_time={}us (expected={}, actual={})",
            self.table,
            self.id,
            self.system_time,
            self.expected.is_some(),
            self.actual.is_some(),
        )
    }
}

/// Top-level error returned by [`crate::XtdbImport`].
#[derive(Clone, Debug, PartialEq)]
pub enum ImportError {
    /// A source page or cell was refused at decode.
    Refusal(ImportRefusal),
    /// Writing a grouped batch to RTDB failed.
    TargetWrite { table: String, system_time: i64, detail: String },
    /// Reading target full history for verification failed.
    TargetVerifyRead { table: String, detail: String },
    /// Target full history disagreed with replayed source history; discard the target.
    VerificationFailed(Vec<HistoryMismatch>),
    /// The import run was cancelled before completion.
    Cancelled,
}

impl fmt::Display for ImportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refusal(refusal) => write!(f, "{refusal}"),
            Self::TargetWrite { table, system_time, detail } => {
                write!(f, "target write failed for '{table}' at {system_time}us: {detail}")
            }
            Self::TargetVerifyRead { table, detail } => {
                write!(f, "target verification read failed for '{table}': {detail}")
            }
            Self::VerificationFailed(mismatches) => {
                write!(f, "history verification failed with {} mismatch(es)", mismatches.len())
            }
            Self::Cancelled => f.write_str("XTDB import cancelled"),
        }
    }
}

impl std::error::Error for ImportError {}

impl From<ImportRefusal> for ImportError {
    fn from(refusal: ImportRefusal) -> Self {
        Self::Refusal(refusal)
    }
}
