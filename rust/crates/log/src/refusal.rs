//! Definite refusals and unresolved mutations have different retry contracts.
use logkeeper::{Precondition, Refusal, WriteError};
use rtdb_storage_encoding::coord::Lsn;
use rtdb_value::error::Anomaly;

use crate::errors;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StorageRefusal {
    Transient,
    Fenced,
    Changed,
    OutOfOrder { next: Lsn },
    PastEnd { end: Lsn },
    EndMismatch { actual: Lsn },
    TooLarge { max: usize },
    StillNeeded { through: Lsn },
    NotFound,
    AlreadyExists,
    Invalid,
    Unsupported,
    Unauthorized,
    Gone,
    IntegrityFault,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MutationError {
    Refused(StorageRefusal),
    Unknown,
}

impl From<Refusal> for StorageRefusal {
    fn from(value: Refusal) -> Self {
        match value {
            Refusal::Transient => Self::Transient,
            Refusal::Unauthorized => Self::Unauthorized,
            Refusal::PermanentlyUnavailable(_) => Self::Gone,
            Refusal::IntegrityFault => Self::IntegrityFault,
            Refusal::Precondition(why) => match why {
                Precondition::Fenced => Self::Fenced,
                Precondition::Conflict { .. } => Self::Changed,
                Precondition::OutOfOrder { next } => Self::OutOfOrder { next: Lsn(next.0) },
                Precondition::PastEnd { end } => Self::PastEnd { end: Lsn(end.0) },
                Precondition::EndMismatch { actual } => Self::EndMismatch { actual: Lsn(actual.0) },
                Precondition::TooLarge { max } => Self::TooLarge { max },
                Precondition::StillNeeded { through } => Self::StillNeeded { through: Lsn(through.0) },
                Precondition::NotFound => Self::NotFound,
                Precondition::AlreadyExists => Self::AlreadyExists,
                Precondition::Invalid => Self::Invalid,
                Precondition::Unsupported => Self::Unsupported,
            },
        }
    }
}

impl From<WriteError> for MutationError {
    fn from(error: WriteError) -> Self {
        match error {
            WriteError::Unknown => Self::Unknown,
            WriteError::Refused(reason) => Self::Refused(reason.into()),
        }
    }
}

impl StorageRefusal {
    pub fn anomaly(self) -> Anomaly {
        let code = match self {
            Self::Transient => errors::LOG_UNAVAILABLE,
            Self::Fenced => errors::WRITER_FENCED,
            Self::Changed | Self::OutOfOrder { .. } => errors::LOG_CONFLICT,
            Self::PastEnd { .. } | Self::EndMismatch { .. } => errors::END_MISMATCH,
            Self::TooLarge { .. } => errors::RECORD_TOO_LARGE,
            Self::StillNeeded { .. } => errors::SEGMENT_NEEDED,
            Self::NotFound => errors::UNKNOWN_DATABASE,
            Self::AlreadyExists => errors::DATABASE_EXISTS,
            Self::Invalid => errors::REFUSED_INCORRECT,
            Self::Unsupported => errors::LOG_FORMAT,
            Self::Unauthorized => errors::LOG_SCOPE,
            Self::Gone => errors::REFUSED_NOT_FOUND,
            Self::IntegrityFault => errors::LOG_CORRUPTED,
        };
        Anomaly::from_code(code, format!("log refused the operation ({self:?})"))
    }
}

impl MutationError {
    pub fn anomaly(self) -> Anomaly {
        match self {
            Self::Refused(reason) => reason.anomaly(),
            Self::Unknown => Anomaly::from_code(errors::LOG_UNKNOWN, "the log mutation has no confirmed outcome"),
        }
    }
}
