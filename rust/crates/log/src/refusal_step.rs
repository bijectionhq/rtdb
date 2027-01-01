//! What a refusal of the backend means for a log of RTDB, and which code it raises.
//!
//! `verification/verus/log_refusal` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::errors;
use logkeeper::{Precondition, Refusal, WriteError};
use rtdb_storage_encoding::coord::Lsn;
use rtdb_value::error::{Anomaly, Code};
#[cfg(verus_keep_ghost)]
use rtdb_value::error::{
    ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, Kind, LimitKind, NotFoundKind, UnavailableKind, public::Detail,
};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MutationError {
    Refused(StorageRefusal),
    Unknown,
}

/// An absent opening is an invalid request, while an unreadable sealed payload is damaged evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    opened is None ==> out == Err(StorageRefusal::Invalid),
    opened matches Some(Err(_)) ==> out == Err(StorageRefusal::IntegrityFault),
    opened matches Some(Ok(frame)) ==> out == Ok(frame),
))]
pub(crate) fn certificate_result<T, E>(opened: Option<Result<T, E>>) -> Result<T, StorageRefusal> {
    match opened {
        None => Err(StorageRefusal::Invalid),
        Some(Err(_)) => Err(StorageRefusal::IntegrityFault),
        Some(Ok(frame)) => Ok(frame),
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// What a caller reads of a code: its name, its kind and its public detail.
pub open spec fn says(code: Code, name: Seq<char>, kind: Kind, detail: Option<Detail>) -> bool {
    code.name@ == name && code.kind == kind && code.detail == detail
}

impl StorageRefusal {
    /// The refusal of the same meaning, at the same position.
    pub open spec fn meant_by(refusal: Refusal) -> Self {
        match refusal {
            Refusal::Transient => Self::Transient,
            Refusal::Unauthorized => Self::Unauthorized,
            Refusal::PermanentlyUnavailable(_) => Self::Gone,
            Refusal::IntegrityFault => Self::IntegrityFault,
            Refusal::Precondition(Precondition::Fenced) => Self::Fenced,
            Refusal::Precondition(Precondition::Conflict { .. }) => Self::Changed,
            Refusal::Precondition(Precondition::OutOfOrder { next }) => Self::OutOfOrder { next: Lsn(next.0) },
            Refusal::Precondition(Precondition::PastEnd { end }) => Self::PastEnd { end: Lsn(end.0) },
            Refusal::Precondition(Precondition::EndMismatch { actual }) => Self::EndMismatch { actual: Lsn(actual.0) },
            Refusal::Precondition(Precondition::TooLarge { max }) => Self::TooLarge { max },
            Refusal::Precondition(Precondition::StillNeeded { through }) => Self::StillNeeded { through: Lsn(through.0) },
            Refusal::Precondition(Precondition::NotFound) => Self::NotFound,
            Refusal::Precondition(Precondition::AlreadyExists) => Self::AlreadyExists,
            Refusal::Precondition(Precondition::Invalid) => Self::Invalid,
            Refusal::Precondition(Precondition::Unsupported) => Self::Unsupported,
        }
    }

    pub open spec fn told_by(self, code: Code) -> bool {
        let conflict = Kind::Conflict(ConflictKind::Conflict);
        let fault = Kind::Fault(FaultKind::Internal);
        match self {
            Self::Transient => says(code, "rtdb/log-unavailable"@, Kind::Unavailable(UnavailableKind::Unavailable), Some(Detail::of_wire(88))),
            Self::Fenced => says(code, "rtdb/writer-fenced"@, Kind::Conflict(ConflictKind::Fenced), None),
            Self::Changed => says(code, "rtdb/log-conflict"@, conflict, None),
            Self::OutOfOrder { .. } => says(code, "rtdb/log-conflict"@, conflict, None),
            Self::PastEnd { .. } => says(code, "rtdb/end-mismatch"@, conflict, None),
            Self::EndMismatch { .. } => says(code, "rtdb/end-mismatch"@, conflict, None),
            Self::TooLarge { .. } => says(code, "rtdb/log-record-too-large"@, Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RecordSize)), None),
            Self::StillNeeded { .. } => says(code, "rtdb/segment-needed"@, conflict, None),
            Self::AlreadyExists => says(code, "rtdb/database-exists"@, conflict, None),
            Self::Invalid => says(code, "rtdb.multi/log-refused-incorrect"@, Kind::Incorrect(IncorrectKind::Invalid), None),
            Self::Unsupported => says(code, "rtdb/log-format"@, fault, None),
            Self::Unauthorized => says(code, "rtdb/log-scope"@, Kind::Forbidden(ForbiddenKind::PermissionDenied), None),
            // The log also answers so for a missing segment or seal, so neither says that there is no database.
            Self::NotFound | Self::Gone => says(code, "rtdb.multi/log-refused-not-found"@, Kind::NotFound(NotFoundKind::NotFound), Some(Detail::of_wire(57))),
            Self::IntegrityFault => says(code, "rtdb/log-corrupted"@, fault, None),
        }
    }
}

impl MutationError {
    /// A mutation without a confirmed outcome has a code that no refusal has.
    pub open spec fn told_by(self, code: Code) -> bool {
        match self {
            Self::Refused(reason) => reason.told_by(code),
            Self::Unknown => says(code, "rtdb.multi/log-unknown"@, Kind::Unavailable(UnavailableKind::Unavailable), None),
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl StorageRefusal {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Self::meant_by(refusal)))]
    pub(crate) fn of(refusal: Refusal) -> Self {
        match refusal {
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

    /// Kept bytes that do not read back are damaged, whatever the reader stumbled on.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Self::IntegrityFault))]
    pub(crate) fn damaged<E>(_unread: E) -> Self { Self::IntegrityFault }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures self.told_by(out)))]
    fn code(self) -> Code {
        match self {
            Self::Transient => errors::LOG_UNAVAILABLE,
            Self::Fenced => errors::WRITER_FENCED,
            Self::Changed | Self::OutOfOrder { .. } => errors::LOG_CONFLICT,
            Self::PastEnd { .. } | Self::EndMismatch { .. } => errors::END_MISMATCH,
            Self::TooLarge { .. } => errors::RECORD_TOO_LARGE,
            Self::StillNeeded { .. } => errors::SEGMENT_NEEDED,
            Self::AlreadyExists => errors::DATABASE_EXISTS,
            Self::Invalid => errors::REFUSED_INCORRECT,
            Self::Unsupported => errors::LOG_FORMAT,
            Self::Unauthorized => errors::LOG_SCOPE,
            Self::NotFound | Self::Gone => errors::REFUSED_NOT_FOUND,
            Self::IntegrityFault => errors::LOG_CORRUPTED,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(out.code), self.told_by(out.code), out.message is Some))]
    pub fn anomaly(self) -> Anomaly {
        Anomaly::from_code(self.code(), format!("log refused the operation ({self:?})"))
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl MutationError {
    /// Only a write whose outcome the backend does not know is unsettled.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match error {
        WriteError::Unknown => Self::Unknown,
        WriteError::Refused(reason) => Self::Refused(StorageRefusal::meant_by(reason)),
    }))]
    pub(crate) fn of(error: WriteError) -> Self {
        match error {
            WriteError::Unknown => Self::Unknown,
            WriteError::Refused(reason) => Self::Refused(StorageRefusal::of(reason)),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(out.code), self.told_by(out.code), out.message is Some))]
    pub fn anomaly(self) -> Anomaly {
        match self {
            Self::Refused(reason) => reason.anomaly(),
            Self::Unknown => Anomaly::from_code(errors::LOG_UNKNOWN, "the log mutation has no confirmed outcome"),
        }
    }
}

/// Only an identity refusal permits a second connection as a reader.
#[cfg_attr(not(feature = "stream"), allow(dead_code, reason = "Embedded logs do not probe writer credentials."))]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    probe matches Ok(writer) ==> out == Ok(Some(writer)),
    probe == Err(StorageRefusal::Unauthorized) ==> out == Ok(None),
    probe matches Err(reason) ==> (reason != StorageRefusal::Unauthorized ==> out == Err(reason)),
))]
pub(crate) fn writer_access<T>(probe: Result<T, StorageRefusal>) -> Result<Option<T>, StorageRefusal> {
    match probe {
        Ok(writer) => Ok(Some(writer)),
        Err(StorageRefusal::Unauthorized) => Ok(None),
        Err(reason) => Err(reason),
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub enum OperatorError {
    Unauthorized,
    Unavailable,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    error is Unauthorized ==> out == Refusal::Unauthorized,
    error is Unavailable ==> out == Refusal::Transient,
))]
pub(crate) fn operator_refusal(error: OperatorError) -> Refusal {
    match error {
        OperatorError::Unauthorized => Refusal::Unauthorized,
        OperatorError::Unavailable => Refusal::Transient,
    }
}
