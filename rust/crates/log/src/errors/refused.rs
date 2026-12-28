//! The codes that a refusal of the log raises. Each contract states what a caller reads.

#![allow(unexpected_cfgs)]

use rtdb_value::error::{Code, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, Kind, LimitKind, NotFoundKind, UnavailableKind, public};
#[cfg(verus_keep_ghost)]
use rtdb_value::error::public::Detail;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    DATABASE_EXISTS.name@ == "rtdb/database-exists"@, DATABASE_EXISTS.kind == Kind::Conflict(ConflictKind::Conflict), DATABASE_EXISTS.detail == None::<Detail>,
))]
pub const DATABASE_EXISTS: Code = Code::new("rtdb/database-exists", Kind::Conflict(ConflictKind::Conflict));

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    END_MISMATCH.name@ == "rtdb/end-mismatch"@, END_MISMATCH.kind == Kind::Conflict(ConflictKind::Conflict), END_MISMATCH.detail == None::<Detail>,
))]
pub const END_MISMATCH: Code = Code::new("rtdb/end-mismatch", Kind::Conflict(ConflictKind::Conflict));

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    LOG_CONFLICT.name@ == "rtdb/log-conflict"@, LOG_CONFLICT.kind == Kind::Conflict(ConflictKind::Conflict), LOG_CONFLICT.detail == None::<Detail>,
))]
pub const LOG_CONFLICT: Code = Code::new("rtdb/log-conflict", Kind::Conflict(ConflictKind::Conflict));

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    LOG_CORRUPTED.name@ == "rtdb/log-corrupted"@, LOG_CORRUPTED.kind == Kind::Fault(FaultKind::Internal), LOG_CORRUPTED.detail == None::<Detail>,
))]
pub const LOG_CORRUPTED: Code = Code::new("rtdb/log-corrupted", Kind::Fault(FaultKind::Internal));

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    LOG_FORMAT.name@ == "rtdb/log-format"@, LOG_FORMAT.kind == Kind::Fault(FaultKind::Internal), LOG_FORMAT.detail == None::<Detail>,
))]
pub const LOG_FORMAT: Code = Code::new("rtdb/log-format", Kind::Fault(FaultKind::Internal));

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    LOG_SCOPE.name@ == "rtdb/log-scope"@, LOG_SCOPE.kind == Kind::Forbidden(ForbiddenKind::PermissionDenied), LOG_SCOPE.detail == None::<Detail>,
))]
pub const LOG_SCOPE: Code = Code::new("rtdb/log-scope", Kind::Forbidden(ForbiddenKind::PermissionDenied));

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    LOG_UNAVAILABLE.name@ == "rtdb/log-unavailable"@, LOG_UNAVAILABLE.kind == Kind::Unavailable(UnavailableKind::Unavailable), LOG_UNAVAILABLE.detail == Some(Detail::of_wire(88)),
))]
pub const LOG_UNAVAILABLE: Code = Code { detail: Some(public::LOG_UNAVAILABLE), name: "rtdb/log-unavailable", kind: Kind::Unavailable(UnavailableKind::Unavailable) };

/// The code of a write whose outcome Logkeeper could not settle: it may or may not have taken effect.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    LOG_UNKNOWN.name@ == "rtdb.multi/log-unknown"@, LOG_UNKNOWN.kind == Kind::Unavailable(UnavailableKind::Unavailable), LOG_UNKNOWN.detail == None::<Detail>,
))]
pub const LOG_UNKNOWN: Code = Code::new("rtdb.multi/log-unknown", Kind::Unavailable(UnavailableKind::Unavailable));

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    RECORD_TOO_LARGE.name@ == "rtdb/log-record-too-large"@, RECORD_TOO_LARGE.kind == Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RecordSize)), RECORD_TOO_LARGE.detail == None::<Detail>,
))]
pub const RECORD_TOO_LARGE: Code = Code::new("rtdb/log-record-too-large", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RecordSize)));

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    REFUSED_INCORRECT.name@ == "rtdb.multi/log-refused-incorrect"@, REFUSED_INCORRECT.kind == Kind::Incorrect(IncorrectKind::Invalid), REFUSED_INCORRECT.detail == None::<Detail>,
))]
pub const REFUSED_INCORRECT: Code = Code::new("rtdb.multi/log-refused-incorrect", Kind::Incorrect(IncorrectKind::Invalid));

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    REFUSED_NOT_FOUND.name@ == "rtdb.multi/log-refused-not-found"@, REFUSED_NOT_FOUND.kind == Kind::NotFound(NotFoundKind::NotFound), REFUSED_NOT_FOUND.detail == Some(Detail::of_wire(57)),
))]
pub const REFUSED_NOT_FOUND: Code = Code { detail: Some(public::INCOMPLETE_HISTORY), name: "rtdb.multi/log-refused-not-found", kind: Kind::NotFound(NotFoundKind::NotFound) };

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    SEGMENT_NEEDED.name@ == "rtdb/segment-needed"@, SEGMENT_NEEDED.kind == Kind::Conflict(ConflictKind::Conflict), SEGMENT_NEEDED.detail == None::<Detail>,
))]
pub const SEGMENT_NEEDED: Code = Code::new("rtdb/segment-needed", Kind::Conflict(ConflictKind::Conflict));

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    UNKNOWN_DATABASE.name@ == "rtdb/unknown-database"@, UNKNOWN_DATABASE.kind == Kind::NotFound(NotFoundKind::NotFound), UNKNOWN_DATABASE.detail == Some(Detail::of_wire(76)),
))]
pub const UNKNOWN_DATABASE: Code = Code { detail: Some(public::NO_HEAD), name: "rtdb/unknown-database", kind: Kind::NotFound(NotFoundKind::NotFound) };

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    WRITER_FENCED.name@ == "rtdb/writer-fenced"@, WRITER_FENCED.kind == Kind::Conflict(ConflictKind::Fenced), WRITER_FENCED.detail == None::<Detail>,
))]
pub const WRITER_FENCED: Code = Code::new("rtdb/writer-fenced", Kind::Conflict(ConflictKind::Fenced));
