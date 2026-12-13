//! The error codes of the shard peer service, each bound to its kind where it is declared.

use rtdb_value::error::{Code, FaultKind, ForbiddenKind, IncorrectKind, Kind, UnsupportedKind};

/// A message whose fields name no valid value: an absent oneof, an unknown enum, bytes that do not decode.
pub const MALFORMED: Code = Code::new("rtdb.shard-api/malformed", Kind::Incorrect(IncorrectKind::Invalid));
/// A grant request still carrying the retired co-location field.
pub const RETIRED_GRANT_ASK_FIELD: Code = Code::new("rtdb.shard-api/retired-grant-ask-field", Kind::Incorrect(IncorrectKind::Invalid));
/// A peer that may not make the call: a follower asking as a writer, or a shard asking for another's.
pub const FORBIDDEN: Code = Code::new("rtdb.shard-api/forbidden", Kind::Forbidden(ForbiddenKind::PermissionDenied));
/// A call for a path the service does not serve.
pub const UNKNOWN_CALL: Code = Code::new("rtdb.shard-api/unknown-call", Kind::Unsupported(UnsupportedKind::Unsupported));
/// The reply of a call carries neither an answer nor an error.
pub const EMPTY_REPLY: Code = Code::new("rtdb.shard-api/empty-reply", Kind::Fault(FaultKind::Internal));
