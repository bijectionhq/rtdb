//! The error codes the adapter server raises, each bound to its `Kind` at declaration (Pass N §3.2).

use rtdb_value::error::{Code, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, Kind, NotFoundKind, UnavailableKind};

pub const ADMIN_UNAVAILABLE: Code = Code::new("rtdb.multi/admin-unavailable", Kind::Unavailable(UnavailableKind::Unavailable));
pub const CREATED_DATABASE_ID: Code = Code::new("rtdb.multi/created-database-id", Kind::Fault(FaultKind::Internal));
pub const CREATE_SCOPE: Code = Code::new("rtdb.multi/create-scope", Kind::Fault(FaultKind::Internal));
pub const CUSTODY_SEAL: Code = Code::new("rtdb.multi/custody-seal", Kind::Fault(FaultKind::Internal));
pub const DATABASE_CLASS: Code = Code::new("rtdb.multi/database-class", Kind::Incorrect(IncorrectKind::Invalid));
pub const DATABASE_ID: Code = Code::new("rtdb.multi/database-id", Kind::Incorrect(IncorrectKind::Invalid));
pub const DEPLOYMENT_FORBIDDEN: Code = Code::new("rtdb.multi/deployment-forbidden", Kind::Forbidden(ForbiddenKind::OutOfScope));
pub const DEPLOYMENT_GONE: Code = Code::new("rtdb.multi/deployment-gone", Kind::NotFound(NotFoundKind::NotFound));
pub const DROP_RECORD: Code = Code::new("rtdb.multi/drop-record", Kind::Fault(FaultKind::Internal));
pub const INVALID_REQUEST: Code = Code::new("rtdb.multi/invalid-request", Kind::Incorrect(IncorrectKind::Invalid));
pub const LIMIT_EXCEEDED: Code = Code::new("rtdb.multi/limit-exceeded", Kind::Incorrect(IncorrectKind::Invalid));
pub const NAME_TAKEN: Code = Code::new("rtdb/name-taken", Kind::Conflict(ConflictKind::NameTaken));
/// The pool refused the request on the authority this node presented.
pub const UNAUTHORIZED: Code = Code::new("rtdb.multi/unauthorized", Kind::Forbidden(ForbiddenKind::PermissionDenied));
/// The pool refused a feature it does not support; the `feature` context names it.
pub const POOL_UNSUPPORTED: Code = Code::new("rtdb.multi/pool-unsupported", Kind::Incorrect(IncorrectKind::Invalid));
pub const FLOORS_SEAL: Code = Code::new("rtdb.adapter/floors-seal", Kind::Incorrect(IncorrectKind::Invalid));
pub const PURGE_SEAL: Code = Code::new("rtdb.adapter/purge-seal", Kind::Incorrect(IncorrectKind::Invalid));
pub const RESTORE_CUT: Code = Code::new("rtdb.multi/restore-cut", Kind::Incorrect(IncorrectKind::Invalid));
pub const RESTORE_RECEIPT: Code = Code::new("rtdb.multi/restore-receipt", Kind::Fault(FaultKind::Internal));
pub const RESUME_HEAD: Code = Code::new("rtdb.multi/resume-head", Kind::Incorrect(IncorrectKind::Invalid));
pub const RETRY_KEY_REUSED: Code = Code::new("rtdb.multi/retry-key-reused", Kind::Conflict(ConflictKind::KeyConflict));
pub const ROOT_ADMIN: Code = Code::new("rtdb.cell-api/root-admin", Kind::Unavailable(UnavailableKind::Unavailable));
pub const SERVING_SCOPE: Code = Code::new("rtdb.multi/serving-scope", Kind::Incorrect(IncorrectKind::Invalid));
pub const SOURCE_CURSOR: Code = Code::new("rtdb.multi/source-cursor", Kind::Incorrect(IncorrectKind::Invalid));
pub const SOURCE_SPEC: Code = Code::new("rtdb.multi/source-spec", Kind::Incorrect(IncorrectKind::Invalid));
pub const SUBSCRIPTION_CURSOR: Code = Code::new("rtdb.adapter/subscription-cursor", Kind::Incorrect(IncorrectKind::Invalid));
pub const SUBSCRIPTION_EPOCH: Code = Code::new("rtdb.adapter/subscription-epoch", Kind::Incorrect(IncorrectKind::Invalid));
pub const SUBSCRIPTION_FEED: Code = Code::new("rtdb.adapter/subscription-feed", Kind::Unavailable(UnavailableKind::Unavailable));
