//! Typed configuration and resource refusals.
use rtdb_value::error::{Code, ForbiddenKind, IncorrectKind, Kind, UnavailableKind};

pub const DATABASE_ADMIN_PRINCIPAL: Code = Code::new("rtdb/database-admin-principal", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const INVALID_NODE_CONFIG: Code = Code::new("rtdb.host/invalid-node-config", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_MEMORY_BUDGET: Code = Code::new("rtdb.server/invalid-memory-budget", Kind::Incorrect(IncorrectKind::Invalid));
pub const DISK_CACHE: Code = Code::new("rtdb.server/disk-cache", Kind::Unavailable(UnavailableKind::Unavailable));
