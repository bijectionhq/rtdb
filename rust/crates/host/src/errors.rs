//! The error codes `rtdb-host` raises, each bound to its `Kind` at declaration (Pass N §3.2).

use rtdb_value::error::{Code, FaultKind, ForbiddenKind, IncorrectKind, Kind, UnsupportedKind, LimitKind, UnavailableKind};

pub(crate) const ADAPTER_STARTING: Code = Code::new("rtdb.multi/adapter-starting", Kind::Unavailable(UnavailableKind::Unavailable));
pub(crate) const ATTACH_ROLE: Code = Code::new("rtdb.host/attach-role", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const AZURE_EXPORT: Code = Code::new("rtdb.metrics/azure-export", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const CELL: Code = Code::new("rtdb.multi/cell", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const CERTIFICATE_ROLE: Code = Code::new("rtdb.host/certificate-role", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub(crate) const CLOUDWATCH_EXPORT: Code = Code::new("rtdb.metrics/cloudwatch-export", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const CLOUDWATCH_NOT_COMPILED: Code = Code::new("rtdb.metrics/cloudwatch-not-compiled", Kind::Unsupported(UnsupportedKind::Unsupported));
pub(crate) const COMPONENT: Code = Code::new("rtdb.host/component", Kind::Fault(FaultKind::Internal));
pub(crate) const COMPONENT_STOPPED: Code = Code::new("rtdb.server/component-stopped", Kind::Fault(FaultKind::Internal));
pub(crate) const CONNECTION_TASK: Code = Code::new("rtdb.health/connection-task", Kind::Fault(FaultKind::Internal));
pub(crate) const DEPLOYMENT_ADMIN_PRINCIPAL: Code = Code::new("rtdb/deployment-admin-principal", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub(crate) const DISK_CACHE: Code = Code::new("rtdb.server/disk-cache", Kind::Unavailable(UnavailableKind::Unavailable));
pub(crate) const DUPLICATE_REMOTE_ALIAS: Code = Code::new("rtdb.host/duplicate-remote-alias", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const EXPORT_SIZE: Code = Code::new("rtdb.metrics/export-size", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)));
/// A shard peer's claim failed: its certificate does not name a role that may make it, or the ring does not seat it.
pub(crate) const SHARD_FRONT_FORBIDDEN: Code = Code::new("rtdb.host/shard-front-forbidden", Kind::Forbidden(ForbiddenKind::PermissionDenied));
/// A shard peer asked a node that holds no home of a database of more than one shard.
pub(crate) const SHARD_FRONT_NO_HOME: Code = Code::new("rtdb.host/shard-front-no-home", Kind::Unsupported(UnsupportedKind::Unsupported));
/// A read follower was asked for a write or a change feed, which stay on the database's writer.
pub(crate) const FOLLOWER_READS_ONLY: Code = Code::new("rtdb.host/follower-reads-only", Kind::Unsupported(UnsupportedKind::Unsupported));
pub(crate) const FORMAT: Code = Code::new("rtdb.logging/format", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const HANDSHAKE: Code = Code::new("rtdb.jobs/handshake", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const HEALTH_INVALID_CONFIG: Code = Code::new("rtdb.health/invalid-config", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const HOST: Code = Code::new("rtdb.server/host", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const HOST_INVALID_CONFIG: Code = Code::new("rtdb.host/invalid-config", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const HTTP: Code = Code::new("rtdb.health/http", Kind::Fault(FaultKind::Internal));
pub(crate) const ILLEGAL_ARG: Code = Code::new("rtdb.host/illegal-arg", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const INSTALLED: Code = Code::new("rtdb.logging/installed", Kind::Fault(FaultKind::Internal));
pub(crate) const INVALID_MEMORY_BUDGET: Code = Code::new("rtdb.server/invalid-memory-budget", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const INVALID_NODE_CONFIG: Code = Code::new("rtdb.host/invalid-node-config", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const INVALID_TLS_IDENTITY: Code = Code::new("rtdb.server/invalid-tls-identity", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const JAVA_KEYSTORE: Code = Code::new("rtdb.server/java-keystore", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const JSON_TEMPLATE: Code = Code::new("rtdb.logging/json-template", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const KEEPER_HINTS: Code = Code::new("rtdb.multi/keeper-hints", Kind::Unavailable(UnavailableKind::Unavailable));
pub(crate) const KEY_HOME: Code = Code::new("rtdb.server/key-home", Kind::Unavailable(UnavailableKind::Unavailable));
/// The process's `Keys` arm does not match its role (cross-pass X13-p).
pub const KEY_RETIREMENT_ROLE: Code = Code::new("rtdb.host/key-retirement-role", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const LEVEL: Code = Code::new("rtdb.logging/level", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const LOG_TIER: Code = Code::new("rtdb.multi/log-tier", Kind::Unavailable(UnavailableKind::Unavailable));
pub(crate) const LOG_TIER_INPUT: Code = Code::new("rtdb.multi/log-tier-input", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const MEMORY_MEDIA: Code = Code::new("rtdb.host/memory-media", Kind::Fault(FaultKind::Internal));
pub(crate) const MEMORY_POOL_NAME: Code = Code::new("rtdb.host/memory-pool-name", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const METRICS_EXPORT: Code = Code::new("rtdb.metrics/export", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const MULTI_LISTENER: Code = Code::new("rtdb.multi/listener", Kind::Unavailable(UnavailableKind::Unavailable));
/// The cell lets another node write the database.
pub const NOT_SERVED: Code = Code::new("rtdb.multi/embedded-not-served", Kind::Unavailable(UnavailableKind::Unavailable));
pub(crate) const NOT_SERVING: Code = Code::new("rtdb.host/not-serving", Kind::Unavailable(UnavailableKind::Unavailable));
pub(crate) const PORT: Code = Code::new("rtdb.server/port", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const PRIVATE_INPUT: Code = Code::new("rtdb.server/private-input", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const RENDER_LIMIT: Code = Code::new("rtdb.metrics/render-limit", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)));
/// The `Providers` variant does not match the `ProcessSpec`'s `Role`.
pub const ROLE_MISMATCH: Code = Code::new("rtdb.host/role-mismatch", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const SERVER_LISTENER: Code = Code::new("rtdb.server/listener", Kind::Unavailable(UnavailableKind::Unavailable));
pub(crate) const SERVER_TASK: Code = Code::new("rtdb.server/task", Kind::Fault(FaultKind::Internal));
pub(crate) const TRACING_EXPORT: Code = Code::new("rtdb.tracing/export", Kind::Incorrect(IncorrectKind::Invalid));
pub(crate) const TRACING_TASK: Code = Code::new("rtdb.tracing/task", Kind::Fault(FaultKind::Internal));
pub(crate) const UNAVAILABLE: Code = Code::new("rtdb.tracing/unavailable", Kind::Unavailable(UnavailableKind::Unavailable));
/// The node's keeper port and its certificate name different keys (`LogkeeperLogs::over`).
pub(crate) const WRITER_KEY_MISMATCH: Code = Code::new("rtdb.multi/writer-key-mismatch", Kind::Fault(FaultKind::Internal));
