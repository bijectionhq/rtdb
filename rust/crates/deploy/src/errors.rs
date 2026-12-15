//! The error codes `rtdb-deploy` raises, each bound to its `Kind` at declaration (Pass N §3.2).

use rtdb_value::error::{Code, IncorrectKind, Kind, NotFoundKind, UnavailableKind};

pub const CELL: Code = Code::new("rtdb.deploy/cell", Kind::Incorrect(IncorrectKind::Invalid));
/// A document that does not decode, or whose sections do not fit its deployment.
pub const INVALID_CONFIG: Code = Code::new("rtdb.deploy/invalid-config", Kind::Incorrect(IncorrectKind::Invalid));
/// A deployment whose fields do not fit together.
pub const INVALID_DEPLOYMENT: Code = Code::new("rtdb.deploy/invalid-deployment", Kind::Incorrect(IncorrectKind::Invalid));
/// A secret reference is malformed, missing, or placed on a non-secret configuration field.
pub const INVALID_SECRET_REF: Code = Code::new("rtdb.deploy/secret-ref", Kind::Incorrect(IncorrectKind::Invalid));
/// A secret reference is malformed, missing, or placed on a non-secret configuration field.
/// A secret file named by a reference cannot be read.
pub const SECRET_FILE_UNREADABLE: Code = Code::new("rtdb.deploy/secret-ref", Kind::Unavailable(UnavailableKind::Unavailable));
pub const IO: Code = Code::new("rtdb.deploy/io", Kind::Unavailable(UnavailableKind::Unavailable));
/// A declared-loss reader session or one of its history reads failed.
pub const RECOVERY_READER: Code = Code::new("rtdb.deploy/recovery-reader", Kind::Unavailable(UnavailableKind::Unavailable));
/// A declared-loss history read found definitively no object at its locator: S3 answered `NoSuchKey`, or the exact
/// listing under the admitted prefix did not list it.
pub const RECOVERY_OBJECT_MISSING: Code =
    Code::new("rtdb.deploy/recovery-object-missing", Kind::NotFound(NotFoundKind::MissingObject));
pub const KEY_HOME: Code = Code::new("rtdb.server/key-home", Kind::Unavailable(UnavailableKind::Unavailable));
pub const KEY_HOME_VERSIONED: Code = Code::new("rtdb.server/key-home-versioned", Kind::Incorrect(IncorrectKind::Invalid));
/// A node on keeper hints was told no zone, or an unnamed one, to read them in.
/// The keepers' log tier refused its configuration.
pub const LOG_TIER_INVALID: Code = Code::new("rtdb.deploy/log-tier", Kind::Incorrect(IncorrectKind::Invalid));
/// The keepers' log tier could not be reached or opened.
pub const LOG_TIER: Code = Code::new("rtdb.deploy/log-tier", Kind::Unavailable(UnavailableKind::Unavailable));
pub const NO_KEEPER_ZONES: Code = Code::new("rtdb.deploy/no-keeper-zones", Kind::Incorrect(IncorrectKind::Invalid));

pub const AWS_CREDENTIALS: Code = Code::new(
    "rtdb.cloud-identity/aws-credentials",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const TOKEN_FILE: Code = Code::new(
    "rtdb.cloud-identity/token-file",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TOKEN_FILE_UNREADABLE: Code = Code::new(
    "rtdb.cloud-identity/token-file-unreadable",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
