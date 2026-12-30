//! The codes of a refusal that this crate makes.

use rtdb_value::error::public;
use rtdb_value::error::{BusyKind, Code, FaultKind, ForbiddenKind, IncorrectKind, Kind, NotFoundKind, UnavailableKind, UnsupportedKind};

pub const STAGED_INDEX_UNCOVERED: Code = Code::new("rtdb.index/staged-uncovered", Kind::Busy(BusyKind::Busy));

pub const GENERATION_DESTROYED: Code = Code::new("rtdb.crypt/generation-destroyed", Kind::Fault(FaultKind::Internal));
pub const KEY_OBJECT: Code = Code::new("rtdb.crypt/key-object", Kind::Fault(FaultKind::Internal));
pub const UNKNOWN_GENERATION: Code =
    Code::new("rtdb.crypt/unknown-generation", Kind::Unavailable(UnavailableKind::Unavailable));

pub const INVALID_CERTIFICATE: Code = Code::new(
    "rtdb.identity/invalid-certificate",
    Kind::Forbidden(ForbiddenKind::PermissionDenied),
);

/// A fresh decision or read whose expected versions differ from those in force; nothing was applied.
pub const TABLE_VERSIONS_MOVED: Code = public::HEAD_MOVED.named("rtdb.versions/moved");
/// An expected version is at its limit, where it no longer tells successive writes apart.
pub const TABLE_VERSIONS_EXHAUSTED: Code = Code::new("rtdb.versions/exhausted", Kind::Unsupported(UnsupportedKind::Unsupported));
/// An expected erasure version on a database with ancestors, whose masks can change it without a local commit.
pub const TABLE_VERSIONS_ANCESTRY: Code = Code::new("rtdb.versions/ancestor-erasure", Kind::Unsupported(UnsupportedKind::Unsupported));

pub const INVALID_IDEMPOTENCY_KEY: Code =
    Code::new("rtdb/invalid-idempotency-key", Kind::Incorrect(IncorrectKind::Invalid));
pub const KEY_EXPIRED: Code = Code::new("rtdb/key-expired", Kind::NotFound(NotFoundKind::KeyExpired));
pub const KEY_WINDOW_TOO_LONG: Code = Code::new("rtdb/key-window-too-long", Kind::Incorrect(IncorrectKind::Invalid));

pub const ADDRESS_KIND: Code = Code::new("rtdb.net/address-kind", Kind::Incorrect(IncorrectKind::Invalid));
pub const MEMBER_IPV4: Code = public::MEMBER_IPV4.named("rtdb.net/member-ipv4");
pub const UNKNOWN_DB: Code = Code::new("rtdb.cell/unknown-db", Kind::Incorrect(IncorrectKind::Invalid));
pub const WORKLOAD_GRANT: Code = Code::new("rtdb.auth/workload-grant", Kind::Forbidden(ForbiddenKind::PermissionDenied));
/// A call or an order names a writer epoch that does not serve the database.
pub const WRITER_EPOCH_STALE: Code =
    public::WRITER_EPOCH_STALE.named(rtdb_value::error::WRITER_EPOCH_STALE);
