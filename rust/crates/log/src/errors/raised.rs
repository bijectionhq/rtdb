//! The anomalies that RTDB raises about a log without a refusal of the backend. Each contract states what a caller reads.
//!
//! `verification/verus/log_refusal` mounts this file and `rust/crates/log` verifies it in place.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Lsn;
use rtdb_value::error::{Anomaly, Code, FaultKind, Kind, NotFoundKind, RouteRefusal, public};
#[cfg(verus_keep_ghost)]
use rtdb_value::error::public::Detail;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    LOG_EXHAUSTED.name@ == "rtdb/log-exhausted"@, LOG_EXHAUSTED.kind == Kind::Fault(FaultKind::Internal), LOG_EXHAUSTED.detail == None::<Detail>,
))]
pub const LOG_EXHAUSTED: Code = Code::new("rtdb/log-exhausted", Kind::Fault(FaultKind::Internal));

/// The log moved backwards: its head is below what this process applied,
/// or a position it applied holds a different record. A log never
/// rewinds, so nothing here repairs it: the caller withdraws its writer and
/// refuses until an operator investigates.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    LOG_REGRESSED.name@ == "rtdb/log-regressed"@, LOG_REGRESSED.kind == Kind::Fault(FaultKind::Internal), LOG_REGRESSED.detail == Some(Detail::of_wire(69)),
))]
pub const LOG_REGRESSED: Code = Code { detail: Some(public::REGRESSED), name: "rtdb/log-regressed", kind: Kind::Fault(FaultKind::Internal) };

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    NO_WRITER.name@ == "rtdb/no-writer"@, NO_WRITER.kind == Kind::Route(RouteRefusal::NoWriter), NO_WRITER.detail == None::<Detail>,
))]
pub const NO_WRITER: Code = Code::new("rtdb/no-writer", Kind::Route(RouteRefusal::NoWriter));

/// The code of a database whose register was read and is empty ([`no_head`]). No refusal of the log has it.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    UNKNOWN_DATABASE.name@ == "rtdb/unknown-database"@, UNKNOWN_DATABASE.kind == Kind::NotFound(NotFoundKind::NotFound), UNKNOWN_DATABASE.detail == Some(Detail::of_wire(76)),
))]
pub const UNKNOWN_DATABASE: Code = Code { detail: Some(public::NO_HEAD), name: "rtdb/unknown-database", kind: Kind::NotFound(NotFoundKind::NotFound) };

/// Only the reader of a register that is empty says that there is no database. A log that answers `NotFound` says only that it refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.raised_by(out.code), out.message is Some,
    out.code.name@ == "rtdb/unknown-database"@, out.code.kind == Kind::NotFound(NotFoundKind::NotFound), out.code.detail == Some(Detail::of_wire(76)),
))]
pub fn no_head() -> Anomaly {
    Anomaly::from_code(UNKNOWN_DATABASE, "The database has no head")
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.raised_by(out.code), out.message is Some,
    out.code.name@ == "rtdb/no-writer"@, out.code.kind == Kind::Route(RouteRefusal::NoWriter), out.code.detail == None::<Detail>,
))]
pub fn no_writer() -> Anomaly {
    Anomaly::from_code(NO_WRITER, "This node has no active writer epoch")
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.raised_by(out.code), out.message is Some,
    out.code.name@ == "rtdb/log-exhausted"@, out.code.kind == Kind::Fault(FaultKind::Internal), out.code.detail == None::<Detail>,
))]
pub fn exhausted() -> Anomaly {
    Anomaly::from_code(LOG_EXHAUSTED, "The log has no next position")
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.raised_by(out.code), out.message is Some,
    out.code.name@ == "rtdb/log-regressed"@, out.code.kind == Kind::Fault(FaultKind::Internal), out.code.detail == Some(Detail::of_wire(69)),
))]
pub fn regressed(detail: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(LOG_REGRESSED, format!("The log regressed: {detail}"))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.raised_by(out.code), out.message is Some,
    out.code.name@ == "rtdb/log-regressed"@, out.code.kind == Kind::Fault(FaultKind::Internal), out.code.detail == Some(Detail::of_wire(69)),
))]
pub fn tip_regressed(tip: Lsn, applied: Lsn) -> Anomaly {
    regressed(format!("it ends at {} but this process applied through {}", tip.0, applied.0))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.raised_by(out.code), out.message is Some,
    out.code.name@ == "rtdb/log-regressed"@, out.code.kind == Kind::Fault(FaultKind::Internal), out.code.detail == Some(Detail::of_wire(69)),
))]
pub fn record_changed(at: Lsn) -> Anomaly {
    regressed(format!("position {} holds a different record than the one this process applied", at.0))
}
