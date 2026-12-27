//! The error codes this crate raises, each bound to its kind where it is declared. A code that a contract names is
//! written as its fields, which Verus reads as a value.

#![allow(unexpected_cfgs)]

use rtdb_value::error::{BusyKind, Code, FaultKind, IncorrectKind, Kind, UnavailableKind, UnsupportedKind};

pub const DROP_STATEMENT: Code = Code::new("rtdb.cell/drop-statement", Kind::Incorrect(IncorrectKind::Invalid));
pub const ABSENT_SNAPSHOT: Code = Code::new("rtdb.history/absent-snapshot", Kind::Incorrect(IncorrectKind::Invalid));
pub const DUPLICATE_CLAIM: Code = Code::new("rtdb.history/duplicate-claim", Kind::Incorrect(IncorrectKind::Invalid));
pub const FORK_PIN: Code = Code::new("rtdb/fork-pin", Kind::Fault(FaultKind::Internal));
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const FORK_RANGE: Code = Code { name: "rtdb/fork-range", kind: Kind::Incorrect(IncorrectKind::Invalid) };
pub const INVALID_ADMISSION: Code =
    Code::new("rtdb.history/invalid-admission", Kind::Incorrect(IncorrectKind::Invalid));
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_BIRTH: Code = Code { name: "rtdb.history/invalid-birth", kind: Kind::Incorrect(IncorrectKind::Invalid) };
pub const INVALID_ENTRY: Code = Code::new("rtdb.history/invalid-entry", Kind::Incorrect(IncorrectKind::Invalid));
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_RESTORE: Code = Code { name: "rtdb.history/invalid-restore", kind: Kind::Fault(FaultKind::Internal) };
pub const MISSING_SNAPSHOT: Code = Code::new("rtdb.history/missing-snapshot", Kind::Incorrect(IncorrectKind::Invalid));
/// The cut lies below the newest definition of a table whose rows outlive a restore. The rows would outlive their schema.
pub const RESTORE_EXEMPT_DEFINITION: Code = Code::new("rtdb/restore-exempt-definition", Kind::Incorrect(IncorrectKind::Invalid));
pub const SPLIT_FILTER: Code = Code::new("rtdb/split-filter", Kind::Fault(FaultKind::Internal));
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const FRAME_HEADER: Code = Code { name: "rtdb.adapter/frame-header", kind: Kind::Fault(FaultKind::Internal) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const FRAME_EXTENSION_UNSUPPORTED: Code =
    Code { name: "rtdb/frame-extension-unsupported", kind: Kind::Unsupported(UnsupportedKind::Unsupported) };
/// The requested cut still needs a verifying certificate (R79 §3.5).
pub const CERTIFICATE_REQUIRED: Code = Code::new("rtdb.shard/certificate-required", Kind::Busy(BusyKind::Busy));

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const SHARD_FRAME_UNSUPPORTED: Code = Code { name: "rtdb/shard-frame-unsupported", kind: Kind::Unsupported(UnsupportedKind::Unsupported) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const STREAM_MISALIGNED: Code = Code { name: "rtdb/stream-misaligned", kind: Kind::Fault(FaultKind::Internal) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const VERSION_UNMAPPED: Code = Code { name: "rtdb/version-unmapped", kind: Kind::Fault(FaultKind::Internal) };

/// The head or the evidence was written under another replication policy than this node runs. It is no damage, and a node with the
/// right policy judges it. No later try on this node does.
pub const REPLICATION_DIFFERS: Code = Code::new("rtdb/replication-differs", Kind::Unavailable(UnavailableKind::ReplicationDiffers));

pub const CERTIFICATE_INVALID: Code = Code::new("rtdb.shard/certificate-invalid", Kind::Incorrect(IncorrectKind::Invalid));
