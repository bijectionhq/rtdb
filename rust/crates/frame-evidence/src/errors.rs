//! The codes of what a signed frame, or the evidence of one, fails to prove. A code that a contract names is written as its
//! fields, which Verus reads as a value.

#![allow(unexpected_cfgs)]

use rtdb_value::error::{BusyKind, Code, FaultKind, IncorrectKind, Kind, UnavailableKind, UnsupportedKind};

pub const CERTIFICATE_INVALID: Code = Code::new("rtdb.shard/certificate-invalid", Kind::Incorrect(IncorrectKind::Invalid));
/// The requested cut still needs a verifying certificate (R79 §3.5).
pub const CERTIFICATE_REQUIRED: Code = Code::new("rtdb.shard/certificate-required", Kind::Busy(BusyKind::Busy));
/// A decrypted record, or what was read from it, is not the one that its signed commitment names.
pub const PLAIN_COMMITMENT: Code = Code::new("rtdb.log/plain-commitment", Kind::Fault(FaultKind::PlainCommitment));
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const FRAME_EXTENSION_UNSUPPORTED: Code =
    Code { name: "rtdb/frame-extension-unsupported", kind: Kind::Unsupported(UnsupportedKind::Unsupported) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const FRAME_HEADER: Code = Code { name: "rtdb.adapter/frame-header", kind: Kind::Fault(FaultKind::Internal) };
/// The head or the evidence was written under another replication policy than this node runs. It is no damage, and a node with the
/// right policy judges it. No later try on this node does.
pub const REPLICATION_DIFFERS: Code = Code::new("rtdb/replication-differs", Kind::Unavailable(UnavailableKind::ReplicationDiffers));
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const SHARD_FRAME_UNSUPPORTED: Code = Code { name: "rtdb/shard-frame-unsupported", kind: Kind::Unsupported(UnsupportedKind::Unsupported) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const STREAM_MISALIGNED: Code = Code { name: "rtdb/stream-misaligned", kind: Kind::Fault(FaultKind::Internal) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const VERSION_UNMAPPED: Code = Code { name: "rtdb/version-unmapped", kind: Kind::Fault(FaultKind::Internal) };
