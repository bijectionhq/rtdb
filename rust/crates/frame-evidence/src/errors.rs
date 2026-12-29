//! The codes of what a signed frame, or the evidence of one, fails to prove. A code that a contract names is written as its
//! fields, which Verus reads as a value.

#![allow(unexpected_cfgs)]

use rtdb_value::error::public;
use rtdb_value::error::{BusyKind, Code, FaultKind, IncorrectKind, Kind, UnavailableKind, UnsupportedKind};

pub const CERTIFICATE_INVALID: Code = Code::new("rtdb.shard/certificate-invalid", Kind::Incorrect(IncorrectKind::Invalid));
/// The requested cut still needs a verifying certificate (R79 §3.5).
pub const CERTIFICATE_REQUIRED: Code = Code::new("rtdb.shard/certificate-required", Kind::Busy(BusyKind::Busy));
/// A decrypted record, or what was read from it, is not the one that its signed commitment names.
pub const PLAIN_COMMITMENT: Code = public::PLAIN_COMMITMENT.named("rtdb.log/plain-commitment");
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const FRAME_EXTENSION_UNSUPPORTED: Code =
    Code { detail: None, name: "rtdb/frame-extension-unsupported", kind: Kind::Unsupported(UnsupportedKind::Unsupported) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const FRAME_HEADER: Code = Code { detail: None, name: "rtdb.adapter/frame-header", kind: Kind::Fault(FaultKind::Internal) };
/// The head or the evidence was written under another replication policy than this node runs. It is no damage, and a node with the
/// right policy judges it. No later try on this node does.
pub const REPLICATION_DIFFERS: Code = Code::new("rtdb/replication-differs", Kind::Unavailable(UnavailableKind::ReplicationDiffers));
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const SHARD_FRAME_UNSUPPORTED: Code = Code { detail: None, name: "rtdb/shard-frame-unsupported", kind: Kind::Unsupported(UnsupportedKind::Unsupported) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const STREAM_MISALIGNED: Code = Code { detail: None, name: "rtdb/stream-misaligned", kind: Kind::Fault(FaultKind::Internal) };
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const VERSION_UNMAPPED: Code = Code { detail: None, name: "rtdb/version-unmapped", kind: Kind::Fault(FaultKind::Internal) };
/// The body of a log record does not hold a frame opening.
pub const STORED_FRAME: Code = Code::new("rtdb.log/stored-frame", Kind::Fault(FaultKind::Internal));

/// The step a certificate or single-log evidence failed. The extension refusal identifies a frame that needs its installed interpreter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Invalid {
    FrameExtensionUnsupported,
    /// A field does not decode.
    Malformed,
    /// A seal does not verify under its genesis, or the frame is not under it.
    Seal,
    /// Step 1: invalid home Mark, cut or fold, or a judge time below a sealed owner's committed time.
    Judge,
    /// A signed birth names another database or lineage policy.
    Identity,
    /// The segment's writer key is not certified by the cell's authority.
    Writer,
    /// Another replication policy than the judge's wrote the segment. It is no damage, and a judge with that policy reads it.
    OtherReplication,
    /// The signed loss evidence does not name the expected lineage.
    Loss,
    /// A Home owner page names an invalid owner, table or cell window.
    Owners,
    /// The feed cursor or time witness is outside the authenticated prefix.
    Feed,
    /// A scan page skips, repeats or exceeds the requested cell window.
    ScanWindow,
    /// An acknowledgement does not open its committed frame.
    Ack,
    /// Single-log evidence is not home's frame of `D` at `v`.
    SingleLog,
    /// The reply lacks the evidence required for this read.
    Downgrade,
}
