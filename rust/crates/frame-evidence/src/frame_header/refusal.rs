//! The typed refusals raised by the header reader and the version line.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Lsn;
use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::Anomaly;
use super::coordinates::FrameCoordinates;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::VERSION_UNMAPPED)))]
pub(super) fn unmapped_version() -> Anomaly {
    Anomaly::from_code(crate::errors::VERSION_UNMAPPED, "A log position's version is outside the version range")
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::VERSION_UNMAPPED)))]
pub(super) fn unaligned_cut() -> Anomaly {
    Anomaly::from_code(crate::errors::VERSION_UNMAPPED, "The predecessor cut is outside the aligned frame offset range")
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::VERSION_UNMAPPED)))]
pub(super) fn unheld_version() -> Anomaly {
    Anomaly::from_code(crate::errors::VERSION_UNMAPPED, "A version names no record of this stream")
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::SHARD_FRAME_UNSUPPORTED)))]
pub(super) fn unsupported_stream(at: FrameCoordinates) -> Anomaly {
    Anomaly::from_code(crate::errors::SHARD_FRAME_UNSUPPORTED, format!(
        "A frame of stream {} at ordinal {} and offset {} is not supported at N = 1",
        at.stream.ordinal(), at.ordinal, at.offset,
    ))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::STREAM_MISALIGNED)))]
pub(super) fn misaligned(at: Lsn, version: Version, offset: i64) -> Anomaly {
    Anomaly::from_code(crate::errors::STREAM_MISALIGNED, format!(
        "The record at log position {} holds version {}, not the one at the stream's offset {offset}",
        at.0, version.0,
    ))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::FRAME_HEADER)))]
pub(super) fn malformed() -> Anomaly {
    Anomaly::from_code(crate::errors::FRAME_HEADER, "Invalid committed frame header")
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::FRAME_EXTENSION_UNSUPPORTED)))]
pub fn extension_unsupported() -> Anomaly {
    Anomaly::from_code(crate::errors::FRAME_EXTENSION_UNSUPPORTED, "The frame requires an installed extension")
}
