//! How far a suspended writer has read its log, and what it may drop for that.
//!
//! `verification/verus/suspended_drop` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The end of the newest segment that a suspended writer may drop. It read its log through `read`, and what lies below
/// `log_floor`, the first position that the log still holds, was read before it was dropped.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= read,
    out + 1 >= log_floor,
    out == read || out + 1 == log_floor,
))]
pub(super) fn drop_limit(read: u64, log_floor: u64) -> u64 {
    if log_floor > read { log_floor - 1 } else { read }
}

/// The position after which the next reading starts: nothing at or below the fence has to be erasure, and nothing at or below
/// `limit` is read again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= limit && out >= fence,
    out == limit || out == fence,
))]
pub(super) fn read_after(limit: u64, fence: u64) -> u64 {
    if limit < fence { fence } else { limit }
}

/// Whether a reading that found only erasure through `read` answers for every record through `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (read >= end)))]
// lean-link: scope_verdict = RTDB.Writer.Suspension.readsAll
pub(super) fn reads_all(read: u64, end: u64) -> bool { read >= end }

/// How far the writer has read after a reading through `through` that found only erasure.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= read && out >= through,
    out == read || out == through,
))]
pub(super) fn released(read: u64, through: u64) -> u64 {
    if read < through { through } else { read }
}

/// What a suspended writer's reading of its log found on a scan.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum SuspendedReading {
    /// Every record read is erasure.
    Erasure,
    /// The record at `position` commits more than erasure, and its incident is raised.
    NonErase { position: u64 },
    /// The log did not answer for every record.
    Unread,
}

/// A successful scan reports a stream version. A breach may carry its log position.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Scan {
    Through(u64),
    Breach(Option<u64>),
    Unavailable,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match scan {
        Scan::Through(read) => out == (if read >= end { SuspendedReading::Erasure } else { SuspendedReading::Unread }),
        Scan::Breach(Some(at)) => out == SuspendedReading::NonErase { position: at },
        Scan::Breach(None) => out == SuspendedReading::NonErase { position: through },
        Scan::Unavailable => out == SuspendedReading::Unread,
    },
))]
pub(super) fn assess_scan(scan: Scan, end: u64, through: u64) -> SuspendedReading {
    match scan {
        Scan::Through(read) => {
            if reads_all(read, end) { SuspendedReading::Erasure } else { SuspendedReading::Unread }
        }
        Scan::Breach(Some(position)) => SuspendedReading::NonErase { position },
        Scan::Breach(None) => SuspendedReading::NonErase { position: through },
        Scan::Unavailable => SuspendedReading::Unread,
    }
}

/// A seal carries the first violation, if any. An unread range cannot be sealed.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Park {
    Seal(Option<u64>),
    Retain,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match reading {
        None => out == Park::Seal(None),
        Some(SuspendedReading::Erasure) => out == Park::Seal(None),
        Some(SuspendedReading::NonErase { position }) => out == Park::Seal(Some(position)),
        Some(SuspendedReading::Unread) => out == Park::Retain,
    },
))]
pub(super) fn park(reading: Option<SuspendedReading>) -> Park {
    match reading {
        None | Some(SuspendedReading::Erasure) => Park::Seal(None),
        Some(SuspendedReading::NonErase { position }) => Park::Seal(Some(position)),
        Some(SuspendedReading::Unread) => Park::Retain,
    }
}

/// Only a complete erasure reading can carry a replacement frontier.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Release {
    Advance(u64),
    Page,
    Idle,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match reading {
        None => out == Release::Idle,
        Some(SuspendedReading::Erasure) => out == Release::Advance(if read < through { through } else { read }),
        Some(SuspendedReading::NonErase { .. }) => out == Release::Page,
        Some(SuspendedReading::Unread) => out == Release::Page,
    },
))]
pub(super) fn release(reading: Option<SuspendedReading>, read: u64, through: u64) -> Release {
    match reading {
        None => Release::Idle,
        Some(SuspendedReading::Erasure) => Release::Advance(released(read, through)),
        Some(SuspendedReading::NonErase { .. }) | Some(SuspendedReading::Unread) => Release::Page,
    }
}

/// The covered prefix includes its last position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (through > covered)))]
// lean-link: scope_verdict = RTDB.Writer.Suspension.needsScan
pub(super) fn needs_scan(covered: u64, through: u64) -> bool { covered < through }
