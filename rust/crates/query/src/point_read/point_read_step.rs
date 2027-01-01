//! When a point read is declined, what it reads again, and which stored versions of one key contradict each other.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the origins of two events of one key and version say of each other.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Origins {
    /// One of them tells none.
    Unknown,
    /// Both events are parts of one write.
    Shared { same_op: bool, overlap: bool },
    /// Two writes.
    Apart { same_log: bool, same_source: bool, same_ordinal: bool },
}

#[cfg(verus_keep_ghost)]
verus! {
/// Nothing orders the two events. Parts of one write must do one thing to separate times, and two writes of one version
/// must come from one source at two ordinals.
pub(super) open spec fn contradict(origins: Origins) -> bool {
    match origins {
        Origins::Unknown => true,
        Origins::Shared { same_op, overlap } => !same_op || overlap,
        Origins::Apart { same_log, same_source, same_ordinal } => !(same_log && same_source && !same_ordinal),
    }
}
}

/// Whether the read leaves the scan its work. `archive_empty` is of the table's cold archive, where it has one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bypass && archive_empty == Some(false)),
))]
pub(super) fn leaves_archive(bypass: bool, archive_empty: Option<bool>) -> bool {
    match archive_empty {
        Some(empty) => bypass && !empty,
        None => false,
    }
}

/// A point set can share its projected pages with the gather, subject to the same byte limit at every size.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (persisted && keys > 0),
))]
pub(super) fn keeps_pages(keys: usize, persisted: bool) -> bool {
    persisted && keys > 0
}

/// Rows are gathered again only where the kept pages may have taken the memory that ran out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (exhausted && kept),
))]
pub(super) fn gathers_again(exhausted: bool, kept: bool) -> bool {
    kept && exhausted
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_version && contradict(origins)),
))]
pub(super) fn is_ambiguous(same_version: bool, origins: Origins) -> bool {
    if !same_version {
        return false;
    }
    match origins {
        Origins::Unknown => true,
        Origins::Shared { same_op, overlap } => overlap || !same_op,
        Origins::Apart { same_log, same_source, same_ordinal } => !same_log || !same_source || same_ordinal,
    }
}
