//! Evidence accompanying a pending deadline page at the selected cut.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: memory_evidence = RTDB.Writer.MemoryEvidence.inheritedCut
pub(super) open spec fn ancestor(raw: bool, position: u64, birth: u64) -> bool {
    raw && 0 < position <= birth
}

// lean-link: memory_evidence = RTDB.Writer.MemoryEvidence.pageFlags
pub(super) open spec fn flags(raw: bool, ended: bool, local: bool, inherited: bool) -> (bool, bool) {
    if raw { (ended, local || inherited) } else { (false, false) }
}

}

/// The birth frame belongs to the parent. Position zero names no frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ancestor(raw, position, birth),
))]
pub(super) fn inherited_frame(raw: bool, position: u64, birth: u64) -> bool {
    raw && position != 0 && position <= birth
}

/// Restricted pages disclose neither the end of the database nor any restore.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == flags(raw, ended, local, inherited),
))]
pub(super) fn page_flags(raw: bool, ended: bool, local: bool, inherited: bool) -> (bool, bool) {
    (raw && ended, raw && (local || inherited))
}
