//! Restore order admission, receipt replay and refusal persistence.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (dependency is Some),
))]
pub(crate) fn records_custody(dependency: Option<u64>) -> bool {
    dependency.is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (busy == Some(true)),
))]
pub(crate) fn settle_hidden(busy: Option<bool>) -> bool {
    match busy { Some(pending) => pending, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (written == Some(true)),
))]
pub(crate) fn refusal_recorded(written: Option<bool>) -> bool {
    match written { Some(done) => done, None => false }
}

/// The recorded frontier may be reused only at the same head, position and standing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (version == judged_version && position == judged_position && same_standing),
))]
pub(crate) fn reread_frontier(version: u64, judged_version: u64, position: u64, judged_position: u64, same_standing: bool) -> bool {
    same_standing && version == judged_version && position == judged_position
}

