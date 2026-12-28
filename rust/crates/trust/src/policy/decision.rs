//! Admission and ordering of observations of the cell policy and pool signer.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> nonzero && !current,
))]
pub(super) fn records_revision(nonzero: bool, current: bool) -> bool {
    nonzero && !current
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> additions > 0,
))]
pub(super) fn extends_revocations(additions: usize) -> bool {
    additions != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_cell && strictly_increasing,
))]
pub(super) fn follows(same_cell: bool, strictly_increasing: bool) -> bool {
    same_cell && strictly_increasing
}

/// A recorded revision must have been issued at a positive version of this snapshot's history.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ordered && identified && (!issuer || version > 0) && match revision {
        None => true,
        Some((nonzero, at)) => nonzero && 0 < at <= version,
    },
))]
pub(super) fn snapshot_valid(
    version: u64, issuer: bool, revision: Option<(bool, u64)>, ordered: bool, identified: bool,
) -> bool {
    let recorded = match revision {
        None => true,
        Some((nonzero, at)) => nonzero && at != 0 && at <= version,
    };
    recorded && ordered && identified && (!issuer || version != 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> version == 0,
))]
pub(super) fn installs_issuer(version: u64) -> bool {
    version == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 >= left.0 && out.0 >= right.0,
        out.1 >= left.1 && out.1 >= right.1,
        out.0 == left.0 || out.0 == right.0,
        out.1 == left.1 || out.1 == right.1,
))]
pub(super) fn join_versions(left: (u64, u64), right: (u64, u64)) -> (u64, u64) {
    let cell = if left.0 < right.0 { right.0 } else { left.0 };
    let signer = if left.1 < right.1 { right.1 } else { left.1 };
    (cell, signer)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> source_present && incarnation_present,
))]
pub(super) fn stream_valid(source_present: bool, incarnation_present: bool) -> bool {
    source_present && incarnation_present
}

pub(super) enum Agreement {
    Inactive,
    Missing,
    Drift,
    Current,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Inactive <==> !active,
        out is Missing <==> active && agrees is None,
        out is Drift <==> active && agrees == Some(false),
        out is Current <==> active && agrees == Some(true),
))]
pub(super) fn agreement(active: bool, agrees: Option<bool>) -> Agreement {
    if !active { return Agreement::Inactive; }
    match agrees {
        None => Agreement::Missing,
        Some(false) => Agreement::Drift,
        Some(true) => Agreement::Current,
    }
}
