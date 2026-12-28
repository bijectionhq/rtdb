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

/// Independent high-water marks within one authenticated policy stream.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, Eq, PartialEq, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct PolicyVersions {
    pub cell: u64,
    pub signer: u64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PolicyVersions {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.cell == cell,
        signer is None ==> out.signer == 0,
        signer matches Some(version) ==> out.signer == version,
    ))]
    pub(super) fn observed(cell: u64, signer: Option<u64>) -> Self {
        let signer = match signer {
            Some(version) => version,
            None => 0,
        };
        Self { cell, signer }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> required.cell <= self.cell && required.signer <= self.signer,
    ))]
    pub fn reach(self, required: Self) -> bool {
        self.cell >= required.cell && self.signer >= required.signer
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.cell >= self.cell && out.cell >= other.cell,
        out.signer >= self.signer && out.signer >= other.signer,
        out.cell == self.cell || out.cell == other.cell,
        out.signer == self.signer || out.signer == other.signer,
    ))]
    pub fn join(self, other: Self) -> Self {
        let cell = if self.cell < other.cell { other.cell } else { self.cell };
        let signer = if self.signer < other.signer { other.signer } else { self.signer };
        Self { cell, signer }
    }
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
