//! Admission and ordering of observations of the cell policy and pool signer.

use std::cmp::Ordering;
use rtdb_scalar::lex::compare;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const ZERO_DIGEST: [u8; 32] = [
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
];
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const ZERO_INCARNATION: [u8; 16] = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];

/// The digest of the cell's effective configured access policy and the root-set version that recorded it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct PolicyRevision {
    digest: [u8; 32],
    version: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl PolicyRevision {
        pub closed spec fn recorded_digest(self) -> Seq<u8> { self.digest@ }

        pub closed spec fn recorded_at(self) -> u64 { self.version }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PolicyRevision {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.recorded_digest()))]
    pub fn digest(&self) -> &[u8; 32] { &self.digest }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.recorded_at()))]
    pub fn version(&self) -> u64 { self.version }
}

/// A distinct, nonzero policy occupies exactly the next snapshot version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> version < u64::MAX && digest@ != ZERO_DIGEST@ && match current {
        None => true,
        Some(old) => old.recorded_digest() != digest@,
    },
    out matches Some(revision) ==> revision.recorded_at() as int == version as int + 1 && revision.recorded_digest() == digest@,
))]
pub(super) fn next_revision(version: u64, current: Option<PolicyRevision>, digest: [u8; 32]) -> Option<PolicyRevision> {
    if version == u64::MAX || matches!(compare(&digest, &ZERO_DIGEST), Ordering::Equal) {
        return None;
    }
    if let Some(old) = current {
        if matches!(compare(&old.digest, &digest), Ordering::Equal) { return None; }
    }
    Some(PolicyRevision { digest, version: version + 1 })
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
        Some(policy) => policy.recorded_digest() != ZERO_DIGEST@ && 0 < policy.recorded_at() <= version,
    },
))]
pub(super) fn snapshot_valid(
    version: u64, issuer: bool, revision: Option<PolicyRevision>, ordered: bool, identified: bool,
) -> bool {
    let recorded = match revision {
        None => true,
        Some(policy) => !matches!(compare(&policy.digest, &ZERO_DIGEST), Ordering::Equal)
            && policy.version != 0 && policy.version <= version,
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
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct PolicyVersions {
    pub cell: u64,
    pub signer: u64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for PolicyVersions {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.cell == 0, out.signer == 0))]
    fn default() -> Self { Self::observed(0, None) }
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
    ensures out <==> source@ != ZERO_DIGEST@ && incarnation@ != ZERO_INCARNATION@,
))]
pub(super) fn stream_valid(source: &[u8; 32], incarnation: &[u8; 16]) -> bool {
    !matches!(compare(source, &ZERO_DIGEST), Ordering::Equal)
        && !matches!(compare(incarnation, &ZERO_INCARNATION), Ordering::Equal)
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
        out is Missing <==> active && recorded is None,
        out is Drift <==> active && (recorded matches Some(policy) && policy.recorded_digest() != digest@),
        out is Current <==> active && (recorded matches Some(policy) && policy.recorded_digest() == digest@),
))]
pub(super) fn agreement(active: bool, recorded: Option<PolicyRevision>, digest: &[u8; 32]) -> Agreement {
    if !active { return Agreement::Inactive; }
    match recorded {
        None => Agreement::Missing,
        Some(policy) => {
            if matches!(compare(&policy.digest, digest), Ordering::Equal) { Agreement::Current } else { Agreement::Drift }
        }
    }
}

/// Publish the complete successor only after its snapshot invariants hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if valid { Some(successor) } else { None },
))]
pub(super) fn validated_successor<T>(valid: bool, successor: T) -> Option<T> {
    if valid { Some(successor) } else { None }
}
