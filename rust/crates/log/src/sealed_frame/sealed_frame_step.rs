//! Wire bounds, point placement and commitment evidence for sealed frames.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn fits_path(count: int) -> bool { 0 <= count <= 64 }

pub open spec fn covers(at: u64, commit: u64) -> bool { at <= commit }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if fits_path(count as int) { Some(count as u8) } else { None },
))]
pub(super) fn wire_depth(count: usize) -> Option<u8> {
    if count <= 64 { Some(count as u8) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (fits_path(count as int)),
))]
pub(super) fn depth_allowed(count: u8) -> bool {
    count <= 64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires fits_path(count as int),
    ensures out == count * 32, out <= 2048,
))]
pub(super) fn hash_bytes(count: u8) -> usize {
    count as usize * 32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires previous < at,
    ensures out + previous + 1 == at,
))]
pub(super) fn point_index(at: u64, previous: u64) -> u64 {
    at - previous - 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (covers(at, commit)),
))]
pub(super) fn commit_covers(at: u64, commit: u64) -> bool {
    commit >= at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (successor || held),
))]
pub(super) fn indirect_commit(successor: bool, held: bool) -> bool {
    successor || held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (position == requested && same_db),
))]
pub(super) fn opening_matches(position: u64, requested: u64, same_db: bool) -> bool {
    position == requested && same_db
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_child && filtered),
))]
pub(super) fn range_birth(same_child: bool, filtered: bool) -> bool {
    same_child && filtered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (genesis && !created),
))]
pub(super) fn fork_genesis(genesis: bool, created: bool) -> bool {
    genesis && !created
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if len <= u32::MAX { Some(len as u32) } else { None },
))]
pub(super) fn witness_length(len: usize) -> Option<u32> {
    if len <= u32::MAX as usize { Some(len as u32) } else { None }
}

/// A batch accounts for every opening under the exact authenticated seal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_seal && well_formed && openings == commits),
))]
pub(super) fn batch_admitted(same_seal: bool, well_formed: bool, openings: usize, commits: usize) -> bool {
    same_seal && well_formed && openings == commits
}

/// Check coordinates before computing the fallible commitment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (index == ordinal && same_segment && positioned),
))]
pub(super) fn path_admitted(index: u64, ordinal: u64, same_segment: bool, positioned: bool) -> bool {
    index == ordinal && same_segment && positioned
}
