//! Physical archive range, retention and backwards evidence search rules.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn starts_by(first: u64, through: u64) -> bool {
    through >= first
}

pub open spec fn clipped(last: u64, through: u64) -> u64 {
    if last < through { last } else { through }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (canonical && first > 0 && first <= last),
))]
pub(crate) fn valid_pack_name(canonical: bool, first: u64, last: u64) -> bool {
    canonical && first > 0 && first <= last
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (retry_ended != Some(false)),
))]
pub(crate) fn debt_overdue(retry_ended: Option<bool>) -> bool {
    match retry_ended {
        None => true,
        Some(ended) => ended,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if sum + bytes > u64::MAX { u64::MAX } else { (sum + bytes) as u64 },
))]
pub(crate) fn accumulate_bytes(sum: u64, bytes: u64) -> u64 {
    sum.saturating_add(bytes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (first == a && last == b && segment == id),
))]
// lean-link: segment_archive = RTDB.Reclaim.SegmentArchive.SamePack
pub(crate) fn same_pack(first: u64, last: u64, segment: u128, a: u64, b: u64, id: u128) -> bool {
    first == a && last == b && segment == id
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (starts_by(first, at)),
))]
pub(crate) fn search_in_pack(at: u64, first: u64) -> bool {
    at >= first
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if before < at { Some(before) } else { None }),
))]
// lean-link: segment_archive = RTDB.Reclaim.SegmentArchive.predecessor
pub(crate) fn previous_position(at: u64, before: u64) -> Option<u64> {
    if before < at { Some(before) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (starts_by(first, through)),
))]
pub(crate) fn include_pack(first: u64, through: u64) -> bool {
    first <= through
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == clipped(last, through),
))]
pub(crate) fn search_end(last: u64, through: u64) -> u64 {
    if last <= through { last } else { through }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if prefix_matches && total > prefix_len { Some(prefix_len) } else { None }),
))]
pub(crate) fn manifest_start(prefix_matches: bool, prefix_len: usize, total: usize) -> Option<usize> {
    if prefix_matches && total > prefix_len { Some(prefix_len) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (name@ == canonical@),
))]
pub(crate) fn canonical_spelling(name: &[u8], canonical: &[u8]) -> bool {
    if name.len() != canonical.len() {
        return false;
    }
    let mut left = name.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            left <= name@.len(),
            name@.len() == canonical@.len(),
            forall|i: int| left <= i < name@.len() ==> #[trigger] name@[i] == canonical@[i],
        decreases left,
    ))]
    while left > 0 {
        left -= 1;
        if name[left] != canonical[left] {
            return false;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(name@ =~= canonical@); }
    true
}

/// The cursor is exclusive. No successor lookup is needed at or beyond the requested end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (after < through && limit > 0),
))]
// lean-link: segment_archive = RTDB.Reclaim.SegmentArchive.NeedsPage
pub(crate) fn needs_page(after: u64, through: u64, limit: usize) -> bool {
    after < through && limit != 0
}

/// Adjacent packs share one page allowance. A hole ends the answer before the later pack.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if first <= next && used < limit { Some((limit - used) as usize) } else { None },
))]
// lean-link: segment_archive = RTDB.Reclaim.SegmentArchive.packBudget
pub(crate) fn pack_budget(first: u64, next: u64, used: usize, limit: usize) -> Option<usize> {
    if first > next || used >= limit { return None; }
    Some(limit - used)
}
