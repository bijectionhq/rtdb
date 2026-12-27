//! Which stored votes can show that a sealed batch committed.
//!
//! `verification/verus/w41_c04_steps` mounts this file, and `rust/crates/writer` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Votes for the batch that ends at `voted` hold every batch of the segment up to it.
pub(super) open spec fn reaches(voted: u64, sealed: u64) -> bool { sealed <= voted }

/// A proof carries its votes only within a bound of bytes.
pub(super) open spec fn carried(bytes: usize, most: usize) -> bool { bytes <= most }

}

/// Whether votes for the batch that ends at `voted` say anything of the one that ends at `sealed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reaches(voted, sealed)))]
pub(super) fn votes_reach(voted: u64, sealed: u64) -> bool {
    voted >= sealed
}

/// Whether votes of `bytes` bytes fit in a proof.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == carried(bytes, most)))]
pub(super) fn votes_fit(bytes: usize, most: usize) -> bool {
    bytes <= most
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (joins && last <= through),
))]
pub(super) fn joins_vote_path(joins: bool, last: u64, through: u64) -> bool {
    joins && last <= through
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count <= limit),
))]
pub(super) fn fits_path(count: usize, limit: usize) -> bool {
    count <= limit
}

/// The next page is bounded by both the physical distance and the remaining link budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        after >= through ==> out == 0,
        after < through ==> out == if through - after < max { through - after } else { max as int },
))]
pub(super) fn page_limit(after: u64, through: u64, max: usize) -> usize {
    let distance = through.saturating_sub(after);
    if distance < max as u64 { distance as usize } else { max }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (last < through && count < limit),
        out matches Some(room) ==> room > 0 && room + count == limit,
))]
pub(super) fn link_room(last: u64, through: u64, count: usize, limit: usize) -> Option<usize> {
    if last < through && count < limit { Some(limit - count) } else { None }
}
