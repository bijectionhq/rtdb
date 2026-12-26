//! For whom an upload is claimed and until when, and how the position of an erase job stands in the id of its attempt.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The position that an attempt id carries: its low 64 bits.
pub(super) open spec fn position_in(id: u128) -> int {
    (id as int) % 0x1_0000_0000_0000_0000
}

}

/// The id of the attempt of the job at `position`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == position, position_in(out) == position,
))]
pub(super) const fn attempt_id(position: u64) -> u128 {
    position as u128
}

/// The position that the attempt `id` was made for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == position_in(id),
))]
pub(super) const fn attempt_position(id: u128) -> u64 {
    (id % 0x1_0000_0000_0000_0000) as u64
}

/// When a claim ends. A lease that a job renews gives the end in place of the one that the tag was made with.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        lease matches Some(end) ==> out == end,
        lease is None ==> out == own,
))]
pub(super) fn claim_end(lease: Option<u64>, own: u64) -> u64 {
    lease.unwrap_or(own)
}

/// The database that a claim stands under: the one that issued the erase job, and a writer's own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        issuer matches Some(database) ==> out == database,
        issuer is None ==> out == own,
))]
pub(super) fn claimed_under<T>(issuer: Option<T>, own: T) -> T {
    issuer.unwrap_or(own)
}

/// Whether a new tag keeps the names of its claims. An erase job does, so that a completed swap can release them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> issuer is None,
))]
pub(super) fn keeps_claims<T>(issuer: &Option<T>) -> bool {
    issuer.is_some()
}
