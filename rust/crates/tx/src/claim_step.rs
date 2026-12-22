//! What time and later writes do to a session's claim.
//!
//! A claim read some row versions at one instant and the commit judges them at another. A version changes the claim if it
//! was written after the claim's cut (`written_after`), or if its valid time begins or ends between the two instants
//! (`crosses_boundary`). `verification/verus/claim_step` mounts this file; the link area `claim_step` proves `crosses`,
//! `boundary` and `later` equal to those of Lean `RTDB.Writer.SessionClaim`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `edge` lies after `start` and no later than `end`.
// lean-link: claim_step = RTDB.Writer.SessionClaim.crosses
pub open spec fn crosses(start: i64, end: i64, edge: i64) -> bool { start < edge && edge <= end }

/// A valid time that begins at `lower` and ends before `upper` begins or ends between the two instants.
// lean-link: claim_step = RTDB.Writer.SessionClaim.boundary
pub open spec fn boundary(start: i64, end: i64, lower: i64, upper: i64) -> bool {
    crosses(start, end, lower) || crosses(start, end, upper)
}

/// The version was written after the cut `(position, time)`: by its position where it has one, else by its system time.
// lean-link: claim_step = RTDB.Writer.SessionClaim.later
pub open spec fn later(position: u64, time: i64, written: Option<u64>, written_at: i64) -> bool {
    match written {
        Some(place) => position < place,
        None => time < written_at,
    }
}

} // verus!

/// Whether an end of the valid time `[lower, upper)` lies after `start` and no later than `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == boundary(start, end, lower, upper),
))]
pub fn crosses_boundary(start: i64, end: i64, lower: i64, upper: i64) -> bool {
    (start < lower && lower <= end) || (start < upper && upper <= end)
}

/// Whether a version at the log position `written` and the system time `written_at` came after the cut `(position, time)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == later(position, time, written, written_at),
))]
pub fn written_after(position: u64, time: i64, written: Option<u64>, written_at: i64) -> bool {
    match written {
        Some(place) => place > position,
        None => written_at > time,
    }
}
