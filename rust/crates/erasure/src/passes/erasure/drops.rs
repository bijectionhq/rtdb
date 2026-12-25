//! Whether the drop journal shows the frames that an erase covers destroyed, and otherwise what holds them.
//!
//! A frame is destroyed once its segment was dropped, its key destroyed and each lease on the key over. The frontier of the
//! journal says how far that holds without a gap.
//!
//! Verus area `covered_drops`.
#![allow(unexpected_cfgs)]

use rtdb_log::WitnessedDeadline;
use rtdb_reclaim_ledger::collection::{SegmentRetirement, SegmentRetirementState};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use super::extent::{self, Evidence};

/// What holds a frame that the journal does not show destroyed.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub(super) enum Held {
    /// A drop was sent, and the regions have not both acknowledged the key's tombstone.
    Tombstone,
    /// A drop is settled, and a lease on its key is not over.
    Lease,
    /// No drop accounts for the frame.
    Undropped,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// Whether a lease deadline is over.
pub(super) type Past = spec_fn(WitnessedDeadline) -> bool;

/// `expired` answers according to `past`.
pub(super) open spec fn judges_expiry<P: Fn(WitnessedDeadline) -> bool>(expired: P, past: Past) -> bool {
    forall|until: WitnessedDeadline, over: bool| #[trigger] call_ensures(expired, (until,), over) ==> over == past(until)
}

/// The segment starts at `through` or before, so it can hold a frame that the erase covers.
pub(super) open spec fn reaches(row: SegmentRetirement, through: u64) -> bool { row.extent.base <= through }

/// The drop was admitted, and nothing confirms it.
pub(super) open spec fn unconfirmed(row: SegmentRetirement) -> bool {
    !(row.state is Withdrawn) && !(row.state is Settled)
}

/// The drop is settled, and a copy of the key can still open a frame.
pub(super) open spec fn leased(row: SegmentRetirement, past: spec_fn(WitnessedDeadline) -> bool) -> bool {
    row.state matches SegmentRetirementState::Settled(until) && !past(until)
}

/// Why the frames up to `through` are held, over the first `count` rows.
pub(super) open spec fn explains<I>(
    held: Held, rows: Seq<(I, SegmentRetirement)>, count: int, through: u64, past: spec_fn(WitnessedDeadline) -> bool,
) -> bool {
    match held {
        Held::Tombstone => exists|i: int| 0 <= i < count && reaches((#[trigger] rows[i]).1, through) && unconfirmed(rows[i].1),
        Held::Lease => {
            &&& forall|i: int| 0 <= i < count && reaches((#[trigger] rows[i]).1, through) ==> !unconfirmed(rows[i].1)
            &&& exists|i: int| 0 <= i < count && reaches((#[trigger] rows[i]).1, through) && leased(rows[i].1, past)
        }
        Held::Undropped => forall|i: int| 0 <= i < count && reaches((#[trigger] rows[i]).1, through)
            ==> !unconfirmed(rows[i].1) && !leased(rows[i].1, past),
    }
}

}

/// Judges the frames at or below `through`, where the journal `rows` shows each frame below `frontier` destroyed. `expired` says
/// whether a lease is over.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        forall|until: WitnessedDeadline| #[trigger] call_requires(expired, (until,)),
    ensures
        out is Ok <==> through < frontier,
        out matches Err(held) ==> forall|past: Past| #[trigger] judges_expiry(expired, past)
            ==> explains(held, rows@, rows@.len() as int, through, past),
))]
pub(super) fn judge<I: Copy, P: Fn(WitnessedDeadline) -> bool>(
    through: u64, frontier: u64, rows: &[(I, SegmentRetirement)], expired: P,
) -> Result<(), Held> {
    if extent::destroyed(Evidence::Dropped { through, standing: frontier }).is_ok() { return Ok(()); }
    let mut held = Held::Undropped;
    let mut read = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            read <= rows@.len(),
            frontier <= through,
            !(held is Tombstone),
            forall|past: Past| #[trigger] judges_expiry(expired, past) ==> explains(held, rows@, read as int, through, past),
            forall|until: WitnessedDeadline| #[trigger] call_requires(expired, (until,)),
        decreases rows@.len() - read,
    ))]
    while read < rows.len() {
        let row = rows[read].1;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(rows@[read as int].1 == row); }
        if row.extent.base <= through {
            if row.state.pending() { return Err(Held::Tombstone); }
            if let SegmentRetirementState::Settled(until) = row.state {
                if !expired(until) { held = Held::Lease; }
            }
        }
        read += 1;
    }
    Err(held)
}
