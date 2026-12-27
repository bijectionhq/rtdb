//! Which recorded decisions make a local writer again, and which orders its reconstruction refuses.
//!
//! `verification/verus/w30_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a restore does to the writer that it finds suspended.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Restored {
    Refused,
    /// The head stands, and the writer stays suspended.
    Unchanged,
    /// The history went back to the cap, and this marker is its head.
    Rewound(u64),
}

#[cfg(verus_keep_ghost)]
verus! {

/// The restore of a history whose head is `source` to `cap`. `rewind` is the marker that it appended, and whether it names the
/// immediate successor of the writer.
pub(super) open spec fn restoration(cap: u64, source: u64, rewind: Option<(u64, bool)>) -> Restored {
    match rewind {
        None => if source == cap { Restored::Unchanged } else { Restored::Refused },
        Some((marker, successor)) => if cap != source && source + 1 == marker && successor {
            Restored::Rewound(marker)
        } else {
            Restored::Refused
        },
    }
}

}

/// Whether the image has as many receipts as the journal has indexed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> records == indexed))]
pub(super) fn is_complete(records: usize, indexed: usize) -> bool {
    records == indexed
}

/// Whether the receipts, taken in their order, have the commitment of the journal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> found@ == committed@))]
pub(super) fn is_committed(found: &[u8; 32], committed: &[u8; 32]) -> bool {
    let same = *found == *committed;
    #[cfg(verus_keep_ghost)]
    proof! { assert(same == (found@ =~= committed@)); }
    same
}

/// Whether a position lies at or after the last decision that was replayed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> through <= at))]
pub(super) fn has_reached(through: u64, at: u64) -> bool {
    through <= at
}

/// Whether a resume can only repeat the last one: at its position, from the writer that it lifted and to the one that stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> through == at && stands && lifted))]
pub(super) fn repeats_lift(through: u64, at: u64, stands: bool, lifted: bool) -> bool {
    through == at && stands && lifted
}

/// Whether a resume lifts the live fence: it names the writer and the fence, does not go back, and gives the next epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bound && through <= at && successor))]
pub(super) fn lifts_fence(bound: bool, through: u64, at: u64, successor: bool) -> bool {
    bound && has_reached(through, at) && successor
}

/// Whether a restore was ordered under the live fence: the cap is at most the last decision, and the head that it displaced is
/// not before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bound && cap <= through <= source))]
pub(super) fn may_restore(bound: bool, through: u64, cap: u64, source: u64) -> bool {
    bound && cap <= through && through <= source
}

/// What the restore does. A rewind appends exactly one marker after the head that it displaced. Without a rewind the fence
/// authorized no later head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == restoration(cap, source, rewind)))]
pub(super) fn restored(cap: u64, source: u64, rewind: Option<(u64, bool)>) -> Restored {
    match rewind {
        None => if source == cap { Restored::Unchanged } else { Restored::Refused },
        Some((marker, successor)) => {
            if cap != source && source < u64::MAX && source + 1 == marker && successor {
                Restored::Rewound(marker)
            } else {
                Restored::Refused
            }
        }
    }
}
