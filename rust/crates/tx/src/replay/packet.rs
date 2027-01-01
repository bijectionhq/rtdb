//! Which packet a fold stands on next: a packet moves it only once every record of the packet is applied.
//!
//! `verification/verus/packet_turn` mounts this file.
//! `Committed::stand_on` checks the database and compares the cursor positions.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one acknowledged packet is to a fold.
#[derive(Clone, Copy)]
pub(super) enum Turn {
    /// Its last record is not applied yet, and neither is that of any packet after it.
    Later,
    /// The fold already stands past it.
    Behind,
    /// The fold moves to its end.
    Due,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn turned(last: u64, head: u64, stood: Option<u64>) -> Turn {
    if last > head {
        Turn::Later
    } else if let Some(at) = stood {
        if last < at { Turn::Behind } else { Turn::Due }
    } else {
        Turn::Due
    }
}

pub(super) open spec fn admitted(last: u64, head: u64, continues: Option<bool>) -> bool {
    last <= head && continues != Some(false)
}

} // verus!

/// What the packet that ends at `last` is to a fold whose head is `head` and that stands on a packet ending at `stood`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == turned(last, head, stood)))]
pub(super) fn turn(last: u64, head: u64, stood: Option<u64>) -> Turn {
    if last > head { return Turn::Later; }
    match stood {
        Some(at) => if last < at { Turn::Behind } else { Turn::Due },
        None => Turn::Due,
    }
}

/// Whether a fold whose head is `head` can stand on the packet that ends at `last`. `continues` says whether the packet
/// is the one the fold stands on or continues its chain, and is `None` where the fold stands on none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admitted(last, head, continues)))]
pub(super) fn admits(last: u64, head: u64, continues: Option<bool>) -> bool {
    if last > head { return false; }
    match continues {
        Some(nonretreating) => nonretreating,
        None => true,
    }
}

/// Whether the frame that the fold took at a position is the one its writer sealed there, by digest. A fold that holds no
/// digest for the position can't tell, so the answer is no.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (held matches Some(taken) && taken@ == sealed@),
))]
pub(super) fn holds(held: Option<[u8; 32]>, sealed: &[u8; 32]) -> bool {
    match held {
        Some(taken) => {
            let same = taken == *sealed;
            #[cfg(verus_keep_ghost)]
            proof! {
                if same { assert(taken@ =~= sealed@); }
            }
            same
        }
        None => false,
    }
}
