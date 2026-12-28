//! What an ended feed and the restore cut say about a retained cursor.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the end of a feed is told to a reader.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Ending {
    /// The feed was of another database.
    Replaced,
    /// The floor does not lie above the cursor, so nothing after it was collected.
    Refused,
    Collected,
    Invalidated,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn ended_as(same: bool, retired: Option<u64>, after: u64) -> Ending {
    if !same {
        Ending::Replaced
    } else {
        match retired {
            Some(floor) => if floor <= after { Ending::Refused } else { Ending::Collected },
            None => Ending::Invalidated,
        }
    }
}
}

/// Whether a restore states the time of a cut that it does not have.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> cap == 0 && timed))]
pub fn times_no_cut(cap: u64, timed: bool) -> bool {
    cap == 0 && timed
}

/// What the end of a feed says to a reader at `after`. `retired` is the floor of a collected prefix, where the end states one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == ended_as(same, retired, after),
        out is Replaced <==> !same,
))]
pub fn ending(same: bool, retired: Option<u64>, after: u64) -> Ending {
    if !same {
        return Ending::Replaced;
    }
    match retired {
        Some(floor) => if floor <= after { Ending::Refused } else { Ending::Collected },
        None => Ending::Invalidated,
    }
}
