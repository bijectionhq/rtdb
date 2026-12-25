//! How a decided member changes the hold of a waiting erase.
//!
//! `verification/verus/erase_hold` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EraseHold {
    /// No erase is waiting: members may take the append-bound path.
    Open,
    /// An erase waits: the append-bound path is closed while the keeper-witnessed lower bound is below `lapses_at`, in microseconds.
    Held { lapses_at: i64 },
    /// An erase waits and its lapse could not be armed (past the timestamp range): held until an erase is decided.
    UntilDecided,
}

/// What a member says about waiting erases.
#[derive(Clone, Copy)]
pub enum Seen {
    /// An erase was refused until its stamp can be witnessed. `until` is when that wait ends, and `None` where no time says it.
    Pending { until: Option<i64> },
    /// An erase was decided.
    Erased,
    /// Anything else.
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn after(hold: EraseHold, seen: Seen) -> EraseHold {
    match seen {
        Seen::Erased => EraseHold::Open,
        Seen::Other => hold,
        Seen::Pending { until: None } => EraseHold::UntilDecided,
        Seen::Pending { until: Some(until) } => match hold {
            EraseHold::UntilDecided => EraseHold::UntilDecided,
            EraseHold::Held { lapses_at } if until < lapses_at => hold,
            _ => EraseHold::Held { lapses_at: until },
        },
    }
}

} // verus!

/// A later refusal only extends the hold, and only a decided erase ends it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == after(hold, seen)))]
pub(crate) fn next(hold: EraseHold, seen: Seen) -> EraseHold {
    match seen {
        Seen::Erased => EraseHold::Open,
        Seen::Other => hold,
        Seen::Pending { until: None } => EraseHold::UntilDecided,
        Seen::Pending { until: Some(until) } => match hold {
            EraseHold::UntilDecided => EraseHold::UntilDecided,
            EraseHold::Held { lapses_at } if until < lapses_at => hold,
            _ => EraseHold::Held { lapses_at: until },
        },
    }
}
