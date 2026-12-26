//! How a decided member changes the hold of a waiting erase.
//!
//! `verification/verus/erase_hold` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: erase_path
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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: erase_path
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

// lean-link: erase_path = RTDB.Erase.Hold.decision
pub open spec fn decision_spec(may_erase: bool, decided: bool) -> Seen {
    if may_erase && decided { Seen::Erased } else { Seen::Other }
}

// lean-link: erase_path = RTDB.Erase.Hold.advance
pub open spec fn next_spec(hold: EraseHold, seen: Seen) -> EraseHold {
    match seen {
        Seen::Erased => EraseHold::Open,
        Seen::Other => hold,
        Seen::Pending { until: None } => EraseHold::UntilDecided,
        Seen::Pending { until: Some(until) } => match hold {
            EraseHold::UntilDecided => EraseHold::UntilDecided,
            EraseHold::Held { lapses_at } => if until < lapses_at { hold } else { EraseHold::Held { lapses_at: until } },
            EraseHold::Open => EraseHold::Held { lapses_at: until },
        },
    }
}

} // verus!

/// A missed read has no decision, even on an erase-capable request.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == decision_spec(may_erase, decided)))]
pub(super) fn decision(may_erase: bool, decided: bool) -> Seen {
    if decided && may_erase { Seen::Erased } else { Seen::Other }
}

/// A later refusal only extends the hold, and only a decided erase ends it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == next_spec(hold, seen)))]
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
