#![allow(unexpected_cfgs)]

//! The residency verdicts over the writer seat's occupancy, checked by Verus (area `retained_watch_ack`).

use rtdb_value::coord::WriterEpoch;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the writer seat holds, as the node residency that seated it judges it: the one projection of
/// [`super::SeatPhase`] every residency verdict reads (`spec/writer.allium` `SeatOccupancy`). Every failure on the seat
/// ends in [`Self::Vacated`] or [`Self::HandedOff`], or keeps it [`Self::Occupied`] by a writer that retries its own
/// recovery.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum SeatOccupancy {
    /// A writer at this epoch holds the seat: serving, or recovering an interrupted write, which it retries in the
    /// background while it holds the seat.
    Occupied(WriterEpoch),
    /// An adapter handoff or a quarantine withdrew the writer: requests follow the successor the head names.
    HandedOff,
    /// No writer will append on this seat again without a fresh open: a fence, a failed roll or recovery, a park, a
    /// shutdown or an unseat withdrew it, or none was started.
    Vacated,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SeatOccupancy {
    /// Whether a writer at `epoch` holds the seat.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == match self { SeatOccupancy::Occupied(held) => held.0 == epoch, _ => false },
    ))]
    pub fn holds(self, epoch: u64) -> bool {
        match self {
            Self::Occupied(held) => held.0 == epoch,
            Self::HandedOff | Self::Vacated => false,
        }
    }

    /// Whether the residency holding this seat at `epoch` must release it: no writer at `epoch` holds it, and no
    /// adapter handoff left it redirecting to a successor.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == match self {
            SeatOccupancy::Occupied(held) => held.0 != epoch,
            SeatOccupancy::HandedOff => false,
            SeatOccupancy::Vacated => true,
        },
    ))]
    pub fn releases(self, epoch: u64) -> bool {
        match self {
            Self::Occupied(held) => held.0 != epoch,
            Self::HandedOff => false,
            Self::Vacated => true,
        }
    }
}
