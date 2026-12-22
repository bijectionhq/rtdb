#![allow(unexpected_cfgs)]

//! The residency verdicts over the writer seat's occupancy, and the epochs it served, checked by Verus (area
//! `retained_watch_ack`).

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

/// The highest writer epoch this database's seat started serving. A writer starts only above it, so each epoch occupies
/// the seat at most once: the writer a withdrawal consumes is the only one that ever served its epoch, and the seat never
/// serves that epoch again. This is the seat's half of `RTDB.System.SuccessorCut.Final` (Verus `final_acknowledgement`).
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct SeatEpochs {
    pub(super) served: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {
impl SeatEpochs {
    /// Whether a writer at `epoch` may start serving: it lies above every epoch the seat served.
    pub(super) open spec fn admits(self, epoch: u64) -> bool {
        match self.served { Some(high) => high < epoch, None => true }
    }

    /// Whether `epoch` lies at or below the mark: a writer at it served here, or never may.
    pub(super) open spec fn spent(self, epoch: u64) -> bool {
        match self.served { Some(high) => epoch <= high, None => false }
    }

    /// The mark after an attempt to start a writer at `epoch`.
    pub(super) open spec fn occupied(self, epoch: u64) -> Self {
        if self.admits(epoch) { SeatEpochs { served: Some(epoch) } } else { self }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SeatEpochs {
    /// A seat that served no writer yet.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.served is None,
    ))]
    pub fn fresh() -> Self {
        Self { served: None }
    }

    /// Starts a writer at `epoch` when it lies above every epoch the seat served, raising the mark to it; refuses it
    /// otherwise and leaves the mark as it was.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == old(self).admits(epoch),
            *final(self) == old(self).occupied(epoch),
    ))]
    pub fn occupy(&mut self, epoch: u64) -> bool {
        if let Some(high) = self.served {
            if high >= epoch {
                return false;
            }
        }
        self.served = Some(epoch);
        true
    }
}
