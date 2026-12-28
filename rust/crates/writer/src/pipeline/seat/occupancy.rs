#![allow(unexpected_cfgs)]

//! The residency verdicts over the writer seat's occupancy, and the epochs it served, checked by Verus (area
//! `retained_watch_ack`).

use rtdb_storage_encoding::coord::WriterEpoch;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the writer seat holds, as the node residency that seated it judges it: the one projection of
/// [`super::SeatPhase`] every residency verdict reads (`spec/writer.allium` `SeatOccupancy`). Every failure on the seat
/// ends in [`Self::Vacated`] or [`Self::HandedOff`], or keeps it [`Self::Occupied`] by a writer that retries its own
/// recovery.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
    /// The epoch of the writer that holds the seat.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == match self { SeatOccupancy::Occupied(held) => Some(held.0), _ => None },
    ))]
    pub fn epoch(self) -> Option<u64> {
        match self {
            Self::Occupied(held) => Some(held.0),
            Self::HandedOff | Self::Vacated => None,
        }
    }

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

/// How far the fence of a move got that a writer sends to its own segment.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: seat_machine
pub enum FenceSent {
    NotSent,
    /// Sent or seen, and not confirmed. It can close the segment at any later time.
    Unconfirmed,
    Confirmed,
}

/// Whether the writer keeps its seat after an attempt to fence it for a move. `held` says that it still held the seat
/// then. A writer never stays on a segment that a fence may close, and an attempt that sent none costs the database
/// nothing (Lean `SuccessorCut.a_fence_that_may_land_leaves_no_writer`, `a_move_without_a_fence_keeps_its_writer`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match sent {
        FenceSent::NotSent => held,
        FenceSent::Unconfirmed => false,
        FenceSent::Confirmed => false,
    },
))]
// lean-link: seat_machine = RTDB.System.SuccessorCut.moveKeepsWriter
pub fn move_keeps_writer(sent: FenceSent, held: bool) -> bool {
    match sent {
        FenceSent::NotSent => held,
        FenceSent::Unconfirmed | FenceSent::Confirmed => false,
    }
}

/// Whether the end that a fence recovered can follow what the writer applied. A fence closes the segment at or above every
/// acknowledged record, so an end below `applied`, or one at `applied` that the applied history does not name, is of
/// another history. An end above it holds records whose outcome the writer never learned, which the successor replays.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (applied < fenced || applied == fenced && named),
))]
// lean-link: seat_machine = RTDB.System.SuccessorCut.fenceFollows
pub fn fence_follows(applied: u64, fenced: u64, named: bool) -> bool {
    applied < fenced || applied == fenced && named
}

/// The highest writer epoch this database's seat started serving. A writer starts only above it, so each epoch occupies
/// the seat at most once: the writer a withdrawal consumes is the only one that ever served its epoch, and the seat never
/// serves that epoch again. This is the seat's half of `RTDB.System.SuccessorCut.Final` (Verus `final_acknowledgement`).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: seat_machine
pub struct SeatEpochs {
    pub(super) served: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {
/// Whether a writer at `epoch` may start serving: it lies above every epoch the seat served.
// lean-link: seat_machine
pub(super) open spec fn epoch_admits(marks: SeatEpochs, epoch: u64) -> bool {
    match marks.served { Some(high) => high < epoch, None => true }
}

/// The mark after an attempt to start a writer at `epoch`.
// lean-link: seat_machine
pub(super) open spec fn epoch_occupied(marks: SeatEpochs, epoch: u64) -> SeatEpochs {
    if epoch_admits(marks, epoch) { SeatEpochs { served: Some(epoch) } } else { marks }
}

impl SeatEpochs {
    /// [`epoch_admits`] of this mark.
    pub(super) open spec fn admits(self, epoch: u64) -> bool { epoch_admits(self, epoch) }

    /// Whether `epoch` lies at or below the mark: a writer at it served here, or never may.
    pub(super) open spec fn spent(self, epoch: u64) -> bool {
        match self.served { Some(high) => epoch <= high, None => false }
    }

    /// [`epoch_occupied`] of this mark.
    pub(super) open spec fn occupied(self, epoch: u64) -> Self { epoch_occupied(self, epoch) }
}
}

/// The credential of a writer the seat started: only [`SeatEpochs::seat`] forms one, at an epoch the mark admitted and
/// then raised to. It is neither `Clone` nor `Copy`, so it moves with its [`super::phase::Occupant`]: the take that moves
/// the occupant out of the seat moves it out, and the put-back or withdrawal that consumes the occupant consumes it.
pub struct Seated {
    pub(super) epoch: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
impl Seated {
    /// The epoch the seat started this writer at.
    pub(super) open spec fn at(self) -> u64 {
        self.epoch
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Seated {
    /// The epoch the seat started this writer at.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.at(),
    ))]
    pub(crate) fn epoch(&self) -> u64 {
        self.epoch
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SeatEpochs {
    /// A seat that served no writer yet.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.served is None,
    ))]
    pub(crate) fn fresh() -> Self {
        Self { served: None }
    }

    /// Starts a writer at `epoch` when it lies above every epoch the seat served, raising the mark to it; refuses it
    /// otherwise and leaves the mark as it was.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == old(self).admits(epoch),
            *final(self) == old(self).occupied(epoch),
    ))]
    pub(crate) fn occupy(&mut self, epoch: u64) -> bool {
        if let Some(high) = self.served {
            if high >= epoch {
                return false;
            }
        }
        self.served = Some(epoch);
        true
    }

    /// The credential of a writer started at `epoch`, when the mark admits it ([`Self::occupy`]); none otherwise, with
    /// the mark as it was.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some == old(self).admits(epoch),
            out matches Some(seated) ==> seated.at() == epoch,
            *final(self) == old(self).occupied(epoch),
    ))]
    pub(crate) fn seat(&mut self, epoch: u64) -> Option<Seated> {
        if self.occupy(epoch) { Some(Seated { epoch }) } else { None }
    }
}
