//! What the writer seat shows its database, and how it leaves a tenure.
//!
//! [`super::phase`] holds the machine of the writers. This file holds the rules of the prefix beside them: a writer always
//! stands over a ready prefix, a fault is sticky until the seat holds another health, and a phase is left only without its
//! writer. `verification/verus/seat_view` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::WriterEpoch;

use super::occupancy::{SeatEpochs, SeatOccupancy};
use super::phase::{Admits, Health, Occupant, Phase};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The phase without a writer that a seat is left for.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Departure {
    /// The database holds no seat any more.
    Unseated,
    /// A successor holds the seat, and requests follow it.
    HandedOff,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<P, E> Health<P, E> {
    /// The recovered prefix that is still there, also one that a fault left.
    pub(super) open spec fn standing(self) -> Option<P> {
        match self {
            Health::Unloaded => None,
            Health::Ready(prefix) => Some(prefix),
            Health::Regressed { prefix, .. } => prefix,
            Health::Unavailable(prefix) => prefix,
        }
    }
}

impl<P, E, O, W, M> Phase<P, E, O, W, M> {
    /// What a phase says of its prefix. A writer appends over a ready one, so its phase says nothing else.
    pub(super) open spec fn health_spec(self) -> Health<P, E> {
        match self {
            Phase::Unseated { prefix } => prefix,
            Phase::Vacant { prefix, .. } => prefix,
            Phase::Parked { prefix, .. } => prefix,
            Phase::HandedOff { prefix } => prefix,
            Phase::Writing { prefix, .. } => Health::Ready(prefix),
        }
    }

    /// The writer on the seat, with its mode and its credential.
    pub(super) open spec fn occupant_spec(self) -> Option<Occupant<W, O, M>> {
        match self {
            Phase::Writing { occupant, .. } => Some(occupant),
            _ => None,
        }
    }

    /// Whether the writer on the seat takes new batches.
    pub(super) open spec fn admits_batches(self) -> bool {
        self.occupant_spec() matches Some(occupant) && occupant.admits is Batches
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<P, E> Health<P, E> {
    /// The recovered prefix, also one that a fault left standing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some == self.standing() is Some,
            out matches Some(prefix) ==> self.standing() == Some(*prefix),
    ))]
    pub(crate) fn prefix(&self) -> Option<&P> {
        match self {
            Health::Unloaded => None,
            Health::Ready(prefix) => Some(prefix),
            Health::Regressed { prefix: Some(prefix), .. } => Some(prefix),
            Health::Regressed { prefix: None, .. } => None,
            Health::Unavailable(Some(prefix)) => Some(prefix),
            Health::Unavailable(None) => None,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<P, E, O, W, M> Phase<P, E, O, W, M> {
    /// The recovered prefix this database reads, also one a fault left standing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some == self.health_spec().standing() is Some,
            out matches Some(prefix) ==> self.health_spec().standing() == Some(*prefix),
    ))]
    pub(crate) fn prefix(&self) -> Option<&P> {
        match self {
            Phase::Writing { prefix, .. } => Some(prefix),
            Phase::Unseated { prefix } => prefix.prefix(),
            Phase::Vacant { prefix, .. } => prefix.prefix(),
            Phase::Parked { prefix, .. } => prefix.prefix(),
            Phase::HandedOff { prefix } => prefix.prefix(),
        }
    }

    /// The prefix, while it is a ready one: a writer's, or a reader's no fault left behind.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some == self.health_spec() is Ready,
            out matches Some(prefix) ==> self.health_spec() == Health::<P, E>::Ready(*prefix),
    ))]
    pub(crate) fn ready(&self) -> Option<&P> {
        match self {
            Phase::Writing { prefix, .. } => Some(prefix),
            Phase::Unseated { prefix: Health::Ready(prefix) } => Some(prefix),
            Phase::Vacant { prefix: Health::Ready(prefix), .. } => Some(prefix),
            Phase::Parked { prefix: Health::Ready(prefix), .. } => Some(prefix),
            Phase::HandedOff { prefix: Health::Ready(prefix) } => Some(prefix),
            _ => None,
        }
    }

    /// The fault a regressed log left: sticky until the database is opened afresh.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some == self.health_spec() is Regressed,
            out matches Some(error) ==> match self.health_spec() {
                Health::Regressed { error: regressed_error, .. } => regressed_error == *error,
                _ => false,
            },
    ))]
    pub(crate) fn regressed(&self) -> Option<&E> {
        match self {
            Phase::Unseated { prefix: Health::Regressed { error, .. } } => Some(error),
            Phase::Vacant { prefix: Health::Regressed { error, .. }, .. } => Some(error),
            Phase::Parked { prefix: Health::Regressed { error, .. }, .. } => Some(error),
            Phase::HandedOff { prefix: Health::Regressed { error, .. } } => Some(error),
            _ => None,
        }
    }

    /// The writer on this seat with its mode, serving or recovering.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some == self.serving() is Some,
            out matches Some(occupant) ==> self.occupant_spec() == Some(*occupant),
    ))]
    pub(crate) fn occupant(&self) -> Option<&Occupant<W, O, M>> {
        match self {
            Phase::Writing { occupant, .. } => Some(occupant),
            _ => None,
        }
    }

    /// The seat's occupancy: the only place a phase is judged for residency. The epoch is the one of the credential that the
    /// writer was started under.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            self.serving() matches Some(epoch) ==> out == SeatOccupancy::Occupied(WriterEpoch(epoch)),
            self.serving() is None ==> !(out is Occupied),
            out is HandedOff <==> *self is HandedOff,
    ))]
    pub(crate) fn occupancy(&self) -> SeatOccupancy {
        match self {
            Phase::Writing { occupant, .. } => SeatOccupancy::Occupied(WriterEpoch(occupant.seated.epoch())),
            Phase::HandedOff { .. } => SeatOccupancy::HandedOff,
            Phase::Unseated { .. } => SeatOccupancy::Vacated,
            Phase::Vacant { .. } => SeatOccupancy::Vacated,
            Phase::Parked { .. } => SeatOccupancy::Vacated,
        }
    }

    /// Unseating a former writer never makes it a pure reader.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out <==> (*self is Unseated) && (epochs.served is None),
    ))]
    pub(super) fn pure_reader(&self, epochs: &SeatEpochs) -> bool {
        match self {
            Phase::Unseated { .. } => epochs.served.is_none(),
            _ => false,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (*self is HandedOff),
    ))]
    pub(crate) fn handed_off(&self) -> bool {
        match self {
            Phase::HandedOff { .. } => true,
            _ => false,
        }
    }

    /// Whether a park is flushing this seat: its writer is there and takes no new batch.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self.serving() is Some && !self.admits_batches()),
    ))]
    pub(crate) fn parking(&self) -> bool {
        match self {
            Phase::Writing { occupant, .. } => match occupant.admits {
                Admits::Batches => false,
                Admits::NothingWhileParking => true,
            },
            _ => false,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<P, E, O: Copy, W, M> Phase<P, E, O, W, M> {
    /// Installs `prefix` as the ready prefix, keeping any writer on it and the seat as it is.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).health_spec() == Health::<P, E>::Ready(prefix),
            final(self).occupant_spec() == old(self).occupant_spec(),
            final(self).opened_spec() == old(self).opened_spec(),
            *final(self) is Parked <==> *old(self) is Parked,
            *final(self) is HandedOff <==> *old(self) is HandedOff,
    ))]
    pub(crate) fn install(&mut self, prefix: P) {
        *self = match self.take() {
            Phase::Writing { prefix: _, occupant } => Phase::Writing { prefix, occupant },
            Phase::Unseated { prefix: _ } => Phase::Unseated { prefix: Health::Ready(prefix) },
            Phase::Vacant { prefix: _, opened } => Phase::Vacant { prefix: Health::Ready(prefix), opened },
            Phase::Parked { prefix: _, opened } => Phase::Parked { prefix: Health::Ready(prefix), opened },
            Phase::HandedOff { prefix: _ } => Phase::HandedOff { prefix: Health::Ready(prefix) },
        };
    }

    /// Records `health` as what the seat holds of its prefix. No writer stands over it: a writer still here is dropped with
    /// its prefix, so a seat never serves past a fault.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).health_spec() == health,
            final(self).serving() is None,
            final(self).opened_spec() == old(self).opened_spec(),
            *final(self) is Parked <==> *old(self) is Parked,
            *final(self) is HandedOff <==> *old(self) is HandedOff,
    ))]
    pub(crate) fn hold(&mut self, health: Health<P, E>) {
        *self = match self.take() {
            Phase::Writing { prefix: _, occupant } => Phase::Vacant { prefix: health, opened: occupant.opened },
            Phase::Unseated { prefix: _ } => Phase::Unseated { prefix: health },
            Phase::Vacant { prefix: _, opened } => Phase::Vacant { prefix: health, opened },
            Phase::Parked { prefix: _, opened } => Phase::Parked { prefix: health, opened },
            Phase::HandedOff { prefix: _ } => Phase::HandedOff { prefix: health },
        };
    }

    /// Opens the seat a won head names, keeping what this database holds of its prefix. A seat with a writer on it is refused
    /// and stays as it was, so no open takes a seat from its own writer.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Ok <==> old(self).serving() is None,
            out is Err ==> *final(self) == *old(self),
            out is Ok ==> {
                &&& *final(self) is Vacant
                &&& final(self).opened_spec() == Some(opened)
                &&& final(self).health_spec() == old(self).health_spec()
            },
    ))]
    pub(crate) fn reopen(&mut self, opened: O) -> Result<(), ()> {
        let prefix = match self.take() {
            Phase::Writing { prefix, occupant } => {
                *self = Phase::Writing { prefix, occupant };
                return Err(());
            }
            Phase::Unseated { prefix } => prefix,
            Phase::Vacant { prefix, .. } => prefix,
            Phase::Parked { prefix, .. } => prefix,
            Phase::HandedOff { prefix } => prefix,
        };
        *self = Phase::Vacant { prefix, opened };
        Ok(())
    }

    /// Leaves the seat for a phase with no writer and no opened seat, and hands the writer back for its withdrawal. The
    /// prefix stays readable as it was.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == old(self).occupant_spec(),
            final(self).serving() is None,
            final(self).opened_spec() is None,
            final(self).health_spec() == old(self).health_spec(),
            *final(self) is HandedOff <==> to is HandedOff,
    ))]
    pub(crate) fn depart(&mut self, to: Departure) -> Option<Occupant<W, O, M>> {
        let (prefix, left) = match self.take() {
            Phase::Writing { prefix, occupant } => (Health::Ready(prefix), Some(occupant)),
            Phase::Unseated { prefix } => (prefix, None),
            Phase::Vacant { prefix, .. } => (prefix, None),
            Phase::Parked { prefix, .. } => (prefix, None),
            Phase::HandedOff { prefix } => (prefix, None),
        };
        *self = match to {
            Departure::Unseated => Phase::Unseated { prefix },
            Departure::HandedOff => Phase::HandedOff { prefix },
        };
        left
    }

    /// Starts a park of the writer on the seat: it takes no new batch from here on. A seat without a writer, or one that a
    /// park holds already, starts none and stays as it was.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some <==> old(self).admits_batches(),
            out is Some ==> out == old(self).opened_spec() && !final(self).admits_batches(),
            out is None ==> *final(self) == *old(self),
            final(self).serving() == old(self).serving(),
            final(self).opened_spec() == old(self).opened_spec(),
            final(self).health_spec() == old(self).health_spec(),
    ))]
    pub(crate) fn hold_batches(&mut self) -> Option<O> {
        match self.take() {
            Phase::Writing { prefix, occupant } => match occupant.admits {
                Admits::Batches => {
                    let Occupant { writer, opened, mode, admits: _, seated } = occupant;
                    let occupant = Occupant { writer, opened, mode, admits: Admits::NothingWhileParking, seated };
                    *self = Phase::Writing { prefix, occupant };
                    Some(opened)
                }
                Admits::NothingWhileParking => {
                    *self = Phase::Writing { prefix, occupant };
                    None
                }
            },
            other => {
                *self = other;
                None
            }
        }
    }

    /// Ends the park that [`Self::hold_batches`] started. A writer that is still on the seat takes batches again. The seat is
    /// parked only once a fence withdrew its writer (`fenced`).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).serving() == old(self).serving(),
            final(self).opened_spec() == old(self).opened_spec(),
            final(self).health_spec() == old(self).health_spec(),
            old(self).serving() is Some ==> final(self).admits_batches(),
            *final(self) is Parked <==> *old(self) is Parked || (fenced && *old(self) is Vacant),
            *final(self) is HandedOff <==> *old(self) is HandedOff,
    ))]
    pub(crate) fn end_parking(&mut self, fenced: bool) {
        *self = match self.take() {
            Phase::Writing { prefix, occupant } => {
                let Occupant { writer, opened, mode, admits: _, seated } = occupant;
                Phase::Writing { prefix, occupant: Occupant { writer, opened, mode, admits: Admits::Batches, seated } }
            }
            Phase::Vacant { prefix, opened } => {
                if fenced { Phase::Parked { prefix, opened } } else { Phase::Vacant { prefix, opened } }
            }
            other => other,
        };
    }
}
