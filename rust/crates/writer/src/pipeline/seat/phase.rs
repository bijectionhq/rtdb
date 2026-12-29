#![allow(unexpected_cfgs)]

//! The writer seat's lifecycle, checked by Verus (area `retained_watch_ack`). [`Phase`] is the seat itself, generic in
//! what it holds, and its four writer transitions ([`Phase::start`], [`Phase::vacate`], [`Phase::take_out`],
//! [`Phase::put_back`]) each ensure one step of the seat machine [`seat_step`]: the machine the proofs reason about
//! (`final_acknowledgement`, Lean `RTDB.System.SuccessorCut.Seat.step`) is this code, not a model of it. A writer on the
//! seat carries the [`Seated`] credential [`SeatEpochs::seat`] formed, so the epoch the machine sees serving is the one
//! the mark admitted.

use super::occupancy::{SeatEpochs, Seated};
#[cfg(verus_keep_ghost)]
use super::occupancy::{epoch_admits, epoch_occupied};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a writer admits while its seat is not parking.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Admits {
    Batches,
    /// A park is flushing this seat: admission refuses new batches until it returns.
    NothingWhileParking,
}

/// The prefix a phase without a writer holds of its log.
pub enum Health<P, E> {
    Unloaded,
    Ready(P),
    Regressed { error: E, prefix: Option<P> },
    Unavailable(Option<P>),
}

/// A writer on the seat it opened, apart from the prefix it appends over. `M` is whether it serves, and under which
/// token, or recovers: the seat machine does not read it.
pub struct Occupant<W, O, M> {
    pub writer: W,
    pub opened: O,
    pub mode: M,
    pub admits: Admits,
    /// The credential the seat started this writer under.
    pub seated: Seated,
}

/// The writer seat's lifecycle. A writer exists only on the seat it opened and over a recovered prefix; a phase with no
/// writer holds whatever its [`Health`] says of the prefix. Every transition swaps the whole phase.
pub enum Phase<P, E, O, W, M> {
    /// No seat this database opened: a reader, or a writer whose seat was sealed, moved or abandoned.
    Unseated { prefix: Health<P, E> },
    /// The seat this database opened with no writer on it: the open has not started its writer yet, or a fence, a
    /// failure or a shutdown withdrew it.
    Vacant { prefix: Health<P, E>, opened: O },
    /// A writer appending over its recovered prefix on the seat it opened.
    Writing { prefix: P, occupant: Occupant<W, O, M> },
    /// A park's fence withdrew the writer; the head is sealed next.
    Parked { prefix: Health<P, E>, opened: O },
    /// An adapter handoff or a quarantine withdrew the writer until the next open.
    HandedOff { prefix: Health<P, E> },
}

#[cfg(verus_keep_ghost)]
verus! {

/// What the seat does with its writers. `Occupy(epoch)` is [`Phase::start`] admitted; `Withdraw` is [`Phase::vacate`]
/// and every path through it; `Take` is [`Phase::take_out`], which moves the occupant out of the seat; `Reoccupy(epoch,
/// fits)` is [`Phase::put_back`] of the occupant taken at `epoch`, which puts it back (`fits`) or hands it back for
/// withdrawal; `Ack(through, epoch)` is `append.rs` `acknowledge_publication` of a confirmed group ending at `through`
/// under `epoch` on the writer the seat serves, whose epoch it reads through [`Phase::serving_epoch`].
// lean-link: seat_machine
pub enum SeatEvent {
    Occupy(u64),
    Withdraw,
    Take,
    Reoccupy(u64, bool),
    Ack(u64, u64),
}

/// The seat as the events see it: the epoch mark, the epoch of the writer serving on it, and the epochs of the
/// occupants taken out of it. A taken [`Occupant`] is a moved Rust value with its [`Seated`] credential, and
/// [`Phase::put_back`] or its withdrawal consumes it: a linear token that puts its writer back at most once.
pub type SeatModel = (SeatEpochs, Option<u64>, ISet<u64>);

/// A database's seat before its first writer.
pub(crate) open spec fn seat_fresh() -> SeatModel {
    (SeatEpochs { served: None }, None, ISet::empty())
}

/// The seat after one event.
// lean-link: seat_machine = RTDB.System.SuccessorCut.Seat.step
pub(crate) open spec fn seat_step(s: (SeatEpochs, Option<u64>, ISet<u64>), ev: SeatEvent) -> (SeatEpochs, Option<u64>, ISet<u64>) {
    let (marks, serving, held) = s;
    match ev {
        SeatEvent::Occupy(e) => if serving is None && epoch_admits(marks, e) { (epoch_occupied(marks, e), Some(e), held) } else { s },
        SeatEvent::Withdraw => (marks, None, held),
        SeatEvent::Take => match serving {
            Some(e) => (marks, None, ISet::new(|x: u64| x == e || held.contains(x))),
            None => s,
        },
        SeatEvent::Reoccupy(e, fits) => if held.contains(e) {
            (marks, if fits && serving is None { Some(e) } else { serving }, ISet::new(|x: u64| x != e && held.contains(x)))
        } else {
            s
        },
        SeatEvent::Ack(_, _) => s,
    }
}

/// The acknowledgement step an event takes on the seat it meets: an `Ack` of a group ending at `through` under `epoch`,
/// seen by the seat serving under its `serving` epoch; any other event a step under no epoch. Production's
/// `Confirmed::acknowledge` moves the writer's end by `ack_move` of exactly this step (Lean `SeatEvent.ackStep`, link
/// area `seat_machine`).
// lean-link: seat_machine = RTDB.System.SuccessorCut.SeatEvent.ackStep
pub open spec fn ack_step(s: (SeatEpochs, Option<u64>, ISet<u64>), ev: SeatEvent) -> (Option<u64>, (u64, u64)) {
    let (marks, serving, held) = s;
    match ev {
        SeatEvent::Ack(through, epoch) => (serving, (through, epoch)),
        _ => (None, (0, 0)),
    }
}

impl<P, E, O, W, M> Phase<P, E, O, W, M> {
    /// The epoch of the writer serving on the seat: the one its credential names.
    pub(crate) open spec fn serving_spec(self) -> Option<u64> {
        match self {
            Phase::Writing { occupant, .. } => Some(occupant.seated.at()),
            _ => None,
        }
    }

    #[cfg(not(feature = "verus"))]
    pub(crate) open spec fn serving(self) -> Option<u64> {
        self.serving_spec()
    }

    /// The seat this database opened, while it holds one.
    pub(crate) open spec fn opened_spec(self) -> Option<O> {
        match self {
            Phase::Vacant { opened, .. } => Some(opened),
            Phase::Parked { opened, .. } => Some(opened),
            Phase::Writing { occupant, .. } => Some(occupant.opened),
            _ => None,
        }
    }

    /// The opened seat with no writer, over a ready prefix: the only phase a writer starts on or is put back on.
    pub(crate) open spec fn vacant_ready(self) -> bool {
        self matches Phase::Vacant { prefix: Health::Ready(_), .. }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<P, E> Health<P, E> {
    /// The ready prefix, leaving nothing loaded in its place; any other health as it was.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            self matches Health::Ready(prefix) ==> out == (Some(prefix), Health::<P, E>::Unloaded),
            !(self is Ready) ==> out == (None::<P>, self),
    ))]
    pub fn split_ready(self) -> (Option<P>, Self) {
        match self {
            Health::Ready(prefix) => (Some(prefix), Health::Unloaded),
            other => (None, other),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<P, E, O, W, M> Phase<P, E, O, W, M> {
    /// `Ack`: the epoch the seat serves under, read off the credential of the writer on it. `append.rs`
    /// `acknowledge_publication` hands exactly this to `ConfirmedNow::acknowledge`, so an acknowledgement step sees the
    /// seat's own `serving` (Lean `SeatEvent.ackStep`), and reading it leaves the seat as it was (`seat_step` of `Ack`).
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.serving_spec(),
    ))]
    pub(crate) fn serving_epoch(&self) -> Option<u64> {
        match self {
            Phase::Writing { occupant, .. } => Some(occupant.seated.epoch()),
            _ => None,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<P, E, O: Copy, W, M> Phase<P, E, O, W, M> {
    /// The seat this database opened, while it holds one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.opened_spec(),
    ))]
    pub(crate) fn opened_seat(&self) -> Option<O> {
        match self {
            Phase::Vacant { opened, .. } => Some(*opened),
            Phase::Parked { opened, .. } => Some(*opened),
            Phase::Writing { occupant, .. } => Some(occupant.opened),
            Phase::Unseated { .. } => None,
            Phase::HandedOff { .. } => None,
        }
    }

    /// Takes the phase whole, leaving the writer-less phase with no prefix over the same seat in its place. A seat that was
    /// handed off stays handed off.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == *old(self),
            final(self).serving_spec() is None,
            !final(self).vacant_ready(),
            final(self).opened_spec() == old(self).opened_spec(),
            *final(self) is HandedOff <==> *old(self) is HandedOff,
    ))]
    pub(crate) fn take(&mut self) -> Self {
        let mut left = match self.opened_seat() {
            Some(opened) => Phase::Vacant { prefix: Health::Unloaded, opened },
            None => match self {
                Phase::HandedOff { .. } => Phase::HandedOff { prefix: Health::Unloaded },
                _ => Phase::Unseated { prefix: Health::Unloaded },
            },
        };
        core::mem::swap(self, &mut left);
        left
    }

    /// The ready prefix a writer-less phase holds, taken out with nothing loaded in its place; a writing phase as it
    /// was.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.1.serving_spec() == self.serving_spec(),
            out.1.opened_spec() == self.opened_spec(),
            out.1 is Vacant <==> self is Vacant,
            out.1 is Parked <==> self is Parked,
            out.1 is HandedOff <==> self is HandedOff,
            out.0 is Some ==> self.serving_spec() is None,
    ))]
    fn without_ready(self) -> (Option<P>, Self) {
        match self {
            Phase::Unseated { prefix } => {
                let (ready, prefix) = prefix.split_ready();
                (ready, Phase::Unseated { prefix })
            }
            Phase::Vacant { prefix, opened } => {
                let (ready, prefix) = prefix.split_ready();
                (ready, Phase::Vacant { prefix, opened })
            }
            Phase::Parked { prefix, opened } => {
                let (ready, prefix) = prefix.split_ready();
                (ready, Phase::Parked { prefix, opened })
            }
            Phase::HandedOff { prefix } => {
                let (ready, prefix) = prefix.split_ready();
                (ready, Phase::HandedOff { prefix })
            }
            writing => (None, writing),
        }
    }

    /// Starts the writer `writer` in `mode` on the vacant seat this database opened, over its ready prefix, when the
    /// caller admitted its token over that prefix (`admitted`) and `epoch` lies above every epoch the seat served: the
    /// credential is formed only then ([`SeatEpochs::seat`]), so a refused token spends no epoch. Otherwise the seat and
    /// the mark stay as they were and the writer is handed back. An epoch serves here at most once.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Ok <==> (admitted && old(self).vacant_ready() && old(epochs).admits(epoch)),
            out is Ok ==> forall|held: ISet<u64>|
                #[trigger] seat_step((*old(epochs), old(self).serving_spec(), held), SeatEvent::Occupy(epoch))
                    == (*final(epochs), final(self).serving_spec(), held),
            out is Err ==> *final(epochs) == *old(epochs) && final(self).serving_spec() == old(self).serving_spec(),
    ))]
    pub(crate) fn start(&mut self, writer: W, mode: M, epoch: u64, epochs: &mut SeatEpochs, admitted: bool) -> Result<(), W> {
        if !admitted {
            return Err(writer);
        }
        match self.take() {
            Phase::Vacant { prefix: Health::Ready(prefix), opened } => match epochs.seat(epoch) {
                Some(seated) => {
                    *self = Phase::Writing {
                        prefix,
                        occupant: Occupant { writer, opened, mode, admits: Admits::Batches, seated },
                    };
                    Ok(())
                }
                None => {
                    *self = Phase::Vacant { prefix: Health::Ready(prefix), opened };
                    Err(writer)
                }
            },
            other => {
                *self = other;
                Err(writer)
            }
        }
    }

    /// Withdraws the writer, if one is on the seat: the seat stays opened and vacant, its prefix ready. The occupant is
    /// handed back for its pipeline to be withdrawn; its credential goes with it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is None <==> old(self).serving_spec() is None,
            out matches Some(o) ==> old(self).serving_spec() == Some(o.seated.at()),
            forall|marks: SeatEpochs, held: ISet<u64>|
                #[trigger] seat_step((marks, old(self).serving_spec(), held), SeatEvent::Withdraw)
                    == (marks, final(self).serving_spec(), held),
    ))]
    pub(crate) fn vacate(&mut self) -> Option<Occupant<W, O, M>> {
        match self.take() {
            Phase::Writing { prefix, occupant } => {
                *self = Phase::Vacant { prefix: Health::Ready(prefix), opened: occupant.opened };
                Some(occupant)
            }
            other => {
                *self = other;
                None
            }
        }
    }

    /// Takes the prefix, and the writer with it, for a replay or an apply that may leave none: the occupant moves out
    /// with its credential, and what is not put back ([`Self::put_back`]) is dropped together.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.1 is Some <==> old(self).serving_spec() is Some,
            out.1 matches Some(o) ==> old(self).serving_spec() == Some(o.seated.at()),
            final(self).serving_spec() is None,
            forall|marks: SeatEpochs, held: ISet<u64>|
                #[trigger] seat_step((marks, old(self).serving_spec(), held), SeatEvent::Take) == (marks, final(self).serving_spec(),
                    match out.1 { Some(o) => ISet::new(|x: u64| x == o.seated.at() || held.contains(x)), None => held }),
    ))]
    pub(crate) fn take_out(&mut self) -> (Option<P>, Option<Occupant<W, O, M>>) {
        match self.take() {
            Phase::Writing { prefix, occupant } => (Some(prefix), Some(occupant)),
            other => {
                let (ready, rest) = other.without_ready();
                *self = rest;
                (ready, None)
            }
        }
    }

    /// Puts back the occupant [`Self::take_out`] took, over the ready prefix installed since, when the seat is still the
    /// vacant one it opened (`same`, the caller's comparison of the occupant's opened seat with this one's). Otherwise
    /// the occupant is handed back for withdrawal. Either way its credential leaves the taken set.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is None <==> (same && old(self).vacant_ready()),
            out is None ==> old(self).serving_spec() is None,
            forall|marks: SeatEpochs, held: ISet<u64>| held.contains(occupant.seated.at()) ==>
                #[trigger] seat_step((marks, old(self).serving_spec(), held),
                    SeatEvent::Reoccupy(occupant.seated.at(), out is None))
                    == (marks, final(self).serving_spec(),
                        ISet::new(|x: u64| x != occupant.seated.at() && held.contains(x))),
    ))]
    pub(crate) fn put_back(&mut self, occupant: Occupant<W, O, M>, same: bool) -> Option<Occupant<W, O, M>> {
        if !same {
            return Some(occupant);
        }
        match self.take() {
            Phase::Vacant { prefix: Health::Ready(prefix), opened: _ } => {
                *self = Phase::Writing { prefix, occupant };
                None
            }
            other => {
                *self = other;
                Some(occupant)
            }
        }
    }
}
