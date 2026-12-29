//! Tenure and residency read the epoch of the writer that the seat admitted.
use crate::occupancy::{SeatEpochs, SeatOccupancy};
use crate::opening_step::epoch_admitted;
use crate::coord::WriterEpoch;
use vstd::prelude::*;

verus! {

fn a_fresh_seat_accepts_any_epoch(epoch: u64) {
    let mut marks = SeatEpochs::fresh();
    let token = marks.seat(epoch);
    assert(token is Some);
    if let Some(seated) = token {
        let admitted = seated.epoch();
        assert(admitted == epoch);
    }
}

fn an_epoch_is_spent_once(epoch: u64, next: u64) {
    let mut marks = SeatEpochs::fresh();
    let first = marks.occupy(epoch);
    let second = marks.seat(next);
    assert(first && (second is Some <==> epoch < next));
}

fn refusal_leaves_the_next_epoch_available(epoch: u64, refused: u64, next: u64)
    requires refused <= epoch < next,
{
    let mut marks = SeatEpochs::fresh();
    let first = marks.occupy(epoch);
    let rejected = marks.seat(refused);
    let later = marks.seat(next);
    assert(first && rejected is None && later is Some);
}

fn the_held_epoch_is_the_reported_one(seat: SeatOccupancy, epoch: u64) {
    let owner = seat.epoch();
    let held = seat.holds(epoch);
    assert(held == (owner == Some(epoch)));
}

fn a_handoff_keeps_its_residency(epoch: u64) {
    let releases = SeatOccupancy::HandedOff.releases(epoch);
    let vacant = SeatOccupancy::Vacated.releases(epoch);
    assert(!releases && vacant);
}

fn only_an_unrelated_occupant_releases_a_writing_seat(held: u64, epoch: u64) {
    let seat = SeatOccupancy::Occupied(crate::coord::WriterEpoch(held));
    let releases = seat.releases(epoch);
    let holds = seat.holds(epoch);
    assert(releases == (held != epoch) && holds == !releases);
}

/// Resuming history permits equality with the lease, but starting a writer requires a fresh epoch.
fn resume_and_seat(mut marks: SeatEpochs, replayed: u64, lease: u64) {
    let previous = marks.served;
    if !epoch_admitted(replayed, lease) {
        assert(replayed > lease);
        return;
    }
    assert(replayed <= lease);
    let seated = marks.seat(lease);
    assert((seated is Some) <==> (previous is None || (previous matches Some(high) && high < lease)));
    if let Some(writer) = seated {
        let epoch = writer.epoch();
        assert(epoch == lease && replayed <= epoch);
        assert(marks.served == Some(epoch));
    } else {
        assert(marks.served == previous);
    }
}

/// A refused attempt cannot reopen an epoch the seat already served.
fn spent_epochs_stay_spent(first: u64, retry: u64, later: u64)
    requires retry <= first,
{
    let mut marks = SeatEpochs::fresh();
    let started = marks.seat(first);
    assert(started is Some);
    let refused = marks.seat(retry);
    assert(refused is None);
    let next = marks.seat(later);
    assert((next is Some) <==> first < later);
}

/// The occupied seat keeps exactly the residency of the credential it issued.
fn credential_identifies_residency(mut marks: SeatEpochs, lease: u64, resident: u64) {
    if let Some(writer) = marks.seat(lease) {
        let occupied = SeatOccupancy::Occupied(WriterEpoch(writer.epoch()));
        let held = occupied.holds(resident);
        let release = occupied.releases(resident);
        assert(held == (resident == lease));
        assert(release == !held);
    }
}

}
