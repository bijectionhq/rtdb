//! Tenure and residency read the epoch of the writer that the seat admitted.
use crate::occupancy::{SeatEpochs, SeatOccupancy};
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

}
