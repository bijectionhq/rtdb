// What the seat's phases say together, beside the machine of `phase::seat_step`.
use crate::occupancy::SeatOccupancy;
use crate::phase::{Health, Phase};
use crate::view::Departure;
use vstd::prelude::*;

verus! {

/// Residency and acknowledgement must see the same writer, including while a park holds batches.
fn residency_follows_the_serving_epoch<P, E, O, W, M>(seat: &Phase<P, E, O, W, M>, epoch: u64) {
    let serving = seat.serving_epoch();
    let said = seat.occupancy();
    let reported = said.epoch();
    let holds = said.holds(epoch);
    assert(reported == serving);
    assert(holds == (serving == Some(epoch)));
}

/// Both departures withdraw the writer, but only a handoff keeps the residency for redirection.
fn departure_releases_unless_handed_off<P, E, O: Copy, W, M>(
    seat: &mut Phase<P, E, O, W, M>, to: Departure, epoch: u64,
) {
    let before = seat.serving_epoch();
    let withdrawn = seat.depart(to);
    let opened = seat.opened_seat();
    let said = seat.occupancy();
    let reported = said.epoch();
    let releases = said.releases(epoch);
    assert(withdrawn is Some <==> before is Some);
    assert(opened is None);
    assert(reported is None);
    assert(releases <==> to is Unseated);
}

/// A writer always stands over a ready prefix, and no fault is beside it.
proof fn a_writer_has_a_ready_prefix<P, E, O, W, M>(seat: Phase<P, E, O, W, M>)
    requires seat.serving_spec() is Some,
    ensures seat.health_spec() is Ready, seat.health_spec().standing() is Some,
{
}

/// A residency that a departed seat held is released, and one that was handed off redirects instead. `left`, `epoch` and
/// `said` are what `Phase::depart` and `Phase::occupancy` ensure.
proof fn a_departed_seat_holds_no_epoch<P, E, O, W, M>(left: Phase<P, E, O, W, M>, said: SeatOccupancy, epoch: u64)
    requires
        left.serving_spec() is None,
        left.serving_spec() matches Some(e) ==> said == SeatOccupancy::Occupied(rtdb_storage_encoding::coord::WriterEpoch(e)),
        left.serving_spec() is None ==> !(said is Occupied),
        said is HandedOff <==> left is HandedOff,
    ensures
        said matches SeatOccupancy::Occupied(held) ==> held.0 != epoch,
        !(left is HandedOff) ==> said is Vacated,
{
}

/// No writer starts beside a fault: only a vacant seat over a ready prefix takes one, and a regressed prefix is not ready.
proof fn no_writer_starts_over_a_fault<P, E, O, W, M>(seat: Phase<P, E, O, W, M>)
    requires seat.health_spec() is Regressed || seat.health_spec() is Unavailable || seat.health_spec() is Unloaded,
    ensures !seat.vacant_ready(), seat.serving_spec() is None,
{
}

}
