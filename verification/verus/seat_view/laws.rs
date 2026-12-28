// What the seat's phases say together, beside the machine of `phase::seat_step`.
use crate::occupancy::SeatOccupancy;
use crate::phase::{Health, Phase};
use vstd::prelude::*;

verus! {

/// A writer always stands over a ready prefix, and no fault is beside it.
proof fn a_writer_has_a_ready_prefix<P, E, O, W, M>(seat: Phase<P, E, O, W, M>)
    requires seat.serving() is Some,
    ensures seat.health_spec() is Ready, seat.health_spec().standing() is Some,
{
}

/// A residency that a departed seat held is released, and one that was handed off redirects instead. `left`, `epoch` and
/// `said` are what `Phase::depart` and `Phase::occupancy` ensure.
proof fn a_departed_seat_holds_no_epoch<P, E, O, W, M>(left: Phase<P, E, O, W, M>, said: SeatOccupancy, epoch: u64)
    requires
        left.serving() is None,
        left.serving() matches Some(e) ==> said == SeatOccupancy::Occupied(rtdb_storage_encoding::coord::WriterEpoch(e)),
        left.serving() is None ==> !(said is Occupied),
        said is HandedOff <==> left is HandedOff,
    ensures
        said matches SeatOccupancy::Occupied(held) ==> held.0 != epoch,
        !(left is HandedOff) ==> said is Vacated,
{
}

/// No writer starts beside a fault: only a vacant seat over a ready prefix takes one, and a regressed prefix is not ready.
proof fn no_writer_starts_over_a_fault<P, E, O, W, M>(seat: Phase<P, E, O, W, M>)
    requires seat.health_spec() is Regressed || seat.health_spec() is Unavailable || seat.health_spec() is Unloaded,
    ensures !seat.vacant_ready(), seat.serving() is None,
{
}

}
