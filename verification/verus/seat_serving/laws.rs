// What a failed write does to the writer on its seat, through the shipped functions together.
use crate::mode::WriterMode;
use crate::phase::Phase;
use crate::view::Departure;
use vstd::prelude::*;

verus! {

/// An interrupted write keeps precisely the residency of the writer that failed.
fn recovery_keeps_the_resident_epoch<P, E, O: Copy, W>(
    seat: &mut Phase<P, E, O, W, WriterMode>, epoch: u64,
)
    requires old(seat).serving_spec() is Some,
{
    let before = seat.serving_epoch();
    seat.recover();
    let resident = seat.occupancy();
    let reported = resident.epoch();
    let holds = resident.holds(epoch);
    let releases = resident.releases(epoch);
    assert(reported == before);
    assert(holds == (before == Some(epoch)));
    assert(releases == (before != Some(epoch)));
}

/// A late failure after departure cannot undo redirection or reclaim a vacated seat.
fn recovery_after_departure<P, E, O: Copy, W>(
    seat: &mut Phase<P, E, O, W, WriterMode>, to: Departure, epoch: u64,
) {
    let _ = seat.depart(to);
    seat.recover();
    let left = seat.occupancy();
    let released = left.releases(epoch);
    let retrying = seat.recovering();
    assert(left is HandedOff <==> to is HandedOff);
    assert(released <==> to is Unseated);
    assert(!retrying);
}

/// An interrupted flush keeps the park in force and refuses a second park.
fn recovery_during_parking<P, E, O: Copy, W>(seat: &mut Phase<P, E, O, W, WriterMode>)
    requires old(seat).serving_spec() is Some, old(seat).admits_batches(),
{
    let first = seat.hold_batches();
    assert(first is Some);
    seat.recover();
    let parking = seat.parking();
    assert(parking);
    let again = seat.hold_batches();
    assert(again is None);
}

/// After a failed write no caller gets the writer to decide with, although it is still on its seat.
fn a_failed_writer_keeps_its_seat_and_decides_nothing<P, E, O: Copy, W>(seat: &mut Phase<P, E, O, W, WriterMode>)
    requires old(seat).serving_spec() is Some,
{
    seat.recover();
    let deciding = seat.serving_writer();
    assert(deciding is None);
    let there = seat.writer();
    assert(there is Some);
    let recovering = seat.recovering();
    assert(recovering);
}

/// A second failure keeps the same credential, prefix and admission state while decisions remain suspended.
fn repeated_failures_preserve_the_seat<P, E, O: Copy, W>(seat: &mut Phase<P, E, O, W, WriterMode>)
    requires old(seat).serving_spec() is Some,
    ensures
        final(seat).serving_spec() == old(seat).serving_spec(),
        final(seat).opened_spec() == old(seat).opened_spec(),
        final(seat).health_spec() == old(seat).health_spec(),
        final(seat).admits_batches() == old(seat).admits_batches(),
        !final(seat).decides(),
{
    let epoch = seat.serving_epoch();
    seat.recover();
    seat.recover();
    let after = seat.serving_epoch();
    assert(after == epoch);
    let recovering = seat.recovering();
    assert(recovering);
}

}
