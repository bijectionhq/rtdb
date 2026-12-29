// What a failed write does to the writer on its seat, through the shipped functions together.
use crate::mode::WriterMode;
use crate::phase::Phase;
use vstd::prelude::*;

verus! {

/// After a failed write no caller gets the writer to decide with, although it is still on its seat.
fn a_failed_writer_keeps_its_seat_and_decides_nothing<P, E, O: Copy, W>(seat: &mut Phase<P, E, O, W, WriterMode>)
    requires old(seat).serving() is Some,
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
    requires old(seat).serving() is Some,
    ensures
        final(seat).serving() == old(seat).serving(),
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
