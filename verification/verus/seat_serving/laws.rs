// What a failed write does to the writer on its seat, through the shipped functions together.
use crate::mode::WriterMode;
use crate::phase::Phase;
use crate::recovery_cause::RecoveryCause;
use vstd::prelude::*;

verus! {

/// After a failed write no caller gets the writer to decide with, although it is still on its seat.
fn a_failed_writer_keeps_its_seat_and_decides_nothing<P, E, O: Copy, W>(seat: &mut Phase<P, E, O, W, WriterMode>, cause: RecoveryCause)
    requires old(seat).serving() is Some,
{
    seat.recover(cause);
    let deciding = seat.serving_writer();
    assert(deciding is None);
    let there = seat.writer();
    assert(there is Some);
    let recovering = seat.recovering();
    assert(recovering);
}

/// A reservation that the head is owed is still the cause after every later failure, so its roll is never skipped.
fn a_later_failure_never_hides_a_reservation<P, E, O: Copy, W>(seat: &mut Phase<P, E, O, W, WriterMode>, later: RecoveryCause)
    requires
        old(seat).serving() is Some,
        old(seat).recovers_from() is None,
{
    seat.recover(RecoveryCause::Reservation);
    seat.recover(later);
    let cause = seat.recovery_cause();
    assert(cause == Some(RecoveryCause::Reservation));
}

}
