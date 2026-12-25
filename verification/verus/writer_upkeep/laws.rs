//! What the writer may rest on between submissions.

use crate::{attempt_error::AttemptError, upkeep_step::*};
use vstd::prelude::*;

verus! {

/// A batch that the log may hold is never told as refused, however often its error is passed on.
fn a_doubt_stays_a_doubt<A, S>(error: AttemptError<A, S>)
{
    let once = error.unresolved();
    let twice = once.unresolved();
    assert(!once.excludes() && !twice.excludes());
}

/// No segment ships twice, and one that failed waits behind each that was never sent, wherever they stand in the log.
fn a_failing_segment_holds_up_no_other(earlier: bool)
{
    let over = ships_before(Some(Shipped::Failed), Shipped::Never, earlier);
    let under = ships_before(Some(Shipped::Never), Shipped::Failed, earlier);
    assert(over && !under);
    let again = ships_before(None, Shipped::Settled, earlier);
    assert(!again);
}

/// A writer that is asked to leave takes no more writes and begins no cut.
fn a_leaving_writer_begins_nothing(gap: Gap, rolls: bool, wrote: bool, due: bool)
    requires gap.control,
{
    let takes = takes_write(gap);
    let cuts = cuts_again(gap.control, rolls, gap.settled, wrote, due);
    assert(!takes && !cuts);
}

}
