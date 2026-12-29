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

/// Neither a queued write nor a full buffer permits a cut over an unsettled prefix.
fn an_unsettled_prefix_waits(gap: Gap, wrote: bool, due: bool)
    requires !gap.settled,
{
    let takes = takes_write(gap);
    let cuts = cuts_again(gap.control, gap.settled, wrote, due);
    assert(!takes && !cuts);
}

/// A writer that is asked to leave takes no more writes and begins no cut.
fn a_leaving_writer_begins_nothing(gap: Gap, wrote: bool, due: bool)
    requires gap.control,
{
    let takes = takes_write(gap);
    let cuts = cuts_again(gap.control, gap.settled, wrote, due);
    assert(!takes && !cuts);
}

}
