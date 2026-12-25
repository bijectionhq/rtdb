//! What the end of a restore attempt says to its caller.

use crate::{attempt_run::*, contract::Law};
use vstd::prelude::*;

verus! {

/// Where the private segment holds the record, no caller hears that nothing was restored or that there was nothing to do.
/// `Marked` is left out for a writer that has no answer to its seal: it sent no record, and an earlier writer of the attempt
/// would have left a segment that this one knows.
proof fn a_committed_record_is_never_told_as_refused<L, E>(known: Known, end: Result<Ended<L>, Refusal<E>>)
    requires
        <AttemptRun<E> as Law<Ask, Told<L, E>, Result<Ended<L>, Refusal<E>>>>::meets(known, end),
        !fenced_empty(),
        !unreserved(),
    ensures
        !(end matches Err(Refusal::Refused(_))),
        !(end matches Ok(Ended::Unchanged)),
        end matches Err(Refusal::Marked(_)) ==> known is Asked,
{
}

/// An attempt that is told as over left no mark without a record: the head is at its parked base again, or the restore
/// stands.
proof fn an_attempt_that_is_over_left_nothing_half_done<L, E>(known: Known, end: Result<Ended<L>, Refusal<E>>)
    requires
        <AttemptRun<E> as Law<Ask, Told<L, E>, Result<Ended<L>, Refusal<E>>>>::meets(known, end),
        !(end matches Err(Refusal::Open(_))),
        !(end matches Err(Refusal::Marked(_))),
    ensures
        returned() || recorded(),
{
}

}
