//! What is still held when the keys of a segment go.

use crate::{contract::Law, puncture_run::*};
use vstd::prelude::*;

verus! {

/// A segment is dropped with a readable record in it only where no keeper stores it, or where the record is the newest
/// restore's.
proof fn a_dropped_segment_keeps_no_key<E>(span: Span, at: u64)
    requires
        <PunctureRun<E> as Law<Ask, Told<E>, Result<(), Refusal<E>>>>::meets(span, Ok(())),
        span.base <= at <= span.through,
    ensures
        archived(), key_gone(at) || restore_only() || nowhere(),
{
}

}
