//! What the rules of the log adapter say together.

use crate::adapter_step::{admission, batch_position, certified, may_change, readable, Admission};
use vstd::prelude::*;

verus! {

/// Every position that a batch gives a frame is one that a read may name.
fn a_batch_writes_only_readable_positions(first: u64, index: u64) -> (out: Option<u64>)
    ensures out matches Some(at) ==> first <= at && 0 < at,
{
    let at = batch_position(first, index);
    if let Some(at) = at {
        let held = readable(first, at);
        assert(held);
    }
    at
}

/// A batch of another log never makes the caller roll, since a roll does not change whose it is.
fn a_foreign_batch_never_rolls(same_epoch: bool, same_generation: bool) -> (out: Admission)
    ensures out is Refused,
{
    admission(false, same_epoch, same_generation)
}

/// Behind keepers, a request that changes a log leaves only under a certificate that states the writer's access (X-23).
fn only_a_writers_certificate_changes_a_hosted_log(states_writer: bool) -> (out: bool)
    ensures out <==> states_writer,
{
    may_change(certified(states_writer))
}

}
