//! Boundaries of a journal batch, its held tip and a reader's settled prefix.

use crate::held_copies_w42_step::visible_through;
use crate::local_w42_step::{Failure, failed, held_at, position, spans};
use vstd::prelude::*;

verus! {

/// Every enumerated record in an admitted batch satisfies the ordinal precondition.
proof fn batch_positions_fit(start: u64, count: u64, through: u64, index: u64)
    requires spans(start, count, through), index < count,
    ensures
        start + index < u64::MAX,
        start < position(start, index) <= through,
        position(start, index) == through <==> index + 1 == count,
{
}

/// A receipt for the tip of a nonempty batch can name only the final record.
proof fn held_tip_is_last(start: u64, count: u64, through: u64, index: u64, at: u64)
    requires
        spans(start, count, through),
        index < count,
        at == position(start, index),
        held_at(true, through, at),
    ensures index + 1 == count,
{
}

/// The failure of a fresh delivery retains the very tip that closed the batch.
proof fn withheld_keeps_the_batch_end(start: u64, count: u64, through: u64, error: u64)
    requires spans(start, count, through), count > 0,
    ensures
        failed::<u64, u64, u64>(Err(error), Some(through)) == Failure::Withheld(through, error),
        failed::<u64, u64, u64>(Err(error), Some(through)) != Failure::Withheld(start, error),
{
}

/// At the first record of an open span the visible prefix still ends at its predecessor.
/// A closing record restores visibility through the head.
proof fn opening_hides_the_suffix(head: u64, first: u64, cut: u64)
    requires 0 < first <= head, cut <= head,
    ensures
        cut <= visible_through(head, Some(first)) <==> cut < first,
        cut <= visible_through(head, None),
        visible_through(head, Some(first)) < visible_through(head, None),
{
}

}
