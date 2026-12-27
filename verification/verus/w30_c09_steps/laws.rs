//! Composition laws for the decisions used by the five production callers.

use transaction_w30_step::FamilyChange;
use vstd::prelude::*;

verus! {


/// What a turn owes does not depend on the order of its two edits.
proof fn owed_changes_commute(one: FamilyChange, other: FamilyChange)
    ensures
        transaction_w30_step::wider(Some(one), other) == transaction_w30_step::wider(Some(other), one),
{
}

/// No later edit cancels or narrows an obligation to publish.
proof fn no_edit_narrows_an_obligation(held: FamilyChange, next: FamilyChange, last: FamilyChange)
    ensures
        transaction_w30_step::width(
            transaction_w30_step::wider(Some(transaction_w30_step::wider(Some(held), next)), last),
        ) >= transaction_w30_step::width(held),
{
}

/// A batch that an item may still join is not sealed while it is the only one.
proof fn a_batch_that_takes_an_item_is_not_sealed(items: int, bytes: int, incoming: int, max_items: int, max_bytes: int)
    requires pipeline_step::joins(items, bytes, incoming, max_items, max_bytes),
    ensures !pipeline_step::sealed(1, items, bytes, max_items, max_bytes),
{
}

/// Of the batches that end after a missing ticket, none extends the prefix before it.
proof fn a_missing_ticket_ends_the_prefix(durable: u64, missing: u64, first: u64)
    requires pipeline_step::extends(durable, missing), missing < first,
    ensures !pipeline_step::extends(durable, first),
{
}

/// Of two completions at least one goes first, and without reversed ties a pending one never loses its place to an equal.
proof fn completions_have_an_order(one: u64, other: u64, reverse_ties: bool)
    ensures
        one != other ==> ring_step::before(one, other, reverse_ties) != ring_step::before(other, one, reverse_ties),
        ring_step::before(one, one, false),
        !ring_step::before(one, one, true),
{
}

/// A longer delay never makes a completion ready earlier.
proof fn a_longer_delay_is_never_ready_earlier(tick: u64, delay: int, longer: int)
    requires delay <= longer,
    ensures ring_step::late(tick, delay) <= ring_step::late(tick, longer),
{
}

}
