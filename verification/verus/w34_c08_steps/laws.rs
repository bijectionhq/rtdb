//! Composition laws for the scan and the token of a page of pending deadlines.

use crate::row_deadlines_w34_step as step;
use vstd::prelude::*;

verus! {

/// Two readers of a restricted scope get tokens that say nothing of the writers behind them.
proof fn a_restricted_token_hides_the_epoch(one: u64, other: u64)
    ensures step::named_epoch(false, one) == step::named_epoch(false, other),
{
}

/// Nor do the tokens tell the roots apart, or whether there is one.
proof fn a_restricted_token_hides_the_root<T>(one: Option<T>, other: Option<T>, hidden: T)
    ensures step::named_root(false, one, hidden) == step::named_root(false, other, hidden),
{
}

/// The token of an unrestricted reader stands only for the root and the epoch that it was read at.
proof fn an_unrestricted_token_names_what_was_read<T>(one: Option<T>, other: Option<T>, hidden: T, epoch: u64, later: u64)
    requires
        step::named_root(true, one, hidden) == step::named_root(true, other, hidden),
        step::named_epoch(true, epoch) == step::named_epoch(true, later),
    ensures one == other, epoch == later,
{
}

/// A batch that is filled one entry at a time never holds more than its size, and it is full exactly then.
proof fn a_batch_is_full_at_its_size(held: usize)
    requires !step::is_full(held),
    ensures
        held + 1 <= step::batch(),
        step::is_full((held + 1) as usize) <==> held + 1 == step::batch(),
{
}

}
