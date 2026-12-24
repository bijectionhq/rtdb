//! The account is the answer that the walk waits for.

use crate::{contract::Law, segment_read::*, walk::{SegmentAccount, account_true}};
use vstd::prelude::*;

verus! {

/// A finished account of `[from, last]` in a segment that ends at `end` is a true answer to the walk's request.
proof fn an_account_answers_the_walk<E>(end: u64, from: u64, last: u64, account: SegmentAccount<E>)
    requires <SegmentRead as Law<Ask, Told<E>, Result<SegmentAccount<E>, Refusal>>>::meets(
        Goal { from, last: shorter(last, end) }, Ok(account)),
    ensures account_true(end, from, last, account),
{
}

}
