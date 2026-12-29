//! Typed page bounds and seeks.

use crate::read_w29_step as read;
use vstd::prelude::*;

verus! {

/// The count of a window is the same in every order of its ranges, and one unknown range leaves it unknown.
proof fn a_window_counts_in_any_order(total: Option<u64>, one: Option<u64>, other: Option<u64>)
    ensures
        read::summed(read::summed(total, one), other) == read::summed(read::summed(total, other), one),
        read::summed(read::summed(total, None), other) is None,
{
}

/// A page below the largest limit asks for an entry past it, and a larger limit never asks for fewer.
proof fn a_page_sees_past_its_limit(limit: usize, larger: usize)
    requires limit < larger,
    ensures limit < read::one_more(limit) <= read::one_more(larger),
{
}

}
