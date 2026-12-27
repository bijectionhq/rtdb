//! Resolving an explicit clock again and carrying a revision through successive rewrites.

use crate::read_w43_step::{RowTime, clock, expiry_candidate, spatial_candidate};
use crate::timeseries_store_w43_step::revision_agrees;
use crate::timestamp::Timestamp;
use vstd::prelude::*;

verus! {

proof fn fixing_the_first_read_preserves_its_clock(first: Timestamp, later: Timestamp)
    ensures clock(RowTime::Cut, first) == clock(RowTime::At(first), later),
{
}

proof fn only_stored_rows_skip_expiry(time: RowTime, cut: Timestamp)
    ensures clock(time, cut) is None <==> time is Stored,
{
    match time {
        RowTime::Cut => {},
        RowTime::At(_) => {},
        RowTime::Stored => {},
    }
}

proof fn spatial_filtering_needs_a_live_clock(shape: bool, time: RowTime, cut: Timestamp)
    requires spatial_candidate(shape, time is Stored),
    ensures clock(time, cut) is Some,
{
    only_stored_rows_skip_expiry(time, cut);
}

proof fn membership_or_a_resume_excludes_lifetime_order(
    expires: bool, ascending: bool, unstaged: bool, unit: bool, membership: bool, continued: bool,
)
    requires membership || continued,
    ensures !expiry_candidate(expires, ascending, unstaged, unit, membership, continued),
{
}

proof fn two_reuses_preserve_the_original_revision<B, M, F: FnOnce() -> bool, G: FnOnce() -> bool>(
    first: (B, M), middle: (B, M), last: (B, M), left: F, right: G,
)
    requires
        revision_agrees(first.0 == middle.0, left, true),
        revision_agrees(middle.0 == last.0, right, true),
        call_ensures(left, (), true) ==> first.1 == middle.1,
        call_ensures(right, (), true) ==> middle.1 == last.1,
    ensures first == last,
{
}

}
