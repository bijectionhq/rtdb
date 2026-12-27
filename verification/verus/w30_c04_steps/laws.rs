//! Composition laws for the pages of a device, the segments of a value log, the restores of a local writer and the withdrawal
//! of an installation.

use vstd::arithmetic::mul::{lemma_mul_inequality, lemma_mul_is_distributive_add_other_way};
use vstd::prelude::*;

verus! {

/// A page ends before any later one begins, so a write to one page leaves all others.
proof fn pages_never_overlap(one: int, other: int, page: int)
    requires one < other, 0 <= page,
    ensures device::offset(one, page) + page <= device::offset(other, page),
{
    lemma_mul_inequality(one + 1, other, page);
    lemma_mul_is_distributive_add_other_way(page, one, 1);
}

/// A barrier that loses its power persists no more than a whole one.
proof fn a_torn_page_persists_no_more(header: usize, page: usize)
    requires header <= page,
    ensures device::persisted(true, header, page) <= device::persisted(false, header, page),
{
}

/// A number that was issued stays issued as the log goes on.
proof fn a_named_segment_stays_valid(id: u32, last_id: u32, later: u32, len: u64)
    requires manifest::may_name(id, last_id, len, false), last_id <= later,
    ensures manifest::may_name(id, later, len, false),
{
}

/// Recovery cuts a file back to the committed length, and what it leaves needs no second cut.
proof fn a_recovered_tail_is_exact(len: u64, committed: u64)
    requires manifest::tail(len, committed) is Excess,
    ensures committed < len, manifest::tail(committed, committed) is Exact,
{
}

/// A rewind goes on after the head that it displaced, so no position is given twice.
proof fn a_rewind_goes_past_the_displaced_head(cap: u64, source: u64, marker: u64, successor: bool)
    requires recovery::restoration(cap, source, Some((marker, successor))) == recovery::Restored::Rewound(marker),
    ensures source < marker, cap != source, successor,
{
}

/// One history cannot both stand and be rewound.
proof fn an_unchanged_history_has_no_rewind(cap: u64, source: u64, marker: u64, successor: bool)
    requires recovery::restoration(cap, source, None) is Unchanged,
    ensures recovery::restoration(cap, source, Some((marker, successor))) is Refused,
{
}

/// Until the public head is written again, nothing is proved of a private attempt.
proof fn an_unmoved_head_proves_nothing(abandoned: bool, passed: bool, local: bool)
    ensures keepers::proven(abandoned, passed, local, false) is Unknown,
{
}

/// A cancellation is proved only of an abandoned attempt, and the pool of the head alone says of which kind it is.
proof fn a_cancellation_is_of_one_pool(abandoned: bool, passed: bool)
    ensures
        keepers::proven(abandoned, passed, true, true) is CancelledHere <==> abandoned,
        keepers::proven(abandoned, passed, false, true) is CancelledElsewhere <==> abandoned,
        !(keepers::proven(abandoned, passed, false, true) is Older),
{
}

}
