//! The readable slices fix one last deadline, while an unread slice still respects the sweep window.

use crate::{ShownEnd, owner_w46_step::{eligible, ended_by, nominates}};
use vstd::prelude::*;

verus! {

proof fn readable_page_ends_by_the_clock(ends: Seq<ShownEnd>, at: i64, through: i64, past_cursor: bool)
    requires
        forall|j: int| 0 <= j < ends.len() ==> #[trigger] ends[j] != ShownEnd::Unread,
        nominates(ends, at),
        eligible(at, through, past_cursor),
    ensures
        past_cursor,
        exists|j: int| 0 <= j < ends.len() && #[trigger] ends[j] == ShownEnd::At(at),
        forall|j: int| 0 <= j < ends.len() ==> ended_by(#[trigger] ends[j], through),
{
    assert forall|j: int| 0 <= j < ends.len() implies ended_by(#[trigger] ends[j], through) by {
        assert(ended_by(ends[j], at));
    }
}

proof fn readable_deadline_is_unique(ends: Seq<ShownEnd>, first: i64, second: i64)
    requires
        forall|j: int| 0 <= j < ends.len() ==> #[trigger] ends[j] != ShownEnd::Unread,
        nominates(ends, first),
        nominates(ends, second),
    ensures first == second,
{
    let i = choose|i: int| 0 <= i < ends.len() && #[trigger] ends[i] == ShownEnd::At(first);
    let j = choose|j: int| 0 <= j < ends.len() && #[trigger] ends[j] == ShownEnd::At(second);
    assert(ended_by(ends[i], second));
    assert(ended_by(ends[j], first));
}

proof fn unread_rows_still_obey_the_window(ends: Seq<ShownEnd>, i: int, at: i64, through: i64, past_cursor: bool)
    requires 0 <= i < ends.len(), ends[i] == ShownEnd::Unread,
    ensures (nominates(ends, at) && eligible(at, through, past_cursor)) <==> (at <= through && past_cursor),
{
}

}
