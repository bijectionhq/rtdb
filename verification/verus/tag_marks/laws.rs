// What page pruning relies on.

use crate::algebra_join::{covers, raises_cover};
use crate::tag_marks::{Tag, a_mark_is_set, mark, marks, marks_of, meet, unions, unions_are_lawful};
use vstd::prelude::*;

verus! {

/// A page and a query that name one tag in common always meet, whatever else either of them names.
fn a_shared_tag_is_never_missed(page: &[Tag], query: &[Tag], in_page: Ghost<int>, in_query: Ghost<int>)
    requires
        0 <= in_page@ < page@.len(), 0 <= in_query@ < query@.len(),
        page@[in_page@] == query@[in_query@],
{
    let held = marks_of(page);
    let asked = marks_of(query);
    let found = meet(held, asked);
    proof {
        let shared = mark(page@[in_page@]@[0]);
        unions_are_lawful();
        raises_cover(unions(), 0u64, marks(page@));
        raises_cover(unions(), 0u64, marks(query@));
        assert(marks(page@)[in_page@] == shared);
        assert(marks(query@)[in_query@] == shared);
        assert(covers(unions(), held, shared) && covers(unions(), asked, shared));
        a_mark_is_set(page@[in_page@]@[0]);
        assert(held & shared == shared && asked & shared == shared && shared != 0u64 ==> held & asked != 0u64)
            by (bit_vector);
    }
    assert(found);
}

}
