// What a read relies on when it skips a page for its labels.

use crate::label_slots::*;
use crate::tag_marks::Tag;
use vstd::prelude::*;

verus! {

/// Where the slots of a page and of a query do not meet, no label of the page is one that the query names. The
/// dictionary has every label of the page. A label of the query that it lacks is on no page.
fn slots_that_miss_share_no_label(dictionary: &Dictionary, page: &[Tag], query: &[Tag])
    requires
        dictionary.well(),
        forall|i: int| 0 <= i < page@.len() ==> holds(dictionary.list(), (#[trigger] page@[i])@),
{
    let held = dictionary.slots(page);
    let asked = dictionary.slots(query);
    let met = held.meets(asked);
    proof {
        if !met {
            assert forall|i: int| 0 <= i < page@.len() implies !holds(query@, (#[trigger] page@[i])@) by {
                let tag = page@[i]@;
                let at = choose|at: int| 0 <= at < dictionary.list().len() && (#[trigger] dictionary.list()[at])@ == tag;
                slots_that_miss(held.all(), asked.all(), at);
                assert(holds(page@, tag));
                assert(slot(held.all(), at));
                assert(!slot(asked.all(), at));
            }
        }
    }
}

/// Stored slots have no bit without a tag, so a page's labels are all in the directory that holds them.
fn stored_slots_name_stored_labels(dictionary: &Dictionary, bits: u128)
    requires dictionary.well(),
{
    if let Some(slots) = dictionary.admit(bits) {
        proof {
            assert forall|at: int| 0 <= at < 128 && #[trigger] slot(slots.all(), at) implies at < dictionary.list().len() by {
                if at >= dictionary.list().len() {
                    nothing_beyond(slots.all(), dictionary.list().len() as int, at);
                }
            }
        }
    }
}

}
