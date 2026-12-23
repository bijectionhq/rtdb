// What a reader of a list column relies on.

use crate::list_ends::ListEnds;
use vstd::prelude::*;

verus! {

/// Two lists share no value, and both lie below the total.
fn lists_do_not_overlap(ends: &ListEnds, first: usize, second: usize)
    requires ends.well(), first < second,
{
    let total = ends.total();
    if let (Some(a), Some(b)) = (ends.place(first), ends.place(second)) {
        assert(ends.offsets()[first + 1] <= ends.offsets()[second as int]);
        assert(a.end <= b.start && b.end <= total);
    }
}

/// A list that is added has the length that it was added with, and the lists before it stay.
fn an_added_list_keeps_its_length(ends: &mut ListEnds, length: usize)
    requires old(ends).well(), old(ends).offsets().len() < usize::MAX,
{
    let ghost before = ends.offsets();
    let at = before_count(ends);
    if ends.push(length) {
        let place = ends.place(at);
        assert(place matches Some(place) && place.end - place.start == length);
        assert(ends.offsets().take(before.len() as int) =~= before);
    }
}

fn before_count(ends: &ListEnds) -> (out: usize)
    requires ends.well(), ends.offsets().len() < usize::MAX,
    ensures out + 1 == ends.offsets().len(),
{
    let mut at: usize = 0;
    while ends.place(at).is_some()
        invariant ends.well(), at < ends.offsets().len() < usize::MAX,
        decreases ends.offsets().len() - at,
    {
        at = at + 1;
    }
    at
}

}
