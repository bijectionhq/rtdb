//! Cumulative register lengths across consecutive body chunks.

use crate::registers_w44_step::reported_size;
use vstd::prelude::*;

verus! {

proof fn split_preserves_length(held: usize, first: usize, second: usize)
    requires
        first > 0,
        second > 0,
        held + first <= usize::MAX,
        first + second <= usize::MAX,
    ensures
        reported_size((held + first) as usize, second)
            == reported_size(held, (first + second) as usize),
{
}

proof fn overflow_persists(held: usize, chunk: usize, larger: usize)
    requires
        chunk > 0,
        larger >= chunk,
        reported_size(held, chunk) == None,
    ensures
        reported_size(held, larger) == None,
{
}

}
