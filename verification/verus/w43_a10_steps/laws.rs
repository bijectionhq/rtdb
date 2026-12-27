//! Adjacent catalog ranges.

use crate::root_w43_step::translated;
use vstd::prelude::*;

verus! {

proof fn adjacent_ranges_partition_the_series(base: int, first: int, middle: int, end: int, seq: int)
    requires first <= middle <= end,
    ensures
        translated(base, first, middle).1 == translated(base, middle, end).0,
        (translated(base, first, end).0 <= seq < translated(base, first, end).1) <==>
            (translated(base, first, middle).0 <= seq < translated(base, first, middle).1 ||
             translated(base, middle, end).0 <= seq < translated(base, middle, end).1),
{
}

}
