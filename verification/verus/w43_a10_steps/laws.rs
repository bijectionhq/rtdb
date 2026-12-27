//! Progress across key sweep pages and adjacent catalog ranges.

use crate::root_w43_step::translated;
use crate::scope_step::{Prefix, progress};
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

proof fn work_survives_a_quiet_page(first: u64, next: u64, prior: bool, work: bool, carried: bool)
    requires
        progress(true, Some(first), prior, work) == Prefix::Continue(first, carried),
        prior || work,
    ensures
        progress(true, Some(next), carried, false) == Prefix::Continue(next, true),
        progress::<u64>(true, None, carried, false) == Prefix::Restart,
{
}

proof fn last_requires_a_quiet_prefix(cursor: u64, prior: bool, work: bool, carried: bool, last_work: bool)
    requires
        progress(true, Some(cursor), prior, work) == Prefix::Continue(cursor, carried),
        progress::<u64>(true, None, carried, last_work) == Prefix::Last,
    ensures !prior && !work && !carried,
{
}

}
