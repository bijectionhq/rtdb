//! Series directory admission, page membership and occurrence revisions.

use crate::series_w43_step::{Revision, action, installable, membership};
use vstd::prelude::*;

verus! {

/// Only the first live occurrence admits a new directory entry.
proof fn first_occurrence(held: usize, count: usize)
    ensures
        installable(count, held > 0) <==> membership(held > 0, count > 0) == Some(true),
        installable(count, held > 0) ==> action(held, count) == Revision::Store(count),
{
}

/// Losing the last occurrence retires the entry, while changing a positive count keeps its pages.
proof fn last_occurrence(held: usize, count: usize)
    ensures
        action(held, count) == Revision::Retire <==> membership(held > 0, count > 0) == Some(false),
        held > 0 && count > 0 && held != count ==> action(held, count) == Revision::Store(count)
            && membership(held > 0, count > 0) == None::<bool>,
{
}

}
