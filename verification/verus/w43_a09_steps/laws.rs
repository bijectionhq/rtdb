//! A directory changes membership at zero, and an edit depends on its predecessor.

use crate::series_w43_step::{Revision, action, installable, membership};
use crate::snapshot_w43_step::same_encoding;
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

/// Even an unchanged entry must be measured again when it becomes the first full cut.
proof fn edit_becomes_full(current: bool)
    ensures
        !same_encoding(current, false, true, None),
        !same_encoding(current, true, false, None),
        same_encoding(current, true, true, None) == current,
{
}

proof fn edits_need_the_same_basis(current: bool, prior: bool)
    ensures same_encoding(current, false, false, Some(prior)) <==> (current && prior),
{
}

}
