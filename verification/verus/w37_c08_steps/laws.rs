//! Composition laws for a reader's segment keys, the pages of a served log and the effect of a refusal.

use crate::storage_step;
use vstd::prelude::*;

verus! {

/// Of two different effects, at most one says that nothing was applied.
proof fn one_effect_alone_leaves_nothing_behind(one: i32, other: i32, not_applied: i32)
    requires one != other,
    ensures !(storage_step::unapplied(one, not_applied) && storage_step::unapplied(other, not_applied)),
{
}

}
