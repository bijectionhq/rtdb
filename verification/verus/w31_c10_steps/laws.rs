//! Composition laws for the decisions used by the production callers.

use crate::replay_w31_step;
use vstd::prelude::*;

verus! {

/// A check that accounts for more effects never leaves one out that another check accounted for.
proof fn an_accounted_effect_stays_accounted(row: bool, tally: bool, checked: bool, more: bool)
    requires replay_w31_step::accounted(row, tally, checked),
    ensures replay_w31_step::accounted(row, tally, checked || more),
{
}

}
