//! What a checked Cold install says of its plan.

use crate::cold_install::*;
use vstd::prelude::*;

verus! {

/// No two different plans are both taken for the plan of one installed segment.
pub fn an_install_speaks_for_one_plan(installed: Bounds, first: Bounds, second: Bounds) -> (both: bool)
    ensures both ==> first == second,
{
    same_plan(installed, first, true) && same_plan(installed, second, true)
}

}
