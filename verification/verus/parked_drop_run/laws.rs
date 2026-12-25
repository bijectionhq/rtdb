//! What a refused restore leaves for whoever comes next.

use crate::{contract::Law, parked_drop_run::*};
use vstd::prelude::*;

verus! {

/// A restore that is refused over an old segment leaves a row that leads to it.
proof fn what_is_left_is_written_down<E>(refusal: Refusal<E>)
    requires
        <ParkedDropRun as Law<Ask, Told<E>, Result<(), Refusal<E>>>>::meets((), Err(refusal)),
        refusal is Retained || refusal is Unclear,
    ensures
        owed(),
{
}

}
