//! What a pool's key in one region may do.

use crate::kek_run::{Refusal, both, true_of};
use vstd::prelude::*;

verus! {

/// A key that the two regions never both held wraps nothing.
proof fn a_key_of_one_region_wraps_nothing<E>(seals: bool, end: Result<(), Refusal<E>>)
    requires
        true_of(seals, end),
        seals,
        !both(),
    ensures
        !(end is Ok),
{
}

}
