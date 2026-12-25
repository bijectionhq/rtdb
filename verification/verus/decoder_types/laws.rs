// The ids that pass the rule tell the legs of a union apart.

use crate::type_rules::{leg_ids, names_each_leg};
use vstd::prelude::*;

verus! {

/// Two legs of an accepted union never share an id, so a row that states an id has one leg.
fn a_leg_is_found_by_its_id(ids: &[i32], legs: usize) {
    if leg_ids(ids, legs) {
        assert(names_each_leg(ids@, legs as int));
        assert(forall|one: int, other: int|
            0 <= one < legs && 0 <= other < legs && #[trigger] ids@[one] == #[trigger] ids@[other] ==> one == other);
    }
}

}
