//! Erasure scope keys must contain at least one byte.

use crate::judge_w30_step::misses_unit_length;
use vstd::prelude::*;

verus! {

fn empty_scope_keys_are_refused(most: usize) {
    let refused = misses_unit_length(0, most);
    assert(refused);
}

}
