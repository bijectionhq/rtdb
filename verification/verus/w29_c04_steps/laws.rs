//! A named deletion cannot move to another head.

use crate::terminal_w29_step::selects_head;
use vstd::prelude::*;

verus! {

pub fn an_order_selects_at_most_one_revision(expected: u64, first: u64, second: u64) {
    if selects_head(expected, first) && selects_head(expected, second) {
        assert(first == second);
    }
}

}
