//! An interval cast cuts a negative interval as it cuts its size. For a qualifier of two fields that ends in SECOND,
//! `lang/src/interval_cast.rs` cuts an interval and the text of one by the same call, so both have this result.

use crate::cut_tick::{cut_of, Cut};
use vstd::prelude::*;

verus! {

/// INTERVAL-CUT-1: the cut of a negated interval is the negated cut.
pub proof fn a_sign_does_not_move_a_cut(nanos: int, tick: int)
    requires tick >= 1,
    ensures cut_of(-nanos, tick, Cut::TowardZero) == -cut_of(nanos, tick, Cut::TowardZero),
{
    assert(0int / tick * tick == 0) by (nonlinear_arith) requires tick >= 1;
}

}
