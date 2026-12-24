use vstd::arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_division_less_than_divisor};
use vstd::prelude::*;

use crate::cut_tick::*;

verus! {

/// An instant goes to a tick at or before it, less than one tick away. A duration goes to a tick between it and zero, less
/// than one tick away. Cutting off a second time changes nothing.
pub proof fn a_cut_is_less_than_one_tick_away(value: int, tick: int, cut: Cut)
    requires tick >= 1,
    ensures ({
        let to = cut_of(value, tick, cut);
        &&& cut is Before || value >= 0 ==> value - tick < to <= value
        &&& cut is TowardZero && value < 0 ==> value <= to < value + tick && to <= 0
        &&& cut_of(to, tick, cut) == to
    }),
{
    let size = if cut is TowardZero && value < 0 { -value } else { value };
    let count = size / tick;
    lemma_fundamental_div_mod(size, tick);
    lemma_mod_division_less_than_divisor(size, tick);
    assert(count * tick == size - size % tick) by (nonlinear_arith) requires size == tick * count + size % tick;
    vstd::arithmetic::div_mod::lemma_div_multiples_vanish(count, tick);
    assert(tick * count == count * tick) by (nonlinear_arith);
    if size >= 0 {
        vstd::arithmetic::div_mod::lemma_div_pos_is_pos(size, tick);
        assert(count * tick >= 0) by (nonlinear_arith) requires count >= 0, tick >= 1;
    }
    assert(0int / tick == 0) by { vstd::arithmetic::div_mod::lemma_div_basics(tick); }
    assert(0int * tick == 0) by (nonlinear_arith);
}

} // verus!
