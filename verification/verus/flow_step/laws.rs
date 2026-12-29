// What the flow estimates promise a group and a cut (`rtdb_writer` `Flow`).
use crate::flow_step::{free_room, free_room_spec, group_window, group_window_spec, sampled};
use vstd::arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_pos_bound};
use vstd::arithmetic::mul::lemma_mul_inequality;
use vstd::prelude::*;

verus! {

/// Writes of the estimated size that fill a window stay inside the budget.
pub fn a_full_window_stays_in_the_budget(budget: u64, used: u64, per_write: u64, slots: u64) -> (out: u64)
    requires used <= budget, per_write > 0,
    ensures
        out <= slots,
        used + out * per_write <= budget,
        out == group_window_spec(free_room_spec(budget, used, per_write) as u64, per_write, slots),
{
    let room = free_room(budget, used, per_write);
    let window = group_window(room, per_write, slots);
    proof {
        if room > 0 {
            lemma_fundamental_div_mod(room as int, per_write as int);
            lemma_mod_pos_bound(room as int, per_write as int);
            lemma_mul_inequality(window as int, room as int / per_write as int, per_write as int);
            assert(window * per_write <= room) by (nonlinear_arith)
                requires
                    window * per_write <= (room as int / per_write as int) * per_write,
                    room == per_write * (room as int / per_write as int) + room as int % per_write as int,
                    room as int % per_write as int >= 0;
        } else {
            assert(window * per_write == 0) by (nonlinear_arith) requires window == 0;
        }
    }
    window
}

/// An empty budget of any size has room for a group before the first estimate.
pub fn an_unused_budget_opens(budget: u64, slots: u64) -> (out: u64)
    requires budget > 0, slots > 0,
    ensures
        0 < out <= slots, out <= 32,
        out == group_window_spec(free_room_spec(budget, 0, 0) as u64, 0, slots),
{
    let room = free_room(budget, 0, 0);
    group_window(room, 0, slots)
}

/// The same observation again and again brings the estimate closer each time until it is reached.
pub fn a_steady_load_is_reached(previous: u64, observed: u64) -> (out: u64)
    requires observed < previous,
    ensures
        observed <= out < previous,
        previous - observed <= 4 * (previous - out) <= previous - observed + 3,
{
    sampled(previous, observed)
}

}
