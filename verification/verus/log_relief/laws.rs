// What the relief decision never asks for (`rtdb_writer` `LogLoad::relief`, Lean `RTDB.Writer.LogRelief`).
use crate::relief_step::{LoadFacts, Relief, exhausted, next_step, pressed, relief};
use vstd::prelude::*;

verus! {

/// Under pressure a segment rolls only once its rows have a root: a roll that leaves rows only in the log frees nothing.
proof fn a_pressed_roll_leaves_no_row_only_in_the_log(load: LoadFacts)
    requires pressed(load), next_step(load) == Some(Relief::Roll),
    ensures !load.live || load.flushed,
{
}

/// A pending cut is never superseded.
proof fn a_pending_cut_is_published_first(load: LoadFacts)
    requires load.cut,
    ensures next_step(load) is None || next_step(load) == Some(Relief::Publish),
{
}

/// Once nothing is left to release, the decision asks at most for a probe, so noted pressure can be forgotten.
pub fn an_exhausted_log_asks_only_for_space(load: LoadFacts) {
    if exhausted(load) {
        let step = relief(load);
        assert(step is None || step == Some(Relief::Probe));
    }
}

}
