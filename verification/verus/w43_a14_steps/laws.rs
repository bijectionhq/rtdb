//! Evidence retained across recovery attempts and successive prefixes of a submission.

use crate::ship_step::prior_unknown;
use crate::sorts::{Ask, Sort, answered};
use vstd::prelude::*;

verus! {

fn readback_preserves_write_doubt(prior: bool, write: bool, readback: bool) {
    let after_write = prior_unknown(prior, write);
    let after_read = prior_unknown(after_write, readback);
    assert(after_read == (prior || write || readback));
    assert(!readback ==> after_read == after_write);
}

spec fn witnessed(ops: Seq<Sort>, ask: Ask, end: int) -> bool {
    exists|i: int| 0 <= i < end && answered(#[trigger] ops[i], ask)
}

proof fn a_longer_arm_keeps_its_witness(ops: Seq<Sort>, ask: Ask, short: int, long: int)
    requires 0 <= short <= long <= ops.len(), witnessed(ops, ask, short),
    ensures witnessed(ops, ask, long),
{
    let at = choose|i: int| 0 <= i < short && answered(#[trigger] ops[i], ask);
    assert(0 <= at < long && answered(ops[at], ask));
}

proof fn a_negative_scan_covers_each_prefix(ops: Seq<Sort>, ask: Ask, short: int, long: int)
    requires 0 <= short <= long <= ops.len(), !witnessed(ops, ask, long),
    ensures !witnessed(ops, ask, short),
{
    if witnessed(ops, ask, short) {
        a_longer_arm_keeps_its_witness(ops, ask, short, long);
    }
}

}
