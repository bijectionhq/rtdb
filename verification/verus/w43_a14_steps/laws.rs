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

spec fn witnessed(ops: Seq<Sort>, end: int) -> bool {
    exists|i: int| 0 <= i < end && answered(#[trigger] ops[i], Ask::Interest)
}

proof fn a_longer_arm_keeps_its_witness(ops: Seq<Sort>, short: int, long: int)
    requires 0 <= short <= long <= ops.len(), witnessed(ops, short),
    ensures witnessed(ops, long),
{
    let at = choose|i: int| 0 <= i < short && answered(#[trigger] ops[i], Ask::Interest);
    assert(0 <= at < long && answered(ops[at], Ask::Interest));
}

proof fn a_negative_scan_covers_each_prefix(ops: Seq<Sort>, short: int, long: int)
    requires 0 <= short <= long <= ops.len(), !witnessed(ops, long),
    ensures !witnessed(ops, short),
{
    if witnessed(ops, short) {
        a_longer_arm_keeps_its_witness(ops, short, long);
    }
}

}
