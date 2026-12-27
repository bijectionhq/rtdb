//! Evidence retained across recovery attempts and successive prefixes of a selected arm.

use vstd::prelude::*;

verus! {

proof fn readback_preserves_write_doubt(prior: bool, write: bool, readback: bool)
    ensures
        doubt(doubt(prior, write), readback) == (prior || write || readback),
        doubt(doubt(prior, write), false) == doubt(prior, write),
{
}

proof fn a_longer_arm_keeps_its_witness<F: Fn(usize) -> bool>(short: usize, long: usize, interest: F)
    requires short <= long, witnessed(short, interest),
    ensures witnessed(long, interest),
{
    let at = choose|i: usize| i < short && #[trigger] call_ensures(interest, (i,), true);
    assert(at < long && call_ensures(interest, (at,), true));
}

proof fn a_negative_scan_covers_each_prefix<F: Fn(usize) -> bool>(short: usize, long: usize, interest: F)
    requires short <= long, absent(long, interest),
    ensures absent(short, interest),
{
}

}
