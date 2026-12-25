// What a finished change read has compared.

use crate::scan::*;
use vstd::prelude::*;

verus! {

/// REGISTRY-SCAN-1: a read that asks until it is told to stop has compared each position after its first, up to its end.
fn each_position_is_compared(after: u64, through: u64, most: u64) -> (compared: u64)
    requires after <= through,
    ensures after <= compared <= through, compared == through || compared - after == most,
{
    let mut compared = after;
    loop
        invariant after <= compared <= through, compared - after <= most,
        decreases through - compared,
    {
        match next(after, compared, through, most) {
            Some(position) => {
                assert(position == compared + 1);
                compared = position;
            }
            None => return compared,
        }
    }
}

}
