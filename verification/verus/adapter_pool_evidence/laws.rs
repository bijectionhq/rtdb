use crate::pool_step::{binds_clock, write_clock};
use vstd::prelude::*;

verus! {

/// M59: a signed scalar payload accepts exactly the original cut and clock bounds.
fn clock_round_trip(
    original: (u64, Option<i64>),
    uncertainty: (u64, u64, u32),
    same_database: bool,
    cut: (u64, Option<i64>),
    bounds: (u64, u64, u32),
) -> (out: bool)
    ensures out <==> (same_database && original == cut && uncertainty == bounds),
{
    let signed = write_clock(original, uncertainty);
    binds_clock(same_database, signed, cut, bounds)
}

}
