use crate::pool_step::{EndCause, EndFields, binds_clock, end_shape, read_end, write_clock, write_end};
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

/// M59: all three cause tags preserve every payload, including absent order or cut.
fn end_round_trip<T, O, D, C>(cause: EndCause<T, O, D, C>) -> (out: Option<EndCause<T, O, D, C>>)
    ensures out == Some(cause),
{
    read_end(write_end(cause))
}

/// M59: every accepted field layout is already the canonical encoding of that cause.
fn canonical_end<T, O, D, C>(wire: EndFields<T, O, D, C>) -> (out: Option<EndFields<T, O, D, C>>)
    ensures out == (if end_shape(wire) { Some(wire) } else { None }),
{
    match read_end(wire) {
        Some(cause) => Some(write_end(cause)),
        None => None,
    }
}

}
