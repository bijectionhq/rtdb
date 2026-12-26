use crate::pool_step::{
    EndCause, EndFields, binds_clock, bound_queries, can_seal, end_shape, read_end,
    scan_window, write_clock, write_end,
};
use crate::route::{self, Reply};
use vstd::prelude::*;

verus! {

/// No database substitution can produce a destination, even for an exact fork match.
fn reservation_destination(database: bool, exact: bool, pool: u64, length: usize) {
    let reply = Reply::<u64, u64>::Reservation { exact, pool };
    let routed = route::destination(database, reply);
    assert(routed is Some <==> database && exact);
    if let Some(Ok(name)) = routed {
        let named = route::named(length, name);
        assert(named is Some <==> length > 0);
        assert(named matches Some(value) ==> value == pool);
    }
}

/// A strict scan that passes sealing and opening uses exactly one fresh binding.
fn strict_scan_binding(
    bindings: usize, queries: usize, already_bound: bool, certified: bool, exact: bool,
) -> (out: bool)
    ensures out <==> (bindings == 1 && queries == 1 && !already_bound && certified && exact),
{
    can_seal(bindings, already_bound)
        && bound_queries(queries, bindings)
        && scan_window(Some(exact), certified, queries)
}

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
