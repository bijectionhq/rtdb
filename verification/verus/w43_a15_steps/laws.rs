//! Agreement of incremental route charges with a recount.

use crate::budget_w43_step::{ROUTE, revised, routes};
use vstd::prelude::*;

verus! {

/// Adding the manifest route after pricing the entries gives the same saturated total.
proof fn install_manifest(entries: usize)
    ensures revised(routes(entries, false), 0, ROUTE) == Some(routes(entries, true)),
{
    assert((entries as int + 1) * (ROUTE as int) == (entries as int) * (ROUTE as int) + (ROUTE as int))
        by (nonlinear_arith);
}

/// Replacing all old routes preserves the rest of the catalog when the old charge was exact.
proof fn replace_routes(rest: usize, old: usize, new: usize, held: usize)
    requires held == rest + (old as int + 1) * ROUTE,
    ensures revised(held, routes(old, true), routes(new, true)) == revised(rest, 0, routes(new, true)),
{
}

/// Even a new catalog that would saturate cannot hide an unfunded old reservation.
proof fn reject_shortfall(held: usize, old: usize, new: usize)
    requires held < routes(old, true),
    ensures revised(held, routes(old, true), routes(new, true)) == None,
{
}

}
