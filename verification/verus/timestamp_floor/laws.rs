// The microsecond that holds a tick (`rtdb_value::logical::TimeUnit::timestamp_micros`).
use crate::time_unit::*;
use vstd::prelude::*;

verus! {

/// Rounding keeps the order of two instants, whatever units they count in, so an interval with ordered ends stays ordered.
proof fn rounding_keeps_order(left: TimeUnit, a: int, m: int, right: TimeUnit, b: int, n: int)
    requires
        holds_tick(left, a, m),
        holds_tick(right, b, n),
        a * units(right) <= b * units(left),
    ensures m <= n,
{
    let l = units(left);
    let r = units(right);
    assert(l > 0 && r > 0);
    assert(m * l * r <= a * 1_000_000 * r) by (nonlinear_arith) requires m * l <= a * 1_000_000, r > 0;
    assert(a * 1_000_000 * r <= b * 1_000_000 * l) by (nonlinear_arith) requires a * r <= b * l;
    assert(b * 1_000_000 * l < (n + 1) * r * l) by (nonlinear_arith) requires b * 1_000_000 < (n + 1) * r, l > 0;
    assert(m < n + 1) by (nonlinear_arith) requires m * l * r < (n + 1) * r * l, l > 0, r > 0;
}

/// A tick has one microsecond that holds it.
proof fn one_microsecond_holds_a_tick(unit: TimeUnit, ticks: int, m: int, n: int)
    requires holds_tick(unit, ticks, m), holds_tick(unit, ticks, n),
    ensures m == n,
{
    rounding_keeps_order(unit, ticks, m, unit, ticks, n);
    rounding_keeps_order(unit, ticks, n, unit, ticks, m);
}

}
