//! The scale of the table and the scale of the computation are one, and the type of ROUND holds what is rounded.

use crate::decimal_row::{Exact, finer, half, holds, nearest, size};
use crate::decimal_shape::{DecimalOp, DecimalShape, digits_of, more_places};
use crate::tens::{tens, tens_rise};
use crate::wide::up;
use vstd::prelude::*;

verus! {

/// At the scale that the table gives, no operator refuses for its scale: a sum loses no digit of an operand and has one of
/// them at its own scale, and a product has the scale at which it is exact.
proof fn the_scale_of_the_table_fits(left: Exact, right: Exact)
    ensures
        digits_of(DecimalOp::Sum, left.scale as int, right.scale as int) == finer(left, right),
        finer(left, right) >= left.scale && finer(left, right) >= right.scale,
        finer(left, right) == left.scale || finer(left, right) == right.scale,
        digits_of(DecimalOp::Product, left.scale as int, right.scale as int) == left.scale + right.scale,
{
}

/// A type of at most 38 digits has room in 128 bits, and one of at most 76 digits in 256 bits.
proof fn the_digits_fit_the_width(precision: int, bit_width: u16)
    requires bit_width == 128 && precision <= 38 || bit_width == 256 && precision <= 76,
    ensures up(precision) <= half(bit_width),
{
    assert(half(128) == 170141183460469231731687303715884105728int) by (compute);
    assert(half(256) == 57896044618658097711785492504343953926634992332820282019728792003956564819968int) by (compute);
    assert(tens(38) == 100000000000000000000000000000000000000int) by (compute);
    assert(tens(76) == 10000000000000000000000000000000000000000000000000000000000000000000000000000int) by (compute);
    if precision > 0 { tens_rise(precision as nat, if bit_width == 128 { 38 } else { 76 }); }
}

proof fn more_tens(a: nat, b: nat)
    ensures tens(a + b) == tens(a) * tens(b),
    decreases b,
{
    if b > 0 {
        more_tens(a, (b - 1) as nat);
        assert((a + b - 1) as nat == a + (b - 1) as nat);
        assert(tens(a) * (10 * tens((b - 1) as nat)) == 10 * (tens(a) * tens((b - 1) as nat))) by (nonlinear_arith);
    } else {
        assert(tens(a) * 1 == tens(a));
    }
}

/// The type of ROUND holds the rounded number of each value of its source, so none is refused when it runs.
proof fn no_rounded_value_is_refused(source: DecimalShape, gives: DecimalShape, number: int, out: int)
    requires
        holds(source, number), 1 <= source.precision,
        gives.scale > source.scale ==>
            gives.bit_width == 128 && gives.precision <= 38 || gives.bit_width == 256 && gives.precision <= 76,
        gives.scale <= source.scale ==> gives.bit_width == source.bit_width,
        gives.precision == source.precision + more_places(source.scale, gives.scale),
        nearest(number * up(gives.scale - source.scale), up(source.scale - gives.scale), out),
    ensures holds(gives, out),
{
    let (more, fewer) = (gives.scale - source.scale, source.scale - gives.scale);
    if more > 0 {
        assert(out * 1 == out);
        assert(out == number * tens(more as nat));
        more_tens(source.precision as nat, more as nat);
        tens_rise(0, more as nat);
        let (digits, unit) = (tens(source.precision as nat), tens(more as nat));
        assert(size(number) <= digits - 1);
        assert(size(number * unit) <= (digits - 1) * unit) by (nonlinear_arith)
            requires size(number) <= digits - 1, unit >= 1, size(number) == if number < 0 { -number } else { number },
                size(number * unit) == if number * unit < 0 { -(number * unit) } else { number * unit };
        assert((digits - 1) * unit == digits * unit - unit) by (nonlinear_arith);
        the_digits_fit_the_width(gives.precision as int, gives.bit_width);
    } else if fewer == 0 {
        assert(out * 1 == out && number * 1 == number);
    } else {
        let unit = tens(fewer as nat);
        tens_rise(1, fewer as nat);
        assert(tens(1) == 10 * tens(0));
        assert(number * 1 == number);
        // Half a unit at most lies between them, and a unit is ten or more.
        assert(out > 0 ==> out <= number) by (nonlinear_arith)
            requires unit >= 10, 2 * (out * unit - number) <= unit;
        assert(out < 0 ==> number <= out) by (nonlinear_arith)
            requires unit >= 10, 2 * (number - out * unit) <= unit;
    }
}

}
