use vstd::prelude::*;

use crate::variance_places::*;

verus! {

#[verifier::opaque]
pub open spec fn two(power: nat) -> int
    decreases power,
{
    if power == 0 { 1 } else { 2 * two((power - 1) as nat) }
}

proof fn two_adds(left: nat, right: nat)
    ensures two(left + right) == two(left) * two(right),
    decreases left,
{
    reveal(two);
    if left == 0 {
        assert(two(left) * two(right) == two(right)) by (nonlinear_arith) requires two(left) == 1;
    } else {
        two_adds((left - 1) as nat, right);
        assert((left + right - 1) as nat == (left - 1) as nat + right);
        let (less, other) = (two((left - 1) as nat), two(right));
        assert(2 * (less * other) == (2 * less) * other) by (nonlinear_arith);
    }
}

/// The quotient of the shifted sums is the variance of the sums themselves. `base` lifts every place to a power of two
/// that is an integer; it stands on both sides.
pub proof fn one_quotient(out: Places, sum: int, squares: int, count: int, total: int, square_total: int, base: nat)
    requires
        aligns(out, sum, squares),
        0 <= base + 2 * sum,
        0 <= base + squares,
    ensures
        (count * square_total * two(out.squares as nat) - total * total * two(out.product as nat))
            * two(out.numerator as nat) * two(base)
        == (count * square_total * two((base + squares) as nat) - total * total * two((base + 2 * sum) as nat))
            * two(out.denominator as nat),
{
    let place = (base + squares - out.squares) as nat;
    two_adds(out.squares as nat, place);
    two_adds(out.product as nat, place);
    two_adds(out.numerator as nat, base);
    two_adds(out.denominator as nat, place);
    assert(out.squares as nat + place == (base + squares) as nat);
    assert(out.product as nat + place == (base + 2 * sum) as nat);
    assert(out.numerator as nat + base == out.denominator as nat + place);
    let (a, b) = (count * square_total, total * total);
    let (s, q) = (two(out.squares as nat), two(out.product as nat));
    let (n, d, lift, p) = (two(out.numerator as nat), two(out.denominator as nat), two(base), two(place));
    let x = a * s - b * q;
    assert(n * lift == d * p);
    assert(x * n * lift == x * (n * lift)) by (nonlinear_arith);
    assert(x * (d * p) == (x * p) * d) by (nonlinear_arith);
    assert(a * (s * p) - b * (q * p) == x * p) by (nonlinear_arith) requires x == a * s - b * q;
}

}
