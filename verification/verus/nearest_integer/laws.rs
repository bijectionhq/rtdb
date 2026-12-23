use vstd::prelude::*;

use crate::nearest_integer::*;
use crate::truth::Order;

verus! {

/// `rest` over `divisor` lies against a half as `order` says.
pub open spec fn against_half(order: Order, rest: int, divisor: int) -> bool {
    match order {
        Order::Less => 2 * rest < divisor,
        Order::Equal => 2 * rest == divisor,
        Order::Greater => 2 * rest > divisor,
    }
}

/// The chosen integer is at most half a unit from the number, and at a half it is the one that the tie rule names.
pub fn chosen(whole: u64, rest: Order, tie: Tie, Ghost(part): Ghost<int>, Ghost(divisor): Ghost<int>) -> (next: bool)
    requires 0 <= part < divisor, against_half(rest, part, divisor),
    ensures ({
        let to = if next { whole + 1 } else { whole as int };
        &&& -divisor <= 2 * (to * divisor - (whole * divisor + part)) <= divisor
        &&& 2 * part == divisor && tie is Even ==> to % 2 == 0
        &&& 2 * part == divisor && tie is Away ==> to == whole + 1
    }),
{
    let next = takes_next(rest, tie, whole % 2 == 1);
    proof {
        assert((whole + 1) * divisor == whole * divisor + divisor) by (nonlinear_arith);
    }
    next
}

} // verus!
