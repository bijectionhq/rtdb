use vstd::prelude::*;

use crate::size_step::request_charge;

verus! {

/// A request that is expanded at least once is charged at least its size on the wire, however large it is.
pub fn a_request_is_never_undercharged(bytes: usize, expansion: usize)
    requires expansion >= 1,
{
    let out = request_charge(bytes, expansion);
    assert(bytes * expansion >= bytes) by (nonlinear_arith)
        requires expansion >= 1;
    assert(out >= bytes);
}

/// No call is free.
pub fn every_call_is_charged(bytes: usize, expansion: usize) {
    let out = request_charge(bytes, expansion);
    assert(bytes * expansion >= 0) by (nonlinear_arith);
    assert(out > 0);
}

/// A larger request is never charged less.
pub fn a_charge_grows_with_its_request(bytes: usize, larger: usize, expansion: usize)
    requires bytes <= larger,
{
    let small = request_charge(bytes, expansion);
    let large = request_charge(larger, expansion);
    assert(bytes * expansion <= larger * expansion) by (nonlinear_arith)
        requires bytes <= larger;
    assert(small <= large);
}

}
