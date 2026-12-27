//! A read grant can only lose authority and lifetime when narrowed.
//! Unsigned input diagnostics preserve the order of the signed limits.

use crate::client_input_w43_step::width_bits;
use crate::coercion::{Width, most};

use vstd::prelude::*;

verus! {

proof fn reported_width_orders_the_signed_limits(a: Width, b: Width)
    ensures (width_bits(a) < width_bits(b)) <==> most(a) < most(b),
{
}

}
