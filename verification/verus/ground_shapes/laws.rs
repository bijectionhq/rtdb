//! What the rules of ground shapes say together.

use crate::{float::ieee, surface_step::crossing};
use vstd::prelude::*;

verus! {

/// An edge and its reverse cross the same levels, in the other direction.
fn a_reversed_edge_crosses_the_same_level(start: f64, end: f64, level: f64) -> (out: (Option<bool>, Option<bool>))
    requires ieee(),
    ensures
        out.0 is Some <==> out.1 is Some,
        out matches (Some(there), Some(back)) ==> there != back,
{
    (crossing(start, end, level), crossing(end, start, level))
}

}
