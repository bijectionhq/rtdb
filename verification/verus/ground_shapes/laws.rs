//! What the rules of ground shapes say together.

use crate::{extent_step::{way_on, Way}, float::ieee, surface_step::crossing};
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

/// A ring that went one way never turns round.
fn a_ring_never_turns_round(way: Way, undirected: bool, eastward: bool) -> (out: Option<Way>)
    ensures out matches Some(next) ==> next is East == way is East,
{
    way_on(Some(way), undirected, eastward)
}

}
