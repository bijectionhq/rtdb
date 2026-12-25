use crate::answers::{Asked, Beyond, Edges, asked, beyond, may_be_within, metres, nearest_edges, stays_within};
use crate::float::{ieee, margin, number, quotient};
use crate::places::{Classification, settled};
use crate::reach::refused;
use vstd::prelude::*;

verus! {

/// The answer at an accuracy from the relation of the place, the two distances and what the seam bounds. Told as inside or
/// outside, it is the answer of the place itself, the accuracy is a true one, and no edge off the seam is within it. Every
/// other answer says that it is not certain.
fn what_is_certain_is_so_at_the_place(accuracy: Option<f64>, boundary: f64, seam: f64, exposed: bool, outside: bool)
    requires ieee(),
{
    let exact = settled(false, outside);
    let told = match asked(accuracy) {
        Asked::Unknown | Asked::Refused => Classification::Unknown,
        Asked::Itself => exact,
        Asked::Within(within) => {
            let near = match nearest_edges(boundary, seam, within) {
                Edges::Near => true,
                Edges::NearTheSeam => exposed,
                Edges::Apart => false,
            };
            settled(near, outside)
        },
    };
    assert((told is Inside || told is Outside) ==> {
        &&& told == exact
        &&& (accuracy matches Some(a) && metres(a) && (!a.ieee_le(0.0f64) ==> refused(boundary, a)))
    });
}

/// An edge whose computed angle is within what the reach comes to is found from every cell. PREMISE: the machine's quotient is
/// no less than that angle, and its product with a number below one doesn't pass the limit.
fn an_edge_in_reach_is_found(angle: f64, rounding: f64, reach: f64, radius: f64) -> (found: bool)
    requires
        ieee(), number(angle), margin(rounding), !reach.ieee_le(0.0f64),
        forall|limit: f64| #[trigger] quotient(reach, radius, limit) ==> angle.ieee_le(limit) && stays_within(limit),
    ensures found,
{
    match beyond(reach, radius) {
        Beyond::Nothing => false,
        Beyond::Everywhere => true,
        Beyond::Within(limit) => {
            let limit = crate::float::least(limit, limit);
            may_be_within(angle, rounding, limit)
        }
    }
}

}
