use crate::answers::{Asked, Beyond, Edges, asked, beyond, may_be_within, metres, nearest_edges, stays_within};
use crate::edges::{Edged, Nearest, nearest_of};
use crate::float::{ieee, margin, number, quotient};
use crate::places::{Classification, settled};
use crate::reach::{refused, taken};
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

/// A position is told as apart from the boundary only where no edge is nearer than two distances that the accuracy refuses, one
/// for the edges that bound the area and one for those that may be cuts. It is told as near one only where an edge of that kind
/// has a distance that the accuracy takes, or the search began with one.
fn no_edge_is_passed_over<E, S: Edged<E>>(count: usize, start: f64, accuracy: f64, by: &mut S) -> (out: Result<(Nearest, Edges), E>)
    requires ieee(),
    ensures
        out matches Ok((nearest, told)) ==> {
            &&& nearest.told().len() == count
            &&& told is Apart ==> refused(nearest.boundary, accuracy) && refused(nearest.seam, accuracy)
                && forall|i: int| 0 <= i < count && number((#[trigger] nearest.told()[i]).1)
                    ==> nearest.of(nearest.told()[i].0).ieee_le(nearest.told()[i].1)
            &&& told is Near && nearest.boundary != start
                ==> exists|i: int| 0 <= i < count && !(#[trigger] nearest.told()[i]).0 && taken(nearest.told()[i].1, accuracy)
        },
{
    let nearest = match nearest_of(count, start, by) { Ok(nearest) => nearest, Err(error) => return Err(error) };
    let told = nearest_edges(nearest.boundary, nearest.seam, accuracy);
    proof {
        assert(nearest.of(false) == nearest.boundary && nearest.of(true) == nearest.seam);
        if told is Near && nearest.boundary != start {
            let x = (false, nearest.of(false));
            assert(nearest.told().contains(x));
            let i = choose|i: int| 0 <= i < nearest.told().len() && nearest.told()[i] == x;
            assert(!nearest.told()[i].0 && taken(nearest.told()[i].1, accuracy));
        }
    }
    Ok((nearest, told))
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
        Beyond::Within(limit) => may_be_within(angle, rounding, limit),
    }
}

}
