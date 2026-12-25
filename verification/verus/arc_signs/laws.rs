use crate::signs::{MeetPoint, Names, Orients, crosses, meet, named, on, ordered, swapped, vertex_crosses};
use vstd::prelude::*;

verus! {

/// Which arc is named first changes nothing.
proof fn crossing_is_symmetric<P, S: Names<P>>(a: int, b: int, c: int, d: int)
    ensures crosses::<P, S>(a, b, c, d) == crosses::<P, S>(c, d, a, b),
{}

/// Nor does the end at which an arc starts.
proof fn crossing_has_no_direction<P, S: Names<P>>(a: int, b: int, c: int, d: int)
    ensures crosses::<P, S>(a, b, c, d) == crosses::<P, S>(b, a, c, d),
{
    S::turns(a, b, c);
    S::turns(a, b, d);
}

/// Two arcs don't cross where the ends of one lie on one side of the other.
proof fn arcs_on_one_side_do_not_cross<P, S: Names<P>>(a: int, b: int, c: int, d: int)
    requires S::turn(a, b, c) == S::turn(a, b, d),
    ensures !crosses::<P, S>(a, b, c, d),
{
    S::turns(a, b, c);
}

/// Of two different points, one comes first around o, counted from r.
proof fn one_of_two_comes_first<P, S: Names<P>>(r: int, x: int, y: int, o: int)
    requires x != y, x != o, y != o, r != o,
    ensures ordered::<P, S>(r, x, y, o) != ordered::<P, S>(r, y, x, o),
{
    S::turns(o, r, x);
    S::turns(o, r, y);
    S::turns(o, x, y);
    swapped::<P, S>(o, r, x);
    swapped::<P, S>(o, r, y);
    swapped::<P, S>(o, x, y);
}

/// Where two arcs have one common vertex, one of the two counts as crossing the other, and not both. So a path that
/// passes a vertex of a chain changes its side once.
proof fn a_common_vertex_counts_once<P, S: Names<P>>(v: int, x: int, y: int)
    requires x != v, y != v, x != y, S::fixed(v) != v,
    ensures vertex_crosses::<P, S>(v, x, v, y) != vertex_crosses::<P, S>(v, y, v, x),
{
    one_of_two_comes_first::<P, S>(S::fixed(v), x, y, v);
}

/// An arc counts the same from both of its ends, and so does the other one.
proof fn a_common_vertex_has_no_direction<P, S: Names<P>>(a: int, b: int, c: int, d: int)
    ensures
        vertex_crosses::<P, S>(a, b, c, d) == vertex_crosses::<P, S>(b, a, c, d),
        vertex_crosses::<P, S>(a, b, c, d) == vertex_crosses::<P, S>(a, b, d, c),
{}

/// An arc that is one point crosses nothing.
proof fn a_point_crosses_nothing<P, S: Names<P>>(a: int, c: int, d: int)
    ensures !crosses::<P, S>(a, a, c, d), !vertex_crosses::<P, S>(a, a, c, d),
{}

/// Arcs with a common vertex meet, and the list of the points where they do is not empty.
fn arcs_with_a_common_vertex_meet<P, E, S: Orients<P, E>>(a: &P, b: &P, c: &P, by: &mut S) -> (out: Result<Vec<MeetPoint<P>>, E>)
    requires !S::opposed(S::place(*a), S::place(*b)), !S::opposed(S::place(*a), S::place(*c)),
    ensures out matches Ok(found) ==> found@.len() > 0,
{
    let found = meet(a, b, a, c, by)?;
    proof {
        S::arcs(S::place(*a), S::place(*a), S::place(*b));
        S::arcs(S::place(*a), S::place(*a), S::place(*c));
        assert(on::<P, S>(S::place(*a), S::place(*a), S::place(*b)));
        assert(on::<P, S>(S::place(*a), S::place(*a), S::place(*c)));
        assert(named::<P, S>(found@, S::place(*a), S::place(*b), S::place(*a), S::place(*c), S::place(*a)));
    }
    Ok(found)
}

}
