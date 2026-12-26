use crate::point::{Point, Vector, VertexChain};
use crate::signs::{
    Chains, MeetPoint, OrientOps, Space, crosses, meet, named, on, ordered, orient_ops, space_axioms, swapped, vertex_crosses,
};
use vstd::prelude::*;

verus! {

/// The sequence read by the crossing predicate has the stored length and direction at every index.
fn corners_follow_the_stored_ring<'a, X>(vertices: &'a [Vector], i: usize)
    requires i < vertices@.len(),
{
    let ring = VertexChain(vertices);
    let n = <VertexChain<'a> as Chains<Point<X>>>::count(&ring);
    assert(n == vertices@.len());
    let actual: Point<X> = ring.corner(i);
    let expected = Point::<X>::vertex(vertices[i]);
    assert(actual == expected);
}

/// Which arc is named first changes nothing.
proof fn crossing_is_symmetric<P>(s: Space<P>, a: int, b: int, c: int, d: int)
    requires space_axioms(s),
    ensures crosses(s, a, b, c, d) == crosses(s, c, d, a, b),
{}

/// Nor does the end at which an arc starts.
proof fn crossing_has_no_direction<P>(s: Space<P>, a: int, b: int, c: int, d: int)
    requires space_axioms(s),
    ensures crosses(s, a, b, c, d) == crosses(s, b, a, c, d),
{
    assert((s.turn)(a, b, c) == -(s.turn)(b, a, c));
    assert((s.turn)(a, b, d) == -(s.turn)(b, a, d));
}

/// Two arcs don't cross where the ends of one lie on one side of the other.
proof fn arcs_on_one_side_do_not_cross<P>(s: Space<P>, a: int, b: int, c: int, d: int)
    requires space_axioms(s), (s.turn)(a, b, c) == (s.turn)(a, b, d),
    ensures !crosses(s, a, b, c, d),
{
    assert(((s.turn)(a, b, c) == 0) == (a == b || b == c || c == a));
}

/// Of two different points, one comes first around o, counted from r.
proof fn one_of_two_comes_first<P>(s: Space<P>, r: int, x: int, y: int, o: int)
    requires space_axioms(s), x != y, x != o, y != o, r != o,
    ensures ordered(s, r, x, y, o) != ordered(s, r, y, x, o),
{
    swapped(s, o, r, x);
    swapped(s, o, r, y);
    swapped(s, o, x, y);
}

/// Where two arcs have one common vertex, one of the two counts as crossing the other, and not both. So a path that
/// passes a vertex of a chain changes its side once.
proof fn a_common_vertex_counts_once<P>(s: Space<P>, v: int, x: int, y: int)
    requires space_axioms(s), x != v, y != v, x != y, (s.fixed)(v) != v,
    ensures vertex_crosses(s, v, x, v, y) != vertex_crosses(s, v, y, v, x),
{
    one_of_two_comes_first(s, (s.fixed)(v), x, y, v);
}

/// An arc counts the same from both of its ends, and so does the other one.
proof fn a_common_vertex_has_no_direction<P>(s: Space<P>, a: int, b: int, c: int, d: int)
    requires space_axioms(s),
    ensures
        vertex_crosses(s, a, b, c, d) == vertex_crosses(s, b, a, c, d),
        vertex_crosses(s, a, b, c, d) == vertex_crosses(s, a, b, d, c),
{}

/// An arc that is one point crosses nothing.
proof fn a_point_crosses_nothing<P>(s: Space<P>, a: int, c: int, d: int)
    requires space_axioms(s),
    ensures !crosses(s, a, a, c, d), !vertex_crosses(s, a, a, c, d),
{}

/// Arcs with a common vertex meet, and the list of the points where they do is not empty.
fn arcs_with_a_common_vertex_meet<
    P, E, T,
    Same: Fn(T, &P, &P) -> Result<(T, bool), E>,
    Coincide: Fn(T, &P, &P) -> Result<(T, bool), E>,
    Opposite: Fn(T, &P, &P) -> Result<(T, bool), E>,
    Orient: Fn(T, &P, &P, &P) -> Result<(T, i8), E>,
    CoplanarSign: Fn(T, &P, &P, &P) -> Result<(T, i8), E>,
    Contains: Fn(T, &P, &P, &P) -> Result<(T, bool), E>,
    FixedDirection: Fn(&P) -> P,
    CrossingPoint: Fn(T, &P, &P, &P, &P) -> Result<(T, P), E>,
>(
    a: &P, b: &P, c: &P, state: T,
    by: &OrientOps<Same, Coincide, Opposite, Orient, CoplanarSign, Contains, FixedDirection, CrossingPoint>,
    Ghost(s): Ghost<Space<P>>,
) -> (out: Result<(T, Vec<MeetPoint<P>>), E>)
    requires
        orient_ops(*by, s),
        !(s.opposed)((s.place)(*a), (s.place)(*b)), !(s.opposed)((s.place)(*a), (s.place)(*c)),
    ensures out matches Ok((_, found)) ==> found@.len() > 0,
{
    let (state, found) = meet(a, b, a, c, state, by)?;
    proof {
        assert((s.holds)((s.place)(*a), (s.place)(*a), (s.place)(*b)));
        assert((s.holds)((s.place)(*a), (s.place)(*a), (s.place)(*c)));
        assert(on(s, (s.place)(*a), (s.place)(*a), (s.place)(*b)));
        assert(on(s, (s.place)(*a), (s.place)(*a), (s.place)(*c)));
        assert(named(s, found@, (s.place)(*a), (s.place)(*b), (s.place)(*a), (s.place)(*c), (s.place)(*a)));
    }
    Ok((state, found))
}

}
