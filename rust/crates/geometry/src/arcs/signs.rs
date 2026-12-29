//! What the signs of the orientation tests say of two arcs, and of a point and a closed chain of arcs.
//!
//! [`OrientOps`] supplies how three points turn, whether two are the same one, and whether an arc holds a point. All that is
//! decided here follows from its answers: whether two arcs cross, where they meet, and on which side of a chain a point
//! lies. `turn` is perturbed, so it is 0 for equal points alone; `flat` is the plain sign, 0 for each three points of one
//! great circle. The rules at a common vertex are those of S2 (Apache-2.0).
//! `verification/verus/arc_signs` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The point-predicate operations that the arc decisions rest on.
#[derive(Clone, Copy)]
pub(crate) struct OrientOps<Same, Coincide, Opposite, Orient, CoplanarSign, Contains, FixedDirection, CrossingPoint> {
    pub(crate) same: Same,
    pub(crate) coincide: Coincide,
    pub(crate) opposite: Opposite,
    pub(crate) orient: Orient,
    pub(crate) coplanar_sign: CoplanarSign,
    pub(crate) contains: Contains,
    pub(crate) fixed_direction: FixedDirection,
    pub(crate) crossing_point: CrossingPoint,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What a point is, as a number. Two points are the same one where their places are equal, and they name one direction
/// where the rays of their places are.
#[verifier::reject_recursive_types(P)]
pub ghost struct Space<P> {
    pub place: spec_fn(P) -> int,
    pub ray: spec_fn(int) -> int,
    /// +1 where z lies left of the arc from x to y, and -1 where it lies right of it, perturbed.
    pub turn: spec_fn(int, int, int) -> int,
    /// The same, or 0 where the three lie on one great circle.
    pub flat: spec_fn(int, int, int) -> int,
    /// The closed arc from x to y holds z.
    pub holds: spec_fn(int, int, int) -> bool,
    /// The two directions are opposite, so no one arc joins them.
    pub opposed: spec_fn(int, int) -> bool,
    /// The direction from x that decides on which side of x a chain through x passes.
    pub fixed: spec_fn(int) -> int,
}

pub open spec fn space_axioms<P>(s: Space<P>) -> bool {
    &&& forall|x: int, y: int, z: int|
        -1 <= (#[trigger] (s.turn)(x, y, z)) <= 1
        && (s.turn)(y, z, x) == (s.turn)(x, y, z)
        && (s.turn)(y, x, z) == -(s.turn)(x, y, z)
        && ((s.turn)(x, y, z) == 0) == (x == y || y == z || z == x)
    &&& forall|x: int, y: int, z: int|
        -1 <= (#[trigger] (s.flat)(x, y, z)) <= 1
        && ((s.flat)(x, y, z) != 0 ==> (s.turn)(x, y, z) == (s.flat)(x, y, z))
    &&& forall|x: int, y: int|
        #[trigger] (s.holds)(x, x, y)
    &&& forall|x: int, y: int|
        #[trigger] (s.holds)(y, x, y)
    &&& forall|z: int, x: int, y: int|
        (#[trigger] (s.holds)(z, x, y)) ==> (s.flat)(x, y, z) == 0
            && ((s.ray)(x) == (s.ray)(y) ==> (s.ray)(z) == (s.ray)(x))
    &&& forall|z: int, w: int, x: int, y: int|
        #[trigger] (s.ray)(z) == #[trigger] (s.ray)(w) && (s.ray)(x) != (s.ray)(y) && !(s.opposed)(x, y)
            && #[trigger] (s.holds)(z, x, y)
        ==> (s.holds)(w, x, y)
    &&& forall|x: int, y: int, z: int|
        #[trigger] (s.opposed)(x, z) && #[trigger] (s.opposed)(y, z)
        ==> (s.ray)(x) == (s.ray)(y)
}

pub(crate) open spec fn orient_ops_callable<
    P, E, T,
    Same: Fn(T, &P, &P) -> Result<(T, bool), E>,
    Coincide: Fn(T, &P, &P) -> Result<(T, bool), E>,
    Opposite: Fn(T, &P, &P) -> Result<(T, bool), E>,
    Orient: Fn(T, &P, &P, &P) -> Result<(T, i8), E>,
    CoplanarSign: Fn(T, &P, &P, &P) -> Result<(T, i8), E>,
    Contains: Fn(T, &P, &P, &P) -> Result<(T, bool), E>,
    FixedDirection: Fn(&P) -> P,
    CrossingPoint: Fn(T, &P, &P, &P, &P) -> Result<(T, P), E>,
>(ops: OrientOps<Same, Coincide, Opposite, Orient, CoplanarSign, Contains, FixedDirection, CrossingPoint>) -> bool {
    &&& forall|t: T, a: &P, b: &P| #[trigger] ops.same.requires((t, a, b))
    &&& forall|t: T, a: &P, b: &P| #[trigger] ops.coincide.requires((t, a, b))
    &&& forall|t: T, a: &P, b: &P| #[trigger] ops.opposite.requires((t, a, b))
    &&& forall|t: T, a: &P, b: &P, c: &P| #[trigger] ops.orient.requires((t, a, b, c))
    &&& forall|t: T, a: &P, b: &P, c: &P| #[trigger] ops.coplanar_sign.requires((t, a, b, c))
    &&& forall|t: T, p: &P, a: &P, b: &P| #[trigger] ops.contains.requires((t, p, a, b))
    &&& forall|p: &P| #[trigger] ops.fixed_direction.requires((p,))
    &&& exists|s: Space<P>| orient_ops(ops, s)
}

pub(crate) open spec fn orient_ops<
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
    ops: OrientOps<Same, Coincide, Opposite, Orient, CoplanarSign, Contains, FixedDirection, CrossingPoint>,
    s: Space<P>,
) -> bool {
    &&& space_axioms(s)
    &&& forall|t: T, a: &P, b: &P| #[trigger] ops.same.requires((t, a, b))
    &&& forall|t: T, a: &P, b: &P, out: Result<(T, bool), E>|
        #[trigger] ops.same.ensures((t, a, b), out) ==> (out matches Ok((_, same)) ==> same == ((s.place)(*a) == (s.place)(*b)))
    &&& forall|t: T, a: &P, b: &P| #[trigger] ops.coincide.requires((t, a, b))
    &&& forall|t: T, a: &P, b: &P, out: Result<(T, bool), E>|
        #[trigger] ops.coincide.ensures((t, a, b), out)
        ==> (out matches Ok((_, same)) ==> same == ((s.ray)((s.place)(*a)) == (s.ray)((s.place)(*b))))
    &&& forall|t: T, a: &P, b: &P| #[trigger] ops.opposite.requires((t, a, b))
    &&& forall|t: T, a: &P, b: &P, out: Result<(T, bool), E>|
        #[trigger] ops.opposite.ensures((t, a, b), out)
        ==> (out matches Ok((_, opp)) ==> opp == (s.opposed)((s.place)(*a), (s.place)(*b)))
    &&& forall|t: T, a: &P, b: &P, c: &P| #[trigger] ops.orient.requires((t, a, b, c))
    &&& forall|t: T, a: &P, b: &P, c: &P, out: Result<(T, i8), E>|
        #[trigger] ops.orient.ensures((t, a, b, c), out)
        ==> (out matches Ok((_, sign)) ==> sign as int == (s.turn)((s.place)(*a), (s.place)(*b), (s.place)(*c)))
    &&& forall|t: T, a: &P, b: &P, c: &P| #[trigger] ops.coplanar_sign.requires((t, a, b, c))
    &&& forall|t: T, a: &P, b: &P, c: &P, out: Result<(T, i8), E>|
        #[trigger] ops.coplanar_sign.ensures((t, a, b, c), out)
        ==> (out matches Ok((_, sign)) ==> sign as int == (s.flat)((s.place)(*a), (s.place)(*b), (s.place)(*c)))
    &&& forall|t: T, p: &P, a: &P, b: &P| #[trigger] ops.contains.requires((t, p, a, b))
    &&& forall|t: T, p: &P, a: &P, b: &P, out: Result<(T, bool), E>|
        #[trigger] ops.contains.ensures((t, p, a, b), out)
        ==> (out matches Ok((_, holds)) ==> holds == (s.holds)((s.place)(*p), (s.place)(*a), (s.place)(*b)))
    &&& forall|p: &P| #[trigger] ops.fixed_direction.requires((p,))
    &&& forall|p: &P, out: P|
        #[trigger] ops.fixed_direction.ensures((p,), out) ==> (s.place)(out) == (s.fixed)((s.place)(*p))
    &&& forall|t: T, a: &P, b: &P, c: &P, d: &P|
        crosses_plainly(s, (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d))
        ==> #[trigger] ops.crossing_point.requires((t, a, b, c, d))
    &&& forall|t: T, a: &P, b: &P, c: &P, d: &P, out: Result<(T, P), E>|
        crosses_plainly(s, (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d))
        && #[trigger] ops.crossing_point.ensures((t, a, b, c, d), out)
        ==> (out matches Ok((_, p)) ==> (s.holds)((s.place)(p), (s.place)(*a), (s.place)(*b))
            && (s.holds)((s.place)(p), (s.place)(*c), (s.place)(*d)))
}

/// The arcs a-b and c-d cross at a point inside both: c and d lie on different sides of a-b, a and b on different sides
/// of c-d, and the two turns belong to one crossing, not to one on each side of the sphere.
pub open spec fn crosses<P>(s: Space<P>, a: int, b: int, c: int, d: int) -> bool {
    let left = (s.turn)(a, b, c);
    &&& a != b && c != d && !shared(a, b, c, d)
    &&& (s.turn)(a, b, d) == -left && (s.turn)(c, d, a) == -left && (s.turn)(c, d, b) == left
}

pub open spec fn shared(a: int, b: int, c: int, d: int) -> bool { a == c || a == d || b == c || b == d }

/// From o, the points a, b and c are met in this order counterclockwise, starting from a.
pub open spec fn ordered<P>(s: Space<P>, a: int, b: int, c: int, o: int) -> bool {
    let ab = (s.turn)(o, a, b) >= 0;
    let bc = (s.turn)(o, b, c) >= 0;
    let ca = (s.turn)(o, c, a) > 0;
    (ab && bc) || (bc && ca) || (ca && ab)
}

/// At the common vertex v, the end `theirs` comes no later than the end `mine`, counted from the fixed direction of v.
pub open spec fn passes<P>(s: Space<P>, v: int, mine: int, theirs: int) -> bool {
    mine == theirs || ordered(s, (s.fixed)(v), theirs, mine, v)
}

/// Two arcs with a common vertex count as crossing.
pub open spec fn vertex_crosses<P>(s: Space<P>, a: int, b: int, c: int, d: int) -> bool {
    &&& a != b && c != d
    &&& (a == c && passes(s, a, b, d)) || (b == d && passes(s, b, a, c))
        || (a == d && passes(s, a, b, c)) || (b == c && passes(s, b, a, d))
}

/// The arc counts for the parity of a path.
pub open spec fn counts<P>(s: Space<P>, a: int, b: int, c: int, d: int) -> bool {
    crosses(s, a, b, c, d) || vertex_crosses(s, a, b, c, d)
}

/// The arc x-y holds z, also where x and y name one direction with vectors of two lengths.
pub open spec fn on<P>(s: Space<P>, z: int, x: int, y: int) -> bool {
    (s.holds)(z, x, y) || ((s.ray)(x) == (s.ray)(y) && (s.ray)(z) == (s.ray)(x))
}

/// The arcs cross by the plain signs, so no vertex of one is on the great circle of the other.
pub open spec fn crosses_plainly<P>(s: Space<P>, a: int, b: int, c: int, d: int) -> bool {
    let left = (s.flat)(a, b, c);
    &&& left != 0 && (s.ray)(a) != (s.ray)(b) && (s.ray)(c) != (s.ray)(d)
    &&& (s.flat)(a, b, d) == -left && (s.flat)(c, d, a) == -left && (s.flat)(c, d, b) == left
}

}

/// A point where two arcs `a`-`b` and `c`-`d` meet: one of their four vertices, or an interior crossing.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum MeetPoint<P> {
    A,
    B,
    C,
    D,
    Crossing(P),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn meet_place<P>(s: Space<P>, m: MeetPoint<P>, a: int, b: int, c: int, d: int) -> int {
    match m {
        MeetPoint::A => a,
        MeetPoint::B => b,
        MeetPoint::C => c,
        MeetPoint::D => d,
        MeetPoint::Crossing(p) => (s.place)(p),
    }
}

/// Some point of the list names the direction of z.
pub(crate) open spec fn named<P>(s: Space<P>, found: Seq<MeetPoint<P>>, a: int, b: int, c: int, d: int, z: int) -> bool {
    exists|i: int| 0 <= i < found.len() && (s.ray)(meet_place(s, #[trigger] found[i], a, b, c, d)) == (s.ray)(z)
}

/// Each point of the list is on both arcs.
pub(crate) open spec fn all_on<P>(s: Space<P>, found: Seq<MeetPoint<P>>, a: int, b: int, c: int, d: int) -> bool {
    forall|i: int| 0 <= i < found.len() ==>
        on(s, meet_place(s, #[trigger] found[i], a, b, c, d), a, b)
            && on(s, meet_place(s, found[i], a, b, c, d), c, d)
}

}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn after(i: int, count: int) -> int { if i + 1 == count { 0 } else { i + 1 } }

/// How often the path from x to y crosses the first `upto` arcs of a closed chain: whether that is an odd number.
#[verifier::opaque]
pub open spec fn odd<P>(s: Space<P>, x: int, y: int, chain: Seq<int>, upto: int) -> bool
    decreases upto,
{
    if upto <= 0 {
        false
    } else {
        odd(s, x, y, chain, upto - 1) != counts(s, x, y, chain[upto - 1], chain[after(upto - 1, chain.len() as int)])
    }
}

/// Some arc of the closed chain holds z.
pub open spec fn on_chain<P>(s: Space<P>, z: int, chain: Seq<int>) -> bool {
    exists|i: int| 0 <= i < chain.len() && #[trigger] (s.holds)(z, chain[i], chain[after(i, chain.len() as int)])
}

/// The left side of the chain has its vertex i, by the fixed direction of that vertex.
pub open spec fn corner_is_left<P>(s: Space<P>, chain: Seq<int>, i: int) -> bool {
    let before = if i == 0 { chain.len() - 1 } else { i - 1 };
    ordered(s, (s.fixed)(chain[i]), chain[before], chain[after(i, chain.len() as int)], chain[i])
}

/// Where the last two points change places, the turn changes its sign.
pub(crate) proof fn swapped<P>(s: Space<P>, x: int, y: int, z: int)
    requires space_axioms(s),
    ensures (s.turn)(x, z, y) == -(s.turn)(x, y, z),
{
    assert((s.turn)(x, z, y) == -(s.turn)(z, x, y));
    assert((s.turn)(z, x, y) == (s.turn)(x, y, z));
}

proof fn four_turns<P>(s: Space<P>, a: int, b: int, c: int, d: int)
    requires space_axioms(s),
    ensures
        (s.turn)(a, c, b) == -(s.turn)(a, b, c),
        (s.turn)(c, b, d) == -(s.turn)(c, d, b),
        (s.turn)(b, d, a) == (s.turn)(a, b, d),
        (s.turn)(d, a, c) == (s.turn)(c, d, a),
{
    swapped(s, a, b, c);
    swapped(s, c, d, b);
    assert((s.turn)(b, d, a) == (s.turn)(a, b, d));
    assert((s.turn)(d, a, c) == (s.turn)(c, d, a));
}

}

#[cfg(not(verus_keep_ghost))]
pub(crate) trait Listed<P> {}
#[cfg(not(verus_keep_ghost))]
impl<X> Listed<super::point::Point<X>> for super::point::VertexChain<'_> {}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) trait Listed<P> {
    /// The vertices, in their order.
    spec fn chain(&self) -> Seq<P>;
}

pub open spec fn places<P>(s: Space<P>, points: Seq<P>) -> Seq<int> {
    Seq::new(points.len(), |i: int| (s.place)(points[i]))
}

}

/// The vertices of a closed chain, each once. The last arc goes from the last vertex to the first.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) trait Chains<P>: Listed<P> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.chain().len()))]
    fn count(&self) -> usize;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires i < self.chain().len(),
        ensures out == self.chain()[i as int],
    ))]
    fn corner(&self, i: usize) -> P;
}

/// S2's crossing sign of the arcs a-b and c-d: +1 where they cross at a point inside both, 0 where they have a common
/// vertex, and -1 otherwise.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires orient_ops_callable(*by),
    ensures
        out matches Ok((_, sign)) ==> -1 <= sign <= 1
            && forall|s: Space<P>| #[trigger] orient_ops(*by, s) ==> {
                &&& (sign == 0) == shared((s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d))
                &&& (sign == 1) == crosses(s, (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d))
            },
))]
pub(crate) fn crossing<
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
    a: &P, b: &P, c: &P, d: &P, state: T,
    by: &OrientOps<Same, Coincide, Opposite, Orient, CoplanarSign, Contains, FixedDirection, CrossingPoint>,
) -> Result<(T, i8), E> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|s: Space<P>| #[trigger] orient_ops(*by, s) implies {
            let (pa, pb, pc, pd) = ((s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d));
            &&& (s.turn)(pa, pc, pb) == -(s.turn)(pa, pb, pc)
            &&& (s.turn)(pc, pb, pd) == -(s.turn)(pc, pd, pb)
            &&& (s.turn)(pb, pd, pa) == (s.turn)(pa, pb, pd)
            &&& (s.turn)(pd, pa, pc) == (s.turn)(pc, pd, pa)
        } by {
            four_turns(s, (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d));
        }
    }
    let (state, ac) = (by.same)(state, a, c)?;
    if ac { return Ok((state, 0)); }
    let (state, ad) = (by.same)(state, a, d)?;
    if ad { return Ok((state, 0)); }
    let (state, bc) = (by.same)(state, b, c)?;
    if bc { return Ok((state, 0)); }
    let (state, bd) = (by.same)(state, b, d)?;
    if bd {
        return Ok((state, 0));
    }
    let (state, ab) = (by.same)(state, a, b)?;
    if ab { return Ok((state, -1)); }
    let (state, cd) = (by.same)(state, c, d)?;
    if cd {
        return Ok((state, -1));
    }
    // The arcs cross exactly where ACB, CBD, BDA and DAC turn one way.
    let (state, acb) = (by.orient)(state, a, c, b)?;
    let (state, cbd) = (by.orient)(state, c, b, d)?;
    if cbd != acb { return Ok((state, -1)); }
    let (state, bda) = (by.orient)(state, b, d, a)?;
    if bda != acb { return Ok((state, -1)); }
    let (state, dac) = (by.orient)(state, d, a, c)?;
    if dac != acb {
        return Ok((state, -1));
    }
    Ok((state, 1))
}

/// Whether the arcs from `o` to a, b and c are met in this order counterclockwise around `o`, starting from a (S2's
/// `OrderedCCW`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires orient_ops_callable(*by),
    ensures
        out matches Ok((_, yes)) ==> forall|s: Space<P>| #[trigger] orient_ops(*by, s)
            ==> yes == ordered(s, (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*o)),
))]
pub(crate) fn ordered_ccw<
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
    a: &P, b: &P, c: &P, o: &P, state: T,
    by: &OrientOps<Same, Coincide, Opposite, Orient, CoplanarSign, Contains, FixedDirection, CrossingPoint>,
) -> Result<(T, bool), E> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|s: Space<P>| #[trigger] orient_ops(*by, s) implies {
            &&& (s.turn)((s.place)(*b), (s.place)(*o), (s.place)(*a)) == (s.turn)((s.place)(*o), (s.place)(*a), (s.place)(*b))
            &&& (s.turn)((s.place)(*c), (s.place)(*o), (s.place)(*b)) == (s.turn)((s.place)(*o), (s.place)(*b), (s.place)(*c))
            &&& (s.turn)((s.place)(*a), (s.place)(*o), (s.place)(*c)) == (s.turn)((s.place)(*o), (s.place)(*c), (s.place)(*a))
        } by {}
    }
    let mut count: u8 = 0;
    let (state, boa) = (by.orient)(state, b, o, a)?;
    if boa >= 0 {
        count += 1;
    }
    let (state, cob) = (by.orient)(state, c, o, b)?;
    if cob >= 0 {
        count += 1;
    }
    let (state, aoc) = (by.orient)(state, a, o, c)?;
    if aoc > 0 {
        count += 1;
    }
    Ok((state, count >= 2))
}

/// For two arcs with a common vertex, whether they cross in the sense that keeps the parity of crossings consistent around
/// the vertex (S2's `VertexCrossing`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires orient_ops_callable(*by),
    ensures
        out matches Ok((_, yes)) ==> forall|s: Space<P>| #[trigger] orient_ops(*by, s)
            ==> yes == vertex_crosses(s, (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d)),
))]
pub(crate) fn vertex_crossing<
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
    a: &P, b: &P, c: &P, d: &P, state: T,
    by: &OrientOps<Same, Coincide, Opposite, Orient, CoplanarSign, Contains, FixedDirection, CrossingPoint>,
) -> Result<(T, bool), E> {
    let (state, ab) = (by.same)(state, a, b)?;
    if ab { return Ok((state, false)); }
    let (state, cd) = (by.same)(state, c, d)?;
    if cd {
        return Ok((state, false));
    }
    let (state, ac) = (by.same)(state, a, c)?;
    if ac {
        let (state, bd) = (by.same)(state, b, d)?;
        if bd {
            return Ok((state, true));
        }
        let fixed = (by.fixed_direction)(a);
        let out = ordered_ccw(&fixed, d, b, a, state, by);
        return out;
    }
    let (state, bd) = (by.same)(state, b, d)?;
    if bd {
        let fixed = (by.fixed_direction)(b);
        let out = ordered_ccw(&fixed, c, a, b, state, by);
        return out;
    }
    let (state, ad) = (by.same)(state, a, d)?;
    if ad {
        let (state, bc) = (by.same)(state, b, c)?;
        if bc {
            return Ok((state, true));
        }
        let fixed = (by.fixed_direction)(a);
        let out = ordered_ccw(&fixed, c, b, a, state, by);
        return out;
    }
    let (state, bc) = (by.same)(state, b, c)?;
    if bc {
        let fixed = (by.fixed_direction)(b);
        let out = ordered_ccw(&fixed, d, a, b, state, by);
        return out;
    }
    Ok((state, false))
}

/// Whether the arc a-b crosses the arc c-d, where a common vertex counts by `vertex_crossing`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires orient_ops_callable(*by),
    ensures
        out matches Ok((_, yes)) ==> forall|s: Space<P>| #[trigger] orient_ops(*by, s)
            ==> yes == counts(s, (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d)),
))]
pub(crate) fn edge_or_vertex_crossing<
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
    a: &P, b: &P, c: &P, d: &P, state: T,
    by: &OrientOps<Same, Coincide, Opposite, Orient, CoplanarSign, Contains, FixedDirection, CrossingPoint>,
) -> Result<(T, bool), E> {
    let (state, sign) = crossing(a, b, c, d, state, by)?;
    if sign < 0 {
        return Ok((state, false));
    }
    if sign > 0 {
        return Ok((state, true));
    }
    let out = vertex_crossing(a, b, c, d, state, by);
    out
}

/// The point named by a meeting entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|s: Space<P>| #[trigger] (s.place)(*out) == meet_place(s, *m, (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d)),
))]
fn point_of<'a, P>(m: &'a MeetPoint<P>, a: &'a P, b: &'a P, c: &'a P, d: &'a P) -> &'a P {
    match m {
        MeetPoint::A => a,
        MeetPoint::B => b,
        MeetPoint::C => c,
        MeetPoint::D => d,
        MeetPoint::Crossing(p) => p,
    }
}

/// Adds a point, unless one of its direction is there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires orient_ops_callable(*by),
    ensures
        out is Ok ==> forall|s: Space<P>| #[trigger] orient_ops(*by, s)
            && (s.place)(*p) == meet_place(s, tag, (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d)) ==> {
            &&& named(s, final(found)@, (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d), (s.place)(*p))
            &&& (forall|z: int| #[trigger] named(s, old(found)@, (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d), z)
                ==> named(s, final(found)@, (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d), z))
            &&& (forall|i: int| 0 <= i < final(found)@.len()
                ==> meet_place(s, #[trigger] final(found)@[i], (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d)) == (s.place)(*p)
                    || (i < old(found)@.len() && final(found)@[i] == old(found)@[i]))
        },
))]
fn add<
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
    tag: MeetPoint<P>, p: &P, a: &P, b: &P, c: &P, d: &P, found: &mut Vec<MeetPoint<P>>, mut state: T,
    by: &OrientOps<Same, Coincide, Opposite, Orient, CoplanarSign, Contains, FixedDirection, CrossingPoint>,
) -> Result<T, E> {
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant orient_ops_callable(*by), i <= found@.len(), found@ == old(found)@,
        decreases found@.len() - i,
    ))]
    while i < found.len() {
        let existing = point_of(&found[i], a, b, c, d);
        let (next, same_ray) = (by.coincide)(state, p, existing)?;
        state = next;
        if same_ray {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|s: Space<P>| #[trigger] orient_ops(*by, s) implies
                    (s.ray)(meet_place(s, found@[i as int], (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d))) == (s.ray)((s.place)(*p)) by {}
            }
            return Ok(state);
        }
        i += 1;
    }
    found.push(tag);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|s: Space<P>| #[trigger] orient_ops(*by, s)
            && (s.place)(*p) == meet_place(s, tag, (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d)) implies {
            &&& named(s, found@, (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d), (s.place)(*p))
            &&& (forall|z: int| #[trigger] named(s, old(found)@, (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d), z)
                ==> named(s, found@, (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d), z))
            &&& (forall|i: int| 0 <= i < found@.len()
                ==> meet_place(s, #[trigger] found@[i], (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d)) == (s.place)(*p)
                    || (i < old(found)@.len() && found@[i] == old(found)@[i]))
        } by {
            assert(meet_place(s, found@[found@.len() - 1], (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d)) == (s.place)(*p));
            assert forall|z: int| #[trigger] named(s, old(found)@, (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d), z)
                implies named(s, found@, (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d), z) by {
                let k = choose|k: int| 0 <= k < old(found)@.len()
                    && (s.ray)(meet_place(s, #[trigger] old(found)@[k], (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d))) == (s.ray)(z);
                assert(found@[k] == old(found)@[k]);
            }
        }
    }
    Ok(state)
}

/// The points where the closed arcs a-b and c-d meet: a crossing, the vertices of one on the other, or the ends of a
/// common stretch. Neither arc joins opposite directions.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires orient_ops_callable(*by),
    ensures
        out matches Ok((_, found)) ==> forall|s: Space<P>| #[trigger] orient_ops(*by, s)
            && !(s.opposed)((s.place)(*a), (s.place)(*b)) && !(s.opposed)((s.place)(*c), (s.place)(*d)) ==> {
            &&& all_on(s, found@, (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d))
            &&& (forall|z: int| (z == (s.place)(*a) || z == (s.place)(*b) || z == (s.place)(*c) || z == (s.place)(*d))
                && on(s, z, (s.place)(*a), (s.place)(*b)) && on(s, z, (s.place)(*c), (s.place)(*d))
                ==> #[trigger] named(s, found@, (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d), z))
            &&& (crosses_plainly(s, (s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d))
                ==> found@.len() > 0)
        },
))]
pub(crate) fn meet<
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
    a: &P, b: &P, c: &P, d: &P, state: T,
    by: &OrientOps<Same, Coincide, Opposite, Orient, CoplanarSign, Contains, FixedDirection, CrossingPoint>,
) -> Result<(T, Vec<MeetPoint<P>>), E> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|s: Space<P>| #[trigger] orient_ops(*by, s) implies {
            let (pa, pb, pc, pd) = ((s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d));
            (s.holds)(pa, pa, pb) && (s.holds)(pb, pa, pb) && (s.holds)(pc, pc, pd) && (s.holds)(pd, pc, pd)
        } by {}
    }
    let mut found: Vec<MeetPoint<P>> = Vec::new();
    let (mut state, ab_coincide) = (by.coincide)(state, a, b)?;
    let (mut state, cd_coincide) = if ab_coincide { (state, false) } else { (by.coincide)(state, c, d)? };
    if ab_coincide || cd_coincide {
        let first_is_a_point = ab_coincide;
        let (tag, p, e, f) = if first_is_a_point { (MeetPoint::A, a, c, d) } else { (MeetPoint::C, c, a, b) };
        let (next, point) = (by.coincide)(state, e, f)?;
        state = next;
        #[cfg(verus_keep_ghost)]
        proof! {
            if !point {
                assert forall|s: Space<P>| #[trigger] orient_ops(*by, s)
                    && !(s.opposed)((s.place)(*a), (s.place)(*b)) && !(s.opposed)((s.place)(*c), (s.place)(*d)) implies {
                    let (pa, pb, pc, pd) = ((s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d));
                    if first_is_a_point {
                        &&& ((s.ray)(pb) == (s.ray)(pa) ==> (s.holds)(pb, pc, pd) == (s.holds)(pa, pc, pd))
                        &&& ((s.ray)(pc) == (s.ray)(pa) ==> (s.holds)(pc, pc, pd) == (s.holds)(pa, pc, pd))
                        &&& ((s.ray)(pd) == (s.ray)(pa) ==> (s.holds)(pd, pc, pd) == (s.holds)(pa, pc, pd))
                    } else {
                        &&& ((s.ray)(pd) == (s.ray)(pc) ==> (s.holds)(pd, pa, pb) == (s.holds)(pc, pa, pb))
                        &&& ((s.ray)(pa) == (s.ray)(pc) ==> (s.holds)(pa, pa, pb) == (s.holds)(pc, pa, pb))
                        &&& ((s.ray)(pb) == (s.ray)(pc) ==> (s.holds)(pb, pa, pb) == (s.holds)(pc, pa, pb))
                    }
                } by {}
            }
        }
        let (next, meets) = if point { (by.coincide)(state, p, e)? } else { (by.contains)(state, p, e, f)? };
        state = next;
        if meets {
            let next = add(tag, p, a, b, c, d, &mut found, state, by)?;
            state = next;
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|s: Space<P>| #[trigger] orient_ops(*by, s)
                    && !(s.opposed)((s.place)(*a), (s.place)(*b)) && !(s.opposed)((s.place)(*c), (s.place)(*d)) implies {
                    let (pa, pb, pc, pd) = ((s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d));
                    forall|z: int| (s.ray)(z) == (s.ray)((s.place)(*p)) ==> #[trigger] named(s, found@, pa, pb, pc, pd, z)
                } by {
                    let (pa, pb, pc, pd) = ((s.place)(*a), (s.place)(*b), (s.place)(*c), (s.place)(*d));
                    assert((s.ray)(meet_place(s, found@[0], pa, pb, pc, pd)) == (s.ray)((s.place)(*p)));
                    assert forall|z: int| (s.ray)(z) == (s.ray)((s.place)(*p)) implies #[trigger] named(s, found@, pa, pb, pc, pd, z) by {
                        assert((s.ray)(meet_place(s, found@[0], pa, pb, pc, pd)) == (s.ray)(z));
                    }
                }
            }
        }
        return Ok((state, found));
    }
    let (state, sc) = (by.coplanar_sign)(state, a, b, c)?;
    let (state, sd) = (by.coplanar_sign)(state, a, b, d)?;
    let (state, sa) = (by.coplanar_sign)(state, c, d, a)?;
    let (mut state, sb) = (by.coplanar_sign)(state, c, d, b)?;
    if sc == 0 && sd == 0 {
        // One great circle: the common stretch ends at vertices.
        let (next, a_ab) = (by.contains)(state, a, a, b)?; state = next;
        let (next, a_cd) = if a_ab { (by.contains)(state, a, c, d)? } else { (state, false) }; state = next;
        if a_ab && a_cd {
            let next = add(MeetPoint::A, a, a, b, c, d, &mut found, state, by)?; state = next;
        }
        let (next, b_ab) = (by.contains)(state, b, a, b)?; state = next;
        let (next, b_cd) = if b_ab { (by.contains)(state, b, c, d)? } else { (state, false) }; state = next;
        if b_ab && b_cd {
            let next = add(MeetPoint::B, b, a, b, c, d, &mut found, state, by)?; state = next;
        }
        let (next, c_ab) = (by.contains)(state, c, a, b)?; state = next;
        let (next, c_cd) = if c_ab { (by.contains)(state, c, c, d)? } else { (state, false) }; state = next;
        if c_ab && c_cd {
            let next = add(MeetPoint::C, c, a, b, c, d, &mut found, state, by)?; state = next;
        }
        let (next, d_ab) = (by.contains)(state, d, a, b)?; state = next;
        let (next, d_cd) = if d_ab { (by.contains)(state, d, c, d)? } else { (state, false) }; state = next;
        if d_ab && d_cd {
            let next = add(MeetPoint::D, d, a, b, c, d, &mut found, state, by)?; state = next;
        }
        return Ok((state, found));
    }
    if sc == 0 || sd == 0 || sa == 0 || sb == 0 {
        // A vertex on the great circle of the other arc: the only place where they can meet.
        if sc == 0 {
            let (next, has_c) = (by.contains)(state, c, a, b)?; state = next;
            if has_c {
                let next = add(MeetPoint::C, c, a, b, c, d, &mut found, state, by)?; state = next;
            }
        }
        if sd == 0 {
            let (next, has_d) = (by.contains)(state, d, a, b)?; state = next;
            if has_d {
                let next = add(MeetPoint::D, d, a, b, c, d, &mut found, state, by)?; state = next;
            }
        }
        if sa == 0 {
            let (next, has_a) = (by.contains)(state, a, c, d)?; state = next;
            if has_a {
                let next = add(MeetPoint::A, a, a, b, c, d, &mut found, state, by)?; state = next;
            }
        }
        if sb == 0 {
            let (next, has_b) = (by.contains)(state, b, c, d)?; state = next;
            if has_b {
                let next = add(MeetPoint::B, b, a, b, c, d, &mut found, state, by)?; state = next;
            }
        }
        return Ok((state, found));
    }
    // ACB, CBD, BDA and DAC are -sc, -sb, sd and sa.
    if sa == sd && sb == sc && sa != sb {
        #[cfg(verus_keep_ghost)]
        proof! {
            let witness = choose|s: Space<P>| orient_ops(*by, s);
            assert(crosses_plainly(witness, (witness.place)(*a), (witness.place)(*b), (witness.place)(*c), (witness.place)(*d)));
        }
        let (next, p) = (by.crossing_point)(state, a, b, c, d)?;
        state = next;
        found.push(MeetPoint::Crossing(p));
    }
    Ok((state, found))
}

/// Whether the path from `from` to `to` crosses the closed chain an odd number of times.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires orient_ops_callable(*by),
    ensures
        out matches Ok((_, yes)) ==> forall|s: Space<P>| #[trigger] orient_ops(*by, s)
            ==> yes == odd(s, (s.place)(*from), (s.place)(*to), places(s, chain.chain()), places(s, chain.chain()).len() as int),
))]
pub(crate) fn crosses_oddly<
    P, E, T, C: Chains<P> + ?Sized,
    Same: Fn(T, &P, &P) -> Result<(T, bool), E>,
    Coincide: Fn(T, &P, &P) -> Result<(T, bool), E>,
    Opposite: Fn(T, &P, &P) -> Result<(T, bool), E>,
    Orient: Fn(T, &P, &P, &P) -> Result<(T, i8), E>,
    CoplanarSign: Fn(T, &P, &P, &P) -> Result<(T, i8), E>,
    Contains: Fn(T, &P, &P, &P) -> Result<(T, bool), E>,
    FixedDirection: Fn(&P) -> P,
    CrossingPoint: Fn(T, &P, &P, &P, &P) -> Result<(T, P), E>,
>(
    from: &P, to: &P, chain: &C, mut state: T,
    by: &OrientOps<Same, Coincide, Opposite, Orient, CoplanarSign, Contains, FixedDirection, CrossingPoint>,
) -> Result<(T, bool), E> {
    let n = chain.count();
    let mut yes = false;
    let mut i: usize = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|s: Space<P>| #[trigger] orient_ops(*by, s) implies
            !odd(s, (s.place)(*from), (s.place)(*to), places(s, chain.chain()), 0) by { reveal(odd); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            orient_ops_callable(*by),
            i <= n, n == chain.chain().len(),
            forall|s: Space<P>| #[trigger] orient_ops(*by, s)
                ==> yes == odd(s, (s.place)(*from), (s.place)(*to), places(s, chain.chain()), i as int),
        decreases n - i,
    ))]
    while i < n {
        let (a, b) = (chain.corner(i), chain.corner(if i + 1 == n { 0 } else { i + 1 }));
        let (next, crossed) = edge_or_vertex_crossing(from, to, &a, &b, state, by)?;
        #[cfg(verus_keep_ghost)]
        proof! { reveal(odd); }
        state = next;
        yes = yes != crossed;
        i += 1;
    }
    Ok((state, yes))
}

/// Where a point lies: None on the chain, and else whether it is on the left side, when `left` tells whether `reference`
/// is there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires orient_ops_callable(*by),
    ensures
        out matches Ok((_, None)) ==> forall|s: Space<P>| #[trigger] orient_ops(*by, s)
            ==> on_chain(s, (s.place)(*p), places(s, chain.chain())),
        out matches Ok((_, Some(inside))) ==> forall|s: Space<P>| #[trigger] orient_ops(*by, s) ==> {
            &&& !on_chain(s, (s.place)(*p), places(s, chain.chain()))
            &&& inside == (left != ((s.ray)((s.place)(*p)) != (s.ray)((s.place)(*reference))
                && odd(s, (s.place)(*reference), (s.place)(*p), places(s, chain.chain()), places(s, chain.chain()).len() as int)))
        },
))]
pub(crate) fn located<
    P, E, T, C: Chains<P> + ?Sized,
    Same: Fn(T, &P, &P) -> Result<(T, bool), E>,
    Coincide: Fn(T, &P, &P) -> Result<(T, bool), E>,
    Opposite: Fn(T, &P, &P) -> Result<(T, bool), E>,
    Orient: Fn(T, &P, &P, &P) -> Result<(T, i8), E>,
    CoplanarSign: Fn(T, &P, &P, &P) -> Result<(T, i8), E>,
    Contains: Fn(T, &P, &P, &P) -> Result<(T, bool), E>,
    FixedDirection: Fn(&P) -> P,
    CrossingPoint: Fn(T, &P, &P, &P, &P) -> Result<(T, P), E>,
>(
    p: &P, reference: &P, left: bool, chain: &C, mut state: T,
    by: &OrientOps<Same, Coincide, Opposite, Orient, CoplanarSign, Contains, FixedDirection, CrossingPoint>,
) -> Result<(T, Option<bool>), E> {
    let n = chain.count();
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            orient_ops_callable(*by),
            i <= n, n == chain.chain().len(),
            forall|s: Space<P>| #[trigger] orient_ops(*by, s) ==>
                forall|k: int| 0 <= k < i ==> !#[trigger] (s.holds)((s.place)(*p), places(s, chain.chain())[k], places(s, chain.chain())[after(k, n as int)]),
        decreases n - i,
    ))]
    while i < n {
        let (a, b) = (chain.corner(i), chain.corner(if i + 1 == n { 0 } else { i + 1 }));
        let (next, on_edge) = (by.contains)(state, p, &a, &b)?;
        state = next;
        if on_edge {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|s: Space<P>| #[trigger] orient_ops(*by, s) implies
                    on_chain(s, (s.place)(*p), places(s, chain.chain())) by {
                    let ch = places(s, chain.chain());
                    assert((s.holds)((s.place)(*p), ch[i as int], ch[after(i as int, ch.len() as int)]));
                }
            }
            return Ok((state, None));
        }
        i += 1;
    }
    let (state, same_ref) = (by.coincide)(state, p, reference)?;
    if same_ref {
        return Ok((state, Some(left)));
    }
    let (state, crossed) = crosses_oddly(reference, p, chain, state, by)?;
    Ok((state, Some(left != crossed)))
}

/// Whether the left side of the chain has `reference`. A vertex that is not opposite to it is on the left side where its
/// fixed direction points there, and the parity of the crossings carries that to the reference.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        orient_ops_callable(*by),
        chain.chain().len() >= 3,
    ensures
        out matches Ok((_, left)) ==> forall|s: Space<P>| #[trigger] orient_ops(*by, s)
            && (forall|i: int| 0 <= i < places(s, chain.chain()).len() ==>
                (s.ray)(#[trigger] places(s, chain.chain())[i]) != (s.ray)(places(s, chain.chain())[after(i, places(s, chain.chain()).len() as int)]))
            ==> exists|i: int| 0 <= i < places(s, chain.chain()).len()
                && !(s.opposed)(#[trigger] places(s, chain.chain())[i], (s.place)(*reference))
                && left == (corner_is_left(s, places(s, chain.chain()), i)
                    != odd(s, (s.place)(*reference), places(s, chain.chain())[i], places(s, chain.chain()), places(s, chain.chain()).len() as int)),
))]
pub(crate) fn has_on_its_left<
    P, E, T, C: Chains<P> + ?Sized,
    Same: Fn(T, &P, &P) -> Result<(T, bool), E>,
    Coincide: Fn(T, &P, &P) -> Result<(T, bool), E>,
    Opposite: Fn(T, &P, &P) -> Result<(T, bool), E>,
    Orient: Fn(T, &P, &P, &P) -> Result<(T, i8), E>,
    CoplanarSign: Fn(T, &P, &P, &P) -> Result<(T, i8), E>,
    Contains: Fn(T, &P, &P, &P) -> Result<(T, bool), E>,
    FixedDirection: Fn(&P) -> P,
    CrossingPoint: Fn(T, &P, &P, &P, &P) -> Result<(T, P), E>,
>(
    reference: &P, chain: &C, state: T,
    by: &OrientOps<Same, Coincide, Opposite, Orient, CoplanarSign, Contains, FixedDirection, CrossingPoint>,
) -> Result<(T, bool), E> {
    let n = chain.count();
    // At most one vertex is opposite to the reference.
    let second = chain.corner(1);
    let (state, opposed) = (by.opposite)(state, &second, reference)?;
    let i: usize = if opposed { 2 } else { 1 };
    let (a, b, c) = (chain.corner(i - 1), chain.corner(i), chain.corner(if i + 1 == n { 0 } else { i + 1 }));
    let fixed = (by.fixed_direction)(&b);
    let (state, inside) = ordered_ccw(&fixed, &a, &c, &b, state, by)?;
    let (state, crossed) = crosses_oddly(reference, &b, chain, state, by)?;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|s: Space<P>| #[trigger] orient_ops(*by, s)
            && (forall|k: int| 0 <= k < places(s, chain.chain()).len() ==>
                (s.ray)(#[trigger] places(s, chain.chain())[k]) != (s.ray)(places(s, chain.chain())[after(k, places(s, chain.chain()).len() as int)]))
            implies !(s.opposed)(places(s, chain.chain())[i as int], (s.place)(*reference))
                && (inside != crossed) == (corner_is_left(s, places(s, chain.chain()), i as int)
                    != odd(s, (s.place)(*reference), places(s, chain.chain())[i as int], places(s, chain.chain()), places(s, chain.chain()).len() as int)) by {
            if (s.opposed)(places(s, chain.chain())[1], (s.place)(*reference)) && (s.opposed)(places(s, chain.chain())[2], (s.place)(*reference)) {
                assert(after(1, places(s, chain.chain()).len() as int) == 2);
            }
            assert((s.place)(b) == places(s, chain.chain())[i as int]);
        }
    }
    Ok((state, inside != crossed))
}
