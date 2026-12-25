//! What the signs of the orientation tests say of two arcs, and of a point and a closed chain of arcs.
//!
//! `Orients` tells how three points turn, whether two are the same one, and whether an arc holds a point. All that is
//! decided here follows from its answers: whether two arcs cross, where they meet, and on which side of a chain a point
//! lies. `turn` is perturbed, so it is 0 for equal points alone; `flat` is the plain sign, 0 for each three points of one
//! great circle. The rules at a common vertex are those of S2 (Apache-2.0).
//! `verification/verus/arc_signs` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(not(verus_keep_ghost))]
pub trait Names<P> {}
#[cfg(not(verus_keep_ghost))]
impl<P, T: ?Sized> Names<P> for T {}

#[cfg(verus_keep_ghost)]
verus! {

/// What a point is, as a number. Two points are the same one where their places are equal, and they name one direction
/// where the rays of their places are.
pub trait Names<P> {
    spec fn place(p: P) -> int;
    spec fn ray(x: int) -> int;
    /// +1 where z lies left of the arc from x to y, and -1 where it lies right of it, perturbed.
    spec fn turn(x: int, y: int, z: int) -> int;
    /// The same, or 0 where the three lie on one great circle.
    spec fn flat(x: int, y: int, z: int) -> int;
    /// The closed arc from x to y holds z.
    spec fn holds(z: int, x: int, y: int) -> bool;
    /// The two directions are opposite, so no one arc joins them.
    spec fn opposed(x: int, y: int) -> bool;
    /// The direction from x that decides on which side of x a chain through x passes.
    spec fn fixed(x: int) -> int;

    proof fn turns(x: int, y: int, z: int)
        ensures
            -1 <= Self::turn(x, y, z) <= 1,
            Self::turn(y, z, x) == Self::turn(x, y, z),
            Self::turn(y, x, z) == -Self::turn(x, y, z),
            (Self::turn(x, y, z) == 0) == (x == y || y == z || z == x);

    proof fn flats(x: int, y: int, z: int)
        ensures
            -1 <= Self::flat(x, y, z) <= 1,
            Self::flat(x, y, z) != 0 ==> Self::turn(x, y, z) == Self::flat(x, y, z);

    /// An arc holds its ends, and nothing that is off its great circle.
    proof fn arcs(z: int, x: int, y: int)
        ensures
            Self::holds(x, x, y),
            Self::holds(y, x, y),
            Self::holds(z, x, y) ==> Self::flat(x, y, z) == 0,
            Self::ray(x) == Self::ray(y) && Self::holds(z, x, y) ==> Self::ray(z) == Self::ray(x);

    /// An arc holds a direction, however long the vector that names it is.
    proof fn holds_a_direction(z: int, w: int, x: int, y: int)
        requires Self::ray(z) == Self::ray(w), Self::ray(x) != Self::ray(y), !Self::opposed(x, y),
        ensures Self::holds(z, x, y) == Self::holds(w, x, y);

    /// One direction alone is opposite to another.
    proof fn one_is_opposed(x: int, y: int, z: int)
        requires Self::opposed(x, z), Self::opposed(y, z),
        ensures Self::ray(x) == Self::ray(y);
}

/// The arcs a-b and c-d cross at a point inside both: c and d lie on different sides of a-b, a and b on different sides
/// of c-d, and the two turns belong to one crossing, not to one on each side of the sphere.
pub open spec fn crosses<P, S: Names<P>>(a: int, b: int, c: int, d: int) -> bool {
    let left = S::turn(a, b, c);
    &&& a != b && c != d && !shared(a, b, c, d)
    &&& S::turn(a, b, d) == -left && S::turn(c, d, a) == -left && S::turn(c, d, b) == left
}

pub open spec fn shared(a: int, b: int, c: int, d: int) -> bool { a == c || a == d || b == c || b == d }

/// From o, the points a, b and c are met in this order counterclockwise, starting from a.
pub open spec fn ordered<P, S: Names<P>>(a: int, b: int, c: int, o: int) -> bool {
    let ab = S::turn(o, a, b) >= 0;
    let bc = S::turn(o, b, c) >= 0;
    let ca = S::turn(o, c, a) > 0;
    (ab && bc) || (bc && ca) || (ca && ab)
}

/// At the common vertex v, the end `theirs` comes no later than the end `mine`, counted from the fixed direction of v.
pub open spec fn passes<P, S: Names<P>>(v: int, mine: int, theirs: int) -> bool {
    mine == theirs || ordered::<P, S>(S::fixed(v), theirs, mine, v)
}

/// Two arcs with a common vertex count as crossing.
pub open spec fn vertex_crosses<P, S: Names<P>>(a: int, b: int, c: int, d: int) -> bool {
    &&& a != b && c != d
    &&& (a == c && passes::<P, S>(a, b, d)) || (b == d && passes::<P, S>(b, a, c))
        || (a == d && passes::<P, S>(a, b, c)) || (b == c && passes::<P, S>(b, a, d))
}

/// The arc counts for the parity of a path.
pub open spec fn counts<P, S: Names<P>>(a: int, b: int, c: int, d: int) -> bool {
    crosses::<P, S>(a, b, c, d) || vertex_crosses::<P, S>(a, b, c, d)
}

/// The arc x-y holds z, also where x and y name one direction with vectors of two lengths.
pub open spec fn on<P, S: Names<P>>(z: int, x: int, y: int) -> bool {
    S::holds(z, x, y) || (S::ray(x) == S::ray(y) && S::ray(z) == S::ray(x))
}

/// The arcs cross by the plain signs, so no vertex of one is on the great circle of the other.
pub open spec fn crosses_plainly<P, S: Names<P>>(a: int, b: int, c: int, d: int) -> bool {
    let left = S::flat(a, b, c);
    &&& left != 0 && S::ray(a) != S::ray(b) && S::ray(c) != S::ray(d)
    &&& S::flat(a, b, d) == -left && S::flat(c, d, a) == -left && S::flat(c, d, b) == left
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

pub(crate) open spec fn meet_place<P, S: Names<P>>(m: MeetPoint<P>, a: int, b: int, c: int, d: int) -> int {
    match m {
        MeetPoint::A => a,
        MeetPoint::B => b,
        MeetPoint::C => c,
        MeetPoint::D => d,
        MeetPoint::Crossing(p) => S::place(p),
    }
}

/// Some point of the list names the direction of z.
pub(crate) open spec fn named<P, S: Names<P>>(found: Seq<MeetPoint<P>>, a: int, b: int, c: int, d: int, z: int) -> bool {
    exists|i: int| 0 <= i < found.len() && S::ray(meet_place::<P, S>(#[trigger] found[i], a, b, c, d)) == S::ray(z)
}

/// Each point of the list is on both arcs.
pub(crate) open spec fn all_on<P, S: Names<P>>(found: Seq<MeetPoint<P>>, a: int, b: int, c: int, d: int) -> bool {
    forall|i: int| 0 <= i < found.len() ==>
        on::<P, S>(meet_place::<P, S>(#[trigger] found[i], a, b, c, d), a, b)
            && on::<P, S>(meet_place::<P, S>(found[i], a, b, c, d), c, d)
}

}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn after(i: int, count: int) -> int { if i + 1 == count { 0 } else { i + 1 } }

/// How often the path from x to y crosses the first `upto` arcs of a closed chain: whether that is an odd number.
pub open spec fn odd<P, S: Names<P>>(x: int, y: int, chain: Seq<int>, upto: int) -> bool
    decreases upto,
{
    if upto <= 0 {
        false
    } else {
        odd::<P, S>(x, y, chain, upto - 1) != counts::<P, S>(x, y, chain[upto - 1], chain[after(upto - 1, chain.len() as int)])
    }
}

/// Some arc of the closed chain holds z.
pub open spec fn on_chain<P, S: Names<P>>(z: int, chain: Seq<int>) -> bool {
    exists|i: int| 0 <= i < chain.len() && #[trigger] S::holds(z, chain[i], chain[after(i, chain.len() as int)])
}

/// The left side of the chain has its vertex i, by the fixed direction of that vertex.
pub open spec fn corner_is_left<P, S: Names<P>>(chain: Seq<int>, i: int) -> bool {
    let before = if i == 0 { chain.len() - 1 } else { i - 1 };
    ordered::<P, S>(S::fixed(chain[i]), chain[before], chain[after(i, chain.len() as int)], chain[i])
}

/// Where the last two points change places, the turn changes its sign.
pub(crate) proof fn swapped<P, S: Names<P>>(x: int, y: int, z: int)
    ensures S::turn(x, z, y) == -S::turn(x, y, z),
{
    S::turns(x, z, y);
    S::turns(z, x, y);
}

proof fn four_turns<P, S: Names<P>>(a: int, b: int, c: int, d: int)
    ensures
        S::turn(a, c, b) == -S::turn(a, b, c),
        S::turn(c, b, d) == -S::turn(c, d, b),
        S::turn(b, d, a) == S::turn(a, b, d),
        S::turn(d, a, c) == S::turn(c, d, a),
{
    swapped::<P, S>(a, b, c);
    swapped::<P, S>(c, d, b);
    S::turns(a, b, d);
    S::turns(d, a, c);
    S::turns(c, d, a);
}

}

/// The tests on points that the decisions rest on.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) trait Orients<P, E>: Names<P> + Sized {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out matches Ok(same) ==> same == (Self::place(*a) == Self::place(*b)),
    ))]
    fn same(&mut self, a: &P, b: &P) -> Result<bool, E>;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out matches Ok(same) ==> same == (Self::ray(Self::place(*a)) == Self::ray(Self::place(*b))),
    ))]
    fn coincide(&mut self, a: &P, b: &P) -> Result<bool, E>;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out matches Ok(opposed) ==> opposed == Self::opposed(Self::place(*a), Self::place(*b)),
    ))]
    fn opposite(&mut self, a: &P, b: &P) -> Result<bool, E>;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out matches Ok(sign) ==> sign as int == Self::turn(Self::place(*a), Self::place(*b), Self::place(*c)),
    ))]
    fn orient(&mut self, a: &P, b: &P, c: &P) -> Result<i8, E>;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out matches Ok(sign) ==> sign as int == Self::flat(Self::place(*a), Self::place(*b), Self::place(*c)),
    ))]
    fn coplanar_sign(&mut self, a: &P, b: &P, c: &P) -> Result<i8, E>;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out matches Ok(holds) ==> holds == Self::holds(Self::place(*p), Self::place(*a), Self::place(*b)),
    ))]
    fn contains(&mut self, p: &P, a: &P, b: &P) -> Result<bool, E>;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures Self::place(out) == Self::fixed(Self::place(*p)),
    ))]
    fn fixed_direction(&self, p: &P) -> P;

    /// The point inside both arcs where they cross.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires crosses_plainly::<P, Self>(Self::place(*a), Self::place(*b), Self::place(*c), Self::place(*d)),
        ensures out matches Ok(p) ==> Self::holds(Self::place(p), Self::place(*a), Self::place(*b))
            && Self::holds(Self::place(p), Self::place(*c), Self::place(*d)),
    ))]
    fn crossing_point(&mut self, a: &P, b: &P, c: &P, d: &P) -> Result<P, E>;
}

#[cfg(not(verus_keep_ghost))]
pub(crate) trait Listed<P> {}
#[cfg(not(verus_keep_ghost))]
impl<P, T: ?Sized> Listed<P> for T {}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) trait Listed<P> {
    /// The vertices, in their order.
    spec fn chain(&self) -> Seq<P>;
}

pub open spec fn places<P, S: Names<P>>(points: Seq<P>) -> Seq<int> {
    Seq::new(points.len(), |i: int| S::place(points[i]))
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
    ensures
        out matches Ok(sign) ==> -1 <= sign <= 1
            && (sign == 0) == shared(S::place(*a), S::place(*b), S::place(*c), S::place(*d))
            && (sign == 1) == crosses::<P, S>(S::place(*a), S::place(*b), S::place(*c), S::place(*d)),
))]
pub(crate) fn crossing<P, E, S: Orients<P, E>>(a: &P, b: &P, c: &P, d: &P, by: &mut S) -> Result<i8, E> {
    #[cfg(verus_keep_ghost)]
    proof! { four_turns::<P, S>(S::place(*a), S::place(*b), S::place(*c), S::place(*d)); }
    if by.same(a, c)? || by.same(a, d)? || by.same(b, c)? || by.same(b, d)? {
        return Ok(0);
    }
    if by.same(a, b)? || by.same(c, d)? {
        return Ok(-1);
    }
    // The arcs cross exactly where ACB, CBD, BDA and DAC turn one way.
    let acb = by.orient(a, c, b)?;
    if by.orient(c, b, d)? != acb || by.orient(b, d, a)? != acb || by.orient(d, a, c)? != acb {
        return Ok(-1);
    }
    Ok(1)
}

/// Whether the arcs from `o` to a, b and c are met in this order counterclockwise around `o`, starting from a (S2's
/// `OrderedCCW`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out matches Ok(yes) ==> yes == ordered::<P, S>(S::place(*a), S::place(*b), S::place(*c), S::place(*o)),
))]
pub(crate) fn ordered_ccw<P, E, S: Orients<P, E>>(a: &P, b: &P, c: &P, o: &P, by: &mut S) -> Result<bool, E> {
    #[cfg(verus_keep_ghost)]
    proof! {
        S::turns(S::place(*b), S::place(*o), S::place(*a));
        S::turns(S::place(*c), S::place(*o), S::place(*b));
        S::turns(S::place(*a), S::place(*o), S::place(*c));
    }
    let mut count: u8 = 0;
    if by.orient(b, o, a)? >= 0 {
        count += 1;
    }
    if by.orient(c, o, b)? >= 0 {
        count += 1;
    }
    if by.orient(a, o, c)? > 0 {
        count += 1;
    }
    Ok(count >= 2)
}

/// For two arcs with a common vertex, whether they cross in the sense that keeps the parity of crossings consistent around
/// the vertex (S2's `VertexCrossing`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out matches Ok(yes) ==> yes == vertex_crosses::<P, S>(S::place(*a), S::place(*b), S::place(*c), S::place(*d)),
))]
pub(crate) fn vertex_crossing<P, E, S: Orients<P, E>>(a: &P, b: &P, c: &P, d: &P, by: &mut S) -> Result<bool, E> {
    if by.same(a, b)? || by.same(c, d)? {
        return Ok(false);
    }
    if by.same(a, c)? {
        if by.same(b, d)? {
            return Ok(true);
        }
        let fixed = by.fixed_direction(a);
        return ordered_ccw(&fixed, d, b, a, by);
    }
    if by.same(b, d)? {
        let fixed = by.fixed_direction(b);
        return ordered_ccw(&fixed, c, a, b, by);
    }
    if by.same(a, d)? {
        if by.same(b, c)? {
            return Ok(true);
        }
        let fixed = by.fixed_direction(a);
        return ordered_ccw(&fixed, c, b, a, by);
    }
    if by.same(b, c)? {
        let fixed = by.fixed_direction(b);
        return ordered_ccw(&fixed, d, a, b, by);
    }
    Ok(false)
}

/// Whether the arc a-b crosses the arc c-d, where a common vertex counts by `vertex_crossing`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out matches Ok(yes) ==> yes == counts::<P, S>(S::place(*a), S::place(*b), S::place(*c), S::place(*d)),
))]
pub(crate) fn edge_or_vertex_crossing<P, E, S: Orients<P, E>>(a: &P, b: &P, c: &P, d: &P, by: &mut S) -> Result<bool, E> {
    let sign = crossing(a, b, c, d, by)?;
    if sign < 0 {
        return Ok(false);
    }
    if sign > 0 {
        return Ok(true);
    }
    vertex_crossing(a, b, c, d, by)
}

/// The point named by a meeting entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures S::place(*out) == meet_place::<P, S>(*m, S::place(*a), S::place(*b), S::place(*c), S::place(*d)),
))]
fn point_of<'a, P, S: Names<P>>(m: &'a MeetPoint<P>, a: &'a P, b: &'a P, c: &'a P, d: &'a P) -> &'a P {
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
    requires S::place(*p) == meet_place::<P, S>(tag, S::place(*a), S::place(*b), S::place(*c), S::place(*d)),
    ensures
        out is Ok ==> named::<P, S>(final(found)@, S::place(*a), S::place(*b), S::place(*c), S::place(*d), S::place(*p)),
        out is Ok ==> forall|z: int| #[trigger] named::<P, S>(old(found)@, S::place(*a), S::place(*b), S::place(*c), S::place(*d), z)
            ==> named::<P, S>(final(found)@, S::place(*a), S::place(*b), S::place(*c), S::place(*d), z),
        out is Ok ==> forall|i: int| 0 <= i < final(found)@.len()
            ==> meet_place::<P, S>(#[trigger] final(found)@[i], S::place(*a), S::place(*b), S::place(*c), S::place(*d)) == S::place(*p)
                || (i < old(found)@.len() && final(found)@[i] == old(found)@[i]),
))]
fn add<P, E, S: Orients<P, E>>(
    tag: MeetPoint<P>, p: &P, a: &P, b: &P, c: &P, d: &P, found: &mut Vec<MeetPoint<P>>, by: &mut S,
) -> Result<(), E> {
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= found@.len(), found@ == old(found)@,
        decreases found@.len() - i,
    ))]
    while i < found.len() {
        let existing = point_of::<P, S>(&found[i], a, b, c, d);
        if by.coincide(p, existing)? {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(S::ray(meet_place::<P, S>(found@[i as int], S::place(*a), S::place(*b), S::place(*c), S::place(*d))) == S::ray(S::place(*p)));
            }
            return Ok(());
        }
        i += 1;
    }
    found.push(tag);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(meet_place::<P, S>(found@[found@.len() - 1], S::place(*a), S::place(*b), S::place(*c), S::place(*d)) == S::place(*p));
        assert forall|z: int| #[trigger] named::<P, S>(old(found)@, S::place(*a), S::place(*b), S::place(*c), S::place(*d), z)
            implies named::<P, S>(found@, S::place(*a), S::place(*b), S::place(*c), S::place(*d), z) by {
            let k = choose|k: int| 0 <= k < old(found)@.len()
                && S::ray(meet_place::<P, S>(#[trigger] old(found)@[k], S::place(*a), S::place(*b), S::place(*c), S::place(*d))) == S::ray(z);
            assert(found@[k] == old(found)@[k]);
        }
    }
    Ok(())
}

/// The points where the closed arcs a-b and c-d meet: a crossing, the vertices of one on the other, or the ends of a
/// common stretch. Neither arc joins opposite directions.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        !S::opposed(S::place(*a), S::place(*b)), !S::opposed(S::place(*c), S::place(*d)),
    ensures
        out matches Ok(found) ==> all_on::<P, S>(found@, S::place(*a), S::place(*b), S::place(*c), S::place(*d)),
        out matches Ok(found) ==> forall|z: int| (z == S::place(*a) || z == S::place(*b) || z == S::place(*c) || z == S::place(*d))
            && on::<P, S>(z, S::place(*a), S::place(*b)) && on::<P, S>(z, S::place(*c), S::place(*d))
            ==> #[trigger] named::<P, S>(found@, S::place(*a), S::place(*b), S::place(*c), S::place(*d), z),
        out matches Ok(found) ==> (crosses_plainly::<P, S>(S::place(*a), S::place(*b), S::place(*c), S::place(*d))
            ==> found@.len() > 0),
))]
pub(crate) fn meet<P, E, S: Orients<P, E>>(a: &P, b: &P, c: &P, d: &P, by: &mut S) -> Result<Vec<MeetPoint<P>>, E> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost pa = S::place(*a); let ghost pb = S::place(*b);
        let ghost pc = S::place(*c); let ghost pd = S::place(*d);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        S::arcs(pa, pc, pd); S::arcs(pb, pc, pd); S::arcs(pc, pa, pb); S::arcs(pd, pa, pb);
        S::arcs(pa, pa, pb); S::arcs(pb, pa, pb); S::arcs(pc, pc, pd); S::arcs(pd, pc, pd);
    }
    let mut found: Vec<MeetPoint<P>> = Vec::new();
    if by.coincide(a, b)? || by.coincide(c, d)? {
        let first_is_a_point = by.coincide(a, b)?;
        let (tag, p, e, f) = if first_is_a_point { (MeetPoint::A, a, c, d) } else { (MeetPoint::C, c, a, b) };
        let point = by.coincide(e, f)?;
        #[cfg(verus_keep_ghost)]
        proof! {
            if !point {
                if first_is_a_point {
                    if S::ray(pb) == S::ray(pa) { S::holds_a_direction(pb, pa, pc, pd); }
                    if S::ray(pc) == S::ray(pa) { S::holds_a_direction(pc, pa, pc, pd); }
                    if S::ray(pd) == S::ray(pa) { S::holds_a_direction(pd, pa, pc, pd); }
                } else {
                    if S::ray(pd) == S::ray(pc) { S::holds_a_direction(pd, pc, pa, pb); }
                    if S::ray(pa) == S::ray(pc) { S::holds_a_direction(pa, pc, pa, pb); }
                    if S::ray(pb) == S::ray(pc) { S::holds_a_direction(pb, pc, pa, pb); }
                }
            }
        }
        let meets = if point { by.coincide(p, e)? } else { by.contains(p, e, f)? };
        if meets {
            add(tag, p, a, b, c, d, &mut found, by)?;
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(S::ray(meet_place::<P, S>(found@[0], pa, pb, pc, pd)) == S::ray(S::place(*p)));
                assert forall|z: int| S::ray(z) == S::ray(S::place(*p)) implies #[trigger] named::<P, S>(found@, pa, pb, pc, pd, z) by {
                    assert(S::ray(meet_place::<P, S>(found@[0], pa, pb, pc, pd)) == S::ray(z));
                }
            }
        }
        return Ok(found);
    }
    let sc = by.coplanar_sign(a, b, c)?;
    let sd = by.coplanar_sign(a, b, d)?;
    let sa = by.coplanar_sign(c, d, a)?;
    let sb = by.coplanar_sign(c, d, b)?;
    #[cfg(verus_keep_ghost)]
    proof! { S::flats(pa, pb, pc); S::flats(pa, pb, pd); S::flats(pc, pd, pa); S::flats(pc, pd, pb); }
    if sc == 0 && sd == 0 {
        // One great circle: the common stretch ends at vertices.
        if by.contains(a, a, b)? && by.contains(a, c, d)? {
            add(MeetPoint::A, a, a, b, c, d, &mut found, by)?;
        }
        if by.contains(b, a, b)? && by.contains(b, c, d)? {
            add(MeetPoint::B, b, a, b, c, d, &mut found, by)?;
        }
        if by.contains(c, a, b)? && by.contains(c, c, d)? {
            add(MeetPoint::C, c, a, b, c, d, &mut found, by)?;
        }
        if by.contains(d, a, b)? && by.contains(d, c, d)? {
            add(MeetPoint::D, d, a, b, c, d, &mut found, by)?;
        }
        return Ok(found);
    }
    if sc == 0 || sd == 0 || sa == 0 || sb == 0 {
        // A vertex on the great circle of the other arc: the only place where they can meet.
        if sc == 0 && by.contains(c, a, b)? {
            add(MeetPoint::C, c, a, b, c, d, &mut found, by)?;
        }
        if sd == 0 && by.contains(d, a, b)? {
            add(MeetPoint::D, d, a, b, c, d, &mut found, by)?;
        }
        if sa == 0 && by.contains(a, c, d)? {
            add(MeetPoint::A, a, a, b, c, d, &mut found, by)?;
        }
        if sb == 0 && by.contains(b, c, d)? {
            add(MeetPoint::B, b, a, b, c, d, &mut found, by)?;
        }
        return Ok(found);
    }
    // ACB, CBD, BDA and DAC are -sc, -sb, sd and sa.
    if sa == sd && sb == sc && sa != sb {
        let p = by.crossing_point(a, b, c, d)?;
        found.push(MeetPoint::Crossing(p));
    }
    Ok(found)
}

/// Whether the path from `from` to `to` crosses the closed chain an odd number of times.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(yes) ==> yes == odd::<P, S>(S::place(*from), S::place(*to), places::<P, S>(chain.chain()), places::<P, S>(chain.chain()).len() as int),
))]
pub(crate) fn crosses_oddly<P, E, S: Orients<P, E>, C: Chains<P> + ?Sized>(from: &P, to: &P, chain: &C, by: &mut S) -> Result<bool, E> {
    let n = chain.count();
    let mut yes = false;
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= n, n == places::<P, S>(chain.chain()).len(),
            yes == odd::<P, S>(S::place(*from), S::place(*to), places::<P, S>(chain.chain()), i as int),
        decreases n - i,
    ))]
    while i < n {
        let (a, b) = (chain.corner(i), chain.corner(if i + 1 == n { 0 } else { i + 1 }));
        let crossed = edge_or_vertex_crossing(from, to, &a, &b, by)?;
        yes = yes != crossed;
        i += 1;
    }
    Ok(yes)
}

/// Where a point lies: None on the chain, and else whether it is on the left side, when `left` tells whether `reference`
/// is there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(None) ==> on_chain::<P, S>(S::place(*p), places::<P, S>(chain.chain())),
        out matches Ok(Some(inside)) ==> !on_chain::<P, S>(S::place(*p), places::<P, S>(chain.chain()))
            && inside == (left != (S::ray(S::place(*p)) != S::ray(S::place(*reference))
                && odd::<P, S>(S::place(*reference), S::place(*p), places::<P, S>(chain.chain()), places::<P, S>(chain.chain()).len() as int))),
))]
pub(crate) fn located<P, E, S: Orients<P, E>, C: Chains<P> + ?Sized>(p: &P, reference: &P, left: bool, chain: &C, by: &mut S) -> Result<Option<bool>, E> {
    let n = chain.count();
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= n, n == places::<P, S>(chain.chain()).len(),
            forall|k: int| 0 <= k < i ==> !#[trigger] S::holds(S::place(*p), places::<P, S>(chain.chain())[k], places::<P, S>(chain.chain())[after(k, n as int)]),
        decreases n - i,
    ))]
    while i < n {
        let (a, b) = (chain.corner(i), chain.corner(if i + 1 == n { 0 } else { i + 1 }));
        if by.contains(p, &a, &b)? {
            #[cfg(verus_keep_ghost)]
            proof! { assert(S::holds(S::place(*p), places::<P, S>(chain.chain())[i as int], places::<P, S>(chain.chain())[after(i as int, n as int)])); }
            return Ok(None);
        }
        i += 1;
    }
    if by.coincide(p, reference)? {
        return Ok(Some(left));
    }
    let crossed = crosses_oddly(reference, p, chain, by)?;
    Ok(Some(left != crossed))
}

/// Whether the left side of the chain has `reference`. A vertex that is not opposite to it is on the left side where its
/// fixed direction points there, and the parity of the crossings carries that to the reference.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        places::<P, S>(chain.chain()).len() >= 3,
        forall|i: int| 0 <= i < places::<P, S>(chain.chain()).len() ==>
            S::ray(#[trigger] places::<P, S>(chain.chain())[i]) != S::ray(places::<P, S>(chain.chain())[after(i, places::<P, S>(chain.chain()).len() as int)]),
    ensures
        out matches Ok(left) ==> exists|i: int| 0 <= i < places::<P, S>(chain.chain()).len()
            && !S::opposed(#[trigger] places::<P, S>(chain.chain())[i], S::place(*reference))
            && left == (corner_is_left::<P, S>(places::<P, S>(chain.chain()), i)
                != odd::<P, S>(S::place(*reference), places::<P, S>(chain.chain())[i], places::<P, S>(chain.chain()), places::<P, S>(chain.chain()).len() as int)),
))]
pub(crate) fn has_on_its_left<P, E, S: Orients<P, E>, C: Chains<P> + ?Sized>(reference: &P, chain: &C, by: &mut S) -> Result<bool, E> {
    let n = chain.count();
    // At most one vertex is opposite to the reference.
    let second = chain.corner(1);
    let opposed = by.opposite(&second, reference)?;
    let i: usize = if opposed { 2 } else { 1 };
    #[cfg(verus_keep_ghost)]
    proof! {
        if S::opposed(places::<P, S>(chain.chain())[1], S::place(*reference)) && S::opposed(places::<P, S>(chain.chain())[2], S::place(*reference)) {
            S::one_is_opposed(places::<P, S>(chain.chain())[1], places::<P, S>(chain.chain())[2], S::place(*reference));
            assert(after(1, places::<P, S>(chain.chain()).len() as int) == 2);
        }
    }
    let (a, b, c) = (chain.corner(i - 1), chain.corner(i), chain.corner(if i + 1 == n { 0 } else { i + 1 }));
    let fixed = by.fixed_direction(&b);
    let inside = ordered_ccw(&fixed, &a, &c, &b, by)?;
    let crossed = crosses_oddly(reference, &b, chain, by)?;
    #[cfg(verus_keep_ghost)]
    proof! { assert(S::place(b) == places::<P, S>(chain.chain())[i as int]); }
    Ok(inside != crossed)
}
