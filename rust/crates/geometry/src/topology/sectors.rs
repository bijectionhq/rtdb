//! The rays that leave a point, and one heading inside each sector that they cut around it.
//!
//! A ray is written in a basis of the tangent plane, by exact numbers. All that is decided here follows from the signs of
//! those numbers. `Exact` tells what a number's operations give, and `Keeps` accounts for the arithmetic.
//! `verification/verus/angular_sectors` mounts this file.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A vector in the plane, by its parts along the two vectors of a basis.
pub struct Flat<N> {
    pub x: N,
    pub y: N,
}

/// A basis of the tangent plane at a point: the first ray, and that ray a quarter turn counterclockwise, of any length. The
/// squares of their lengths stand beside them.
pub struct Basis<N> {
    first: [N; 3],
    quarter: [N; 3],
    of_first: N,
    of_quarter: N,
}

#[cfg(not(verus_keep_ghost))]
pub trait Values<N> {}
#[cfg(not(verus_keep_ghost))]
impl<N, T: ?Sized> Values<N> for T {}

#[cfg(verus_keep_ghost)]
verus! {

/// What a number is worth.
pub trait Values<N> {
    spec fn value(n: N) -> real;
}

pub open spec fn way<N, B: Values<N>>(v: Flat<N>) -> (real, real) { (B::value(v.x), B::value(v.y)) }

pub open spec fn some(a: (real, real)) -> bool { a.0 != 0real || a.1 != 0real }

/// Above zero where `b` is less than a half turn counterclockwise from `a`.
pub open spec fn turn(a: (real, real), b: (real, real)) -> real { a.0 * b.1 - a.1 * b.0 }

/// The angle from the first vector of the basis is a half turn or more.
pub open spec fn lower(a: (real, real)) -> bool { a.1 < 0real || (a.1 == 0real && a.0 < 0real) }

/// The angle of `a` from the first vector of the basis is less than that of `b`.
pub open spec fn earlier(a: (real, real), b: (real, real)) -> bool {
    if lower(a) == lower(b) { turn(a, b) > 0real } else { !lower(a) }
}

pub open spec fn same_way(a: (real, real), b: (real, real)) -> bool { lower(a) == lower(b) && turn(a, b) == 0real }

/// Counterclockwise from `a`, `d` comes before `b` does. From a ray to itself that is every way but its own.
pub open spec fn between(a: (real, real), d: (real, real), b: (real, real)) -> bool {
    ||| earlier(a, d) && earlier(d, b)
    ||| earlier(d, b) && !earlier(a, b)
    ||| !earlier(a, b) && earlier(a, d)
}

/// No two of the rays go one way, and each goes some way.
pub open spec fn different<N, B: Values<N>>(rays: Seq<Flat<N>>) -> bool {
    &&& forall|i: int| 0 <= i < rays.len() ==> some(way::<N, B>(#[trigger] rays[i]))
    &&& forall|i: int, k: int| 0 <= i < rays.len() && 0 <= k < rays.len() && i != k
        ==> !same_way(way::<N, B>(#[trigger] rays[i]), way::<N, B>(#[trigger] rays[k]))
}

/// No ray is inside the sector from `a` to `b`.
pub open spec fn empty<N, B: Values<N>>(rays: Seq<Flat<N>>, a: Flat<N>, b: Flat<N>) -> bool {
    forall|c: Flat<N>| #[trigger] rays.contains(c) ==> !between(way::<N, B>(a), way::<N, B>(c), way::<N, B>(b))
}

/// The two ways are inside one sector between neighbours of `rays`.
pub open spec fn in_one_sector<N, B: Values<N>>(rays: Seq<Flat<N>>, h: (real, real), d: (real, real)) -> bool {
    exists|a: Flat<N>, b: Flat<N>| #[trigger] rays.contains(a) && #[trigger] rays.contains(b) && empty::<N, B>(rays, a, b)
        && between(way::<N, B>(a), h, way::<N, B>(b)) && between(way::<N, B>(a), d, way::<N, B>(b))
}

pub open spec fn on_a_ray<N, B: Values<N>>(rays: Seq<Flat<N>>, d: (real, real)) -> bool {
    exists|a: Flat<N>| #[trigger] rays.contains(a) && same_way(way::<N, B>(a), d)
}

/// Some heading of the list is in the sector of `d`.
pub open spec fn looked_at<N, B: Values<N>>(rays: Seq<Flat<N>>, headings: Seq<Flat<N>>, d: (real, real)) -> bool {
    exists|m: int| 0 <= m < headings.len() && in_one_sector::<N, B>(rays, way::<N, B>(#[trigger] headings[m]), d)
}

pub open spec fn next(i: int, count: int) -> int { if i + 1 == count { 0 } else { i + 1 } }

/// The rays stand in the order of their angles.
pub open spec fn in_turn<N, B: Values<N>>(rays: Seq<Flat<N>>) -> bool {
    forall|i: int, k: int| 0 <= i < k < rays.len() ==> earlier(way::<N, B>(#[trigger] rays[i]), way::<N, B>(#[trigger] rays[k]))
}

pub open spec fn part<N, B: Values<N>>(v: [N; 3], i: int) -> real { B::value(v@[i]) }

pub open spec fn along<N, B: Values<N>>(a: [N; 3], b: [N; 3]) -> real {
    part::<N, B>(a, 0) * part::<N, B>(b, 0) + part::<N, B>(a, 1) * part::<N, B>(b, 1) + part::<N, B>(a, 2) * part::<N, B>(b, 2)
}

/// `n` times the vector that the parts `x` and `y` name is `k` times `v`.
pub open spec fn named<N, B: Values<N>>(basis: Basis<N>, x: real, y: real, v: [N; 3], n: real, k: real) -> bool {
    forall|i: int| 0 <= i < 3 ==> n * (x * part::<N, B>(basis.first(), i) + y * part::<N, B>(basis.quarter(), i))
        == k * #[trigger] part::<N, B>(v, i)
}

/// The vector is in the plane of the basis.
pub open spec fn in_plane<N, B: Values<N>>(basis: Basis<N>, v: [N; 3]) -> bool {
    exists|x: real, y: real| #[trigger] named::<N, B>(basis, x, y, v, 1real, 1real)
}

/// The parts name the vector itself, up to its length.
pub open spec fn names_the_way<N, B: Values<N>>(basis: Basis<N>, parts: Flat<N>, v: [N; 3]) -> bool {
    exists|n: real, k: real| n > 0real && k > 0real
        && #[trigger] named::<N, B>(basis, B::value(parts.x), B::value(parts.y), v, n, k)
}

impl<N> Basis<N> {
    pub closed spec fn first(self) -> [N; 3] { self.first }

    pub closed spec fn quarter(self) -> [N; 3] { self.quarter }

    /// The vectors stand at a right angle, neither is zero, and the squares are theirs.
    pub closed spec fn sound<B: Values<N>>(self) -> bool {
        &&& along::<N, B>(self.first, self.quarter) == 0real
        &&& B::value(self.of_first) == along::<N, B>(self.first, self.first) && B::value(self.of_first) > 0real
        &&& B::value(self.of_quarter) == along::<N, B>(self.quarter, self.quarter) && B::value(self.of_quarter) > 0real
    }
}

pub proof fn turned_back(a: (real, real), b: (real, real))
    ensures turn(b, a) == -turn(a, b), turn(a, a) == 0real,
{
    let ((a1, a2), (b1, b2)) = (a, b);
    assert(b1 * a2 - b2 * a1 == -(a1 * b2 - a2 * b1)) by (nonlinear_arith);
    assert(a1 * a2 - a2 * a1 == 0real) by (nonlinear_arith);
}

/// Of two different ways one is earlier, and only one.
pub proof fn one_is_earlier(a: (real, real), b: (real, real))
    ensures
        !(earlier(a, b) && earlier(b, a)), !earlier(a, a),
        !same_way(a, b) ==> earlier(a, b) || earlier(b, a),
{
    turned_back(a, b);
}

/// Three ways of the upper half: turns that each go counterclockwise add up.
proof fn upper_turns_add_up(a1: real, a2: real, b1: real, b2: real, c1: real, c2: real)
    requires
        a2 > 0real || (a2 == 0real && a1 > 0real),
        b2 > 0real || (b2 == 0real && b1 > 0real),
        c2 > 0real || (c2 == 0real && c1 > 0real),
        a1 * b2 - a2 * b1 > 0real, b1 * c2 - b2 * c1 > 0real,
    ensures a1 * c2 - a2 * c1 > 0real,
{
    let (ab, bc, ac) = (a1 * b2 - a2 * b1, b1 * c2 - b2 * c1, a1 * c2 - a2 * c1);
    assert(b2 * ac == b2 * (a1 * c2) - b2 * (a2 * c1)) by (nonlinear_arith) requires ac == a1 * c2 - a2 * c1;
    assert(a2 * bc == a2 * (b1 * c2) - a2 * (b2 * c1)) by (nonlinear_arith) requires bc == b1 * c2 - b2 * c1;
    assert(c2 * ab == c2 * (a1 * b2) - c2 * (a2 * b1)) by (nonlinear_arith) requires ab == a1 * b2 - a2 * b1;
    assert(b2 * (a1 * c2) == c2 * (a1 * b2) && b2 * (a2 * c1) == a2 * (b2 * c1) && a2 * (b1 * c2) == c2 * (a2 * b1)) by (nonlinear_arith);
    assert(b2 * ac == a2 * bc + c2 * ab);
    if b2 == 0real {
        assert(false) by (nonlinear_arith) requires b2 == 0real, b1 > 0real, a2 >= 0real, a1 * b2 - a2 * b1 > 0real;
    }
    assert(a2 * bc >= 0real) by (nonlinear_arith) requires a2 >= 0real, bc > 0real;
    assert(c2 * ab >= 0real) by (nonlinear_arith) requires c2 >= 0real, ab > 0real;
    if a2 > 0real {
        assert(a2 * bc > 0real) by (nonlinear_arith) requires a2 > 0real, bc > 0real;
    } else if c2 > 0real {
        assert(c2 * ab > 0real) by (nonlinear_arith) requires c2 > 0real, ab > 0real;
    } else {
        assert(false) by (nonlinear_arith) requires c2 == 0real, c1 > 0real, b2 > 0real, b1 * c2 - b2 * c1 > 0real;
    }
    assert(ac > 0real) by (nonlinear_arith) requires b2 > 0real, b2 * ac > 0real;
}

/// So they do in either half.
pub proof fn turns_add_up(a: (real, real), b: (real, real), c: (real, real))
    requires some(a), some(b), some(c), lower(a) == lower(b), lower(b) == lower(c), turn(a, b) > 0real, turn(b, c) > 0real,
    ensures turn(a, c) > 0real,
{
    let ((a1, a2), (b1, b2), (c1, c2)) = (a, b, c);
    if lower(a) {
        assert((-a1) * (-b2) - (-a2) * (-b1) == a1 * b2 - a2 * b1) by (nonlinear_arith);
        assert((-b1) * (-c2) - (-b2) * (-c1) == b1 * c2 - b2 * c1) by (nonlinear_arith);
        assert((-a1) * (-c2) - (-a2) * (-c1) == a1 * c2 - a2 * c1) by (nonlinear_arith);
        upper_turns_add_up(-a1, -a2, -b1, -b2, -c1, -c2);
    } else {
        upper_turns_add_up(a1, a2, b1, b2, c1, c2);
    }
}

pub proof fn earlier_through(a: (real, real), b: (real, real), c: (real, real))
    requires some(a), some(b), some(c), earlier(a, b), earlier(b, c),
    ensures earlier(a, c),
{
    if lower(a) == lower(b) && lower(b) == lower(c) { turns_add_up(a, b, c); }
}

/// Two ways of one half, and a third of the other half that is counterclockwise from `a` and clockwise from `b`, each time by
/// less than a half turn: `b` is not counterclockwise from `a`.
proof fn the_other_half_is_not_between(a: (real, real), h: (real, real), b: (real, real))
    requires some(a), some(h), some(b), lower(a) == lower(b), lower(a) != lower(h), turn(a, h) > 0real, turn(h, b) > 0real,
    ensures turn(a, b) <= 0real,
{
    if turn(a, b) > 0real {
        let ((a1, a2), (h1, h2), (b1, b2)) = (a, h, b);
        let back = (-h1, -h2);
        assert((-h1) * a2 - (-h2) * a1 == a1 * h2 - a2 * h1) by (nonlinear_arith);
        assert(b1 * (-h2) - b2 * (-h1) == h1 * b2 - h2 * b1) by (nonlinear_arith);
        turns_add_up(back, a, b);
        turns_add_up(back, b, back);
        turned_back(back, back);
    }
}

/// What is less than a half turn from both rays, on the right sides, is between them.
pub proof fn two_short_turns(a: (real, real), h: (real, real), b: (real, real))
    requires some(a), some(b), turn(a, h) > 0real, turn(h, b) > 0real,
    ensures some(h), between(a, h, b),
{
    let ((a1, a2), (h1, h2)) = (a, h);
    if !some(h) { assert(a1 * h2 - a2 * h1 == 0real) by (nonlinear_arith) requires h1 == 0real, h2 == 0real; }
    if lower(a) == lower(b) && lower(a) != lower(h) { the_other_half_is_not_between(a, h, b); }
}

/// The sum of two ways, which is on the short side between them.
proof fn the_sum_is_on_the_short_side(a: (real, real), b: (real, real))
    ensures
        turn(a, (a.0 + b.0, a.1 + b.1)) == turn(a, b), turn((a.0 + b.0, a.1 + b.1), b) == turn(a, b),
        turn(a, (-(a.0 + b.0), -(a.1 + b.1))) == -turn(a, b), turn((-(a.0 + b.0), -(a.1 + b.1)), b) == -turn(a, b),
{
    let ((a1, a2), (b1, b2)) = (a, b);
    assert(a1 * (a2 + b2) - a2 * (a1 + b1) == a1 * b2 - a2 * b1) by (nonlinear_arith);
    assert((a1 + b1) * b2 - (a2 + b2) * b1 == a1 * b2 - a2 * b1) by (nonlinear_arith);
    assert(a1 * (-(a2 + b2)) - a2 * (-(a1 + b1)) == -(a1 * b2 - a2 * b1)) by (nonlinear_arith);
    assert((-(a1 + b1)) * b2 - (-(a2 + b2)) * b1 == -(a1 * b2 - a2 * b1)) by (nonlinear_arith);
}

/// Two rays on one line: a quarter turn from the first one is between them.
proof fn a_quarter_turn_is_between(a: (real, real), b: (real, real))
    requires some(a), some(b), turn(a, b) == 0real,
    ensures some((-a.1, a.0)), between(a, (-a.1, a.0), b),
{
    let ((a1, a2), (b1, b2)) = (a, b);
    let h = (-a2, a1);
    assert(a1 * a1 - a2 * (-a2) > 0real) by (nonlinear_arith) requires a1 != 0real || a2 != 0real;
    if lower(a) != lower(b) {
        assert((-a2) * b2 - a1 * b1 == -(a1 * b1 + a2 * b2)) by (nonlinear_arith);
        opposed(a1, a2, b1, b2);
        two_short_turns(a, h, b);
    }
}

proof fn opposed(a1: real, a2: real, b1: real, b2: real)
    requires
        a1 * b2 - a2 * b1 == 0real, some((a1, a2)), some((b1, b2)), lower((a1, a2)) != lower((b1, b2)),
    ensures a1 * b1 + a2 * b2 < 0real,
    decreases (if lower((a1, a2)) { 1int } else { 0int }),
{
    if lower((a1, a2)) {
        assert(b1 * a2 - b2 * a1 == 0real) by (nonlinear_arith) requires a1 * b2 - a2 * b1 == 0real;
        opposed(b1, b2, a1, a2);
        assert(b1 * a1 + b2 * a2 == a1 * b1 + a2 * b2) by (nonlinear_arith);
    } else if a2 > 0real {
        assert(a1 * (a1 * b2) == a1 * (a2 * b1)) by (nonlinear_arith) requires a1 * b2 - a2 * b1 == 0real;
        assert(a2 * (a1 * b1 + a2 * b2) == (a1 * a1 + a2 * a2) * b2) by (nonlinear_arith)
            requires a1 * (a1 * b2) == a1 * (a2 * b1);
        if b2 == 0real {
            assert(false) by (nonlinear_arith) requires b2 == 0real, b1 < 0real, a2 > 0real, a1 * b2 - a2 * b1 == 0real;
        }
        assert((a1 * a1 + a2 * a2) * b2 < 0real) by (nonlinear_arith) requires a2 > 0real, b2 < 0real;
        let sum = a1 * b1 + a2 * b2;
        assert(sum < 0real) by (nonlinear_arith) requires a2 > 0real, a2 * sum < 0real;
    } else {
        assert(b2 == 0real) by (nonlinear_arith) requires a2 == 0real, a1 > 0real, a1 * b2 - a2 * b1 == 0real;
        assert(a1 * b1 + a2 * b2 < 0real) by (nonlinear_arith) requires a2 == 0real, a1 > 0real, b1 < 0real;
    }
}

/// From a ray to the next one there is no other.
proof fn neighbours_have_none_between<N, B: Values<N>>(rays: Seq<Flat<N>>, i: int)
    requires in_turn::<N, B>(rays), 0 <= i < rays.len(),
    ensures empty::<N, B>(rays, rays[i], rays[next(i, rays.len() as int)]),
{
    let k = next(i, rays.len() as int);
    assert forall|c: Flat<N>| #[trigger] rays.contains(c)
        implies !between(way::<N, B>(rays[i]), way::<N, B>(c), way::<N, B>(rays[k])) by {
        let j = choose|j: int| 0 <= j < rays.len() && rays[j] == c;
        one_is_earlier(way::<N, B>(rays[i]), way::<N, B>(rays[j]));
        one_is_earlier(way::<N, B>(rays[j]), way::<N, B>(rays[k]));
        one_is_earlier(way::<N, B>(rays[i]), way::<N, B>(rays[k]));
        assert(j < i ==> earlier(way::<N, B>(rays[j]), way::<N, B>(rays[i])));
        assert(i < j ==> earlier(way::<N, B>(rays[i]), way::<N, B>(rays[j])));
        assert(j < k ==> earlier(way::<N, B>(rays[j]), way::<N, B>(rays[k])));
        assert(k < j ==> earlier(way::<N, B>(rays[k]), way::<N, B>(rays[j])));
        assert(i < k ==> earlier(way::<N, B>(rays[i]), way::<N, B>(rays[k])));
        assert(k < i ==> earlier(way::<N, B>(rays[k]), way::<N, B>(rays[i])));
    }
}

/// A way after ray `i` is between two neighbours from there on.
proof fn a_later_way_has_a_sector<N, B: Values<N>>(rays: Seq<Flat<N>>, d: (real, real), i: int) -> (at: int)
    requires
        in_turn::<N, B>(rays), 0 <= i < rays.len(), earlier(way::<N, B>(rays[i]), d),
        forall|j: int| 0 <= j < rays.len() ==> !same_way(way::<N, B>(#[trigger] rays[j]), d),
    ensures
        0 <= at < rays.len(), between(way::<N, B>(rays[at]), d, way::<N, B>(rays[next(at, rays.len() as int)])),
    decreases rays.len() - i,
{
    if i + 1 == rays.len() {
        one_is_earlier(way::<N, B>(rays[0]), way::<N, B>(rays[i]));
        assert(0 < i ==> earlier(way::<N, B>(rays[0]), way::<N, B>(rays[i])));
        i
    } else {
        one_is_earlier(way::<N, B>(rays[i + 1]), d);
        if earlier(d, way::<N, B>(rays[i + 1])) { i } else { a_later_way_has_a_sector::<N, B>(rays, d, i + 1) }
    }
}

/// Every way that is not a ray's is between two neighbours.
proof fn a_way_has_a_sector<N, B: Values<N>>(rays: Seq<Flat<N>>, d: (real, real)) -> (at: int)
    requires
        in_turn::<N, B>(rays), rays.len() > 0,
        forall|j: int| 0 <= j < rays.len() ==> !same_way(way::<N, B>(#[trigger] rays[j]), d),
    ensures
        0 <= at < rays.len(), between(way::<N, B>(rays[at]), d, way::<N, B>(rays[next(at, rays.len() as int)])),
{
    one_is_earlier(way::<N, B>(rays[0]), d);
    if earlier(way::<N, B>(rays[0]), d) {
        a_later_way_has_a_sector::<N, B>(rays, d, 0)
    } else {
        let last = rays.len() - 1;
        one_is_earlier(way::<N, B>(rays[0]), way::<N, B>(rays[last]));
        assert(0 < last ==> earlier(way::<N, B>(rays[0]), way::<N, B>(rays[last])));
        last
    }
}

/// The sectors don't depend on the order in which the rays are listed.
proof fn sectors_have_no_order<N, B: Values<N>>(rays: Seq<Flat<N>>, listed: Seq<Flat<N>>, a: Flat<N>, b: Flat<N>)
    requires forall|c: Flat<N>| #[trigger] rays.contains(c) == listed.contains(c), empty::<N, B>(rays, a, b),
    ensures empty::<N, B>(listed, a, b),
{
    assert forall|c: Flat<N>| #[trigger] listed.contains(c)
        implies !between(way::<N, B>(a), way::<N, B>(c), way::<N, B>(b)) by { assert(rays.contains(c)); }
}

/// The parts of `s * f + t * q` along two vectors at a right angle.
proof fn parts_along(s: real, t: real, f0: real, f1: real, f2: real, q0: real, q1: real, q2: real)
    requires f0 * q0 + f1 * q1 + f2 * q2 == 0real,
    ensures
        (s * f0 + t * q0) * f0 + (s * f1 + t * q1) * f1 + (s * f2 + t * q2) * f2 == s * (f0 * f0 + f1 * f1 + f2 * f2),
        (s * f0 + t * q0) * q0 + (s * f1 + t * q1) * q1 + (s * f2 + t * q2) * q2 == t * (q0 * q0 + q1 * q1 + q2 * q2),
{
    let right = f0 * q0 + f1 * q1 + f2 * q2;
    assert((s * f0 + t * q0) * f0 == s * (f0 * f0) + t * (f0 * q0)) by (nonlinear_arith);
    assert((s * f1 + t * q1) * f1 == s * (f1 * f1) + t * (f1 * q1)) by (nonlinear_arith);
    assert((s * f2 + t * q2) * f2 == s * (f2 * f2) + t * (f2 * q2)) by (nonlinear_arith);
    assert(s * (f0 * f0) + s * (f1 * f1) + s * (f2 * f2) == s * (f0 * f0 + f1 * f1 + f2 * f2)) by (nonlinear_arith);
    assert(t * (f0 * q0) + t * (f1 * q1) + t * (f2 * q2) == t * right) by (nonlinear_arith) requires right == f0 * q0 + f1 * q1 + f2 * q2;
    assert((s * f0 + t * q0) * q0 == s * (f0 * q0) + t * (q0 * q0)) by (nonlinear_arith);
    assert((s * f1 + t * q1) * q1 == s * (f1 * q1) + t * (q1 * q1)) by (nonlinear_arith);
    assert((s * f2 + t * q2) * q2 == s * (f2 * q2) + t * (q2 * q2)) by (nonlinear_arith);
    assert(t * (q0 * q0) + t * (q1 * q1) + t * (q2 * q2) == t * (q0 * q0 + q1 * q1 + q2 * q2)) by (nonlinear_arith);
    assert(s * (f0 * q0) + s * (f1 * q1) + s * (f2 * q2) == s * right) by (nonlinear_arith) requires right == f0 * q0 + f1 * q1 + f2 * q2;
    assert(t * right == 0real && s * right == 0real) by (nonlinear_arith) requires right == 0real;
}

}

/// What exact arithmetic gives.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) trait Exact<N>: Values<N> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures Self::value(out) == Self::value(*a) + Self::value(*b)))]
    fn plus(&self, a: &N, b: &N) -> N;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures Self::value(out) == Self::value(*a) - Self::value(*b)))]
    fn minus(&self, a: &N, b: &N) -> N;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures Self::value(out) == Self::value(*a) * Self::value(*b)))]
    fn times(&self, a: &N, b: &N) -> N;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires Self::value(*b) != 0real,
        ensures Self::value(out) * Self::value(*b) == Self::value(*a),
    ))]
    fn over(&self, a: &N, b: &N) -> N;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures Self::value(out) == -Self::value(*a)))]
    fn opposite(&self, a: &N) -> N;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures Self::value(out) == Self::value(*a)))]
    fn copied(&self, a: &N) -> N;

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures (out > 0) == (Self::value(*a) > 0real), (out < 0) == (Self::value(*a) < 0real),
    ))]
    fn sign(&self, a: &N) -> i8;
}

/// Who accounts for the arithmetic.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) trait Keeps<N, E> {
    fn account(&mut self, a: &Flat<N>, b: &Flat<N>) -> Result<(), E>;
}

/// Sorts distinct rays in order of their angle from the first vector of the basis.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires different::<N, B>(old(rays)@),
    ensures
        final(rays)@.len() == old(rays)@.len(),
        forall|c: Flat<N>| #[trigger] final(rays)@.contains(c) == old(rays)@.contains(c),
        different::<N, B>(final(rays)@),
        in_turn::<N, B>(final(rays)@),
))]
fn arrange<N, B: Exact<N>>(rays: &mut Vec<Flat<N>>, by: &B) {
    let n = rays.len();
    let mut i: usize = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= i,
            n == rays@.len(),
            n == old(rays)@.len(),
            i <= n || n == 0,
            forall|c: Flat<N>| #[trigger] rays@.contains(c) == old(rays)@.contains(c),
            different::<N, B>(rays@),
            forall|a: int, b: int| 0 <= a < b < i && b < n
                ==> earlier(way::<N, B>(#[trigger] rays@[a]), way::<N, B>(#[trigger] rays@[b])),
        decreases if n >= i { n - i } else { 0 },
    ))]
    while i < n {
        let mut j: usize = i;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                0 <= j <= i < n,
                n == rays@.len(),
                n == old(rays)@.len(),
                forall|c: Flat<N>| #[trigger] rays@.contains(c) == old(rays)@.contains(c),
                different::<N, B>(rays@),
                forall|a: int, b: int| 0 <= a < b <= i && a != j && b != j
                    ==> earlier(way::<N, B>(#[trigger] rays@[a]), way::<N, B>(#[trigger] rays@[b])),
                forall|b: int| j < b <= i ==> earlier(way::<N, B>(rays@[j as int]), way::<N, B>(#[trigger] rays@[b])),
            ensures
                j > 0 ==> !earlier(way::<N, B>(rays@[j as int]), way::<N, B>(rays@[j - 1])),
            decreases j,
        ))]
        while j > 0 {
            if !matches!(compared(&rays[j], &rays[j - 1], by), Ordering::Less) {
                break;
            }
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = rays@; }
            rays.swap(j - 1, j);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(rays@.len() == before.len());
                assert(rays@[j - 1] == before[j as int] && rays@[j as int] == before[j - 1]);
                assert forall|m: int| 0 <= m < n && m != j - 1 && m != j implies #[trigger] rays@[m] == before[m] by {}
                assert forall|c: Flat<N>| #[trigger] rays@.contains(c) == before.contains(c) by {
                    if rays@.contains(c) {
                        let m = choose|m: int| 0 <= m < n && rays@[m] == c;
                        let p = if m == j - 1 { j as int } else if m == j { j - 1 } else { m };
                        assert(before[p] == c);
                    }
                    if before.contains(c) {
                        let p = choose|p: int| 0 <= p < n && before[p] == c;
                        let m = if p == j - 1 { j as int } else if p == j { j - 1 } else { p };
                        assert(rays@[m] == c);
                    }
                }
                assert forall|m: int| 0 <= m < n implies some(way::<N, B>(#[trigger] rays@[m])) by {
                    let p = if m == j - 1 { j as int } else if m == j { j - 1 } else { m };
                    assert(rays@[m] == before[p]);
                }
                assert forall|a: int, b: int| 0 <= a < n && 0 <= b < n && a != b
                    implies !same_way(way::<N, B>(#[trigger] rays@[a]), way::<N, B>(#[trigger] rays@[b])) by {
                    let pa = if a == j - 1 { j as int } else if a == j { j - 1 } else { a };
                    let pb = if b == j - 1 { j as int } else if b == j { j - 1 } else { b };
                    assert(pa != pb && rays@[a] == before[pa] && rays@[b] == before[pb]);
                }
                assert forall|a: int, b: int| 0 <= a < b <= i && a != j - 1 && b != j - 1
                    implies earlier(way::<N, B>(#[trigger] rays@[a]), way::<N, B>(#[trigger] rays@[b])) by {
                    let pa = if a == j { j - 1 } else { a };
                    let pb = if b == j { j - 1 } else { b };
                    assert(0 <= pa < pb <= i && pa != j && pb != j && rays@[a] == before[pa] && rays@[b] == before[pb]);
                }
                assert forall|b: int| j - 1 < b <= i
                    implies earlier(way::<N, B>(rays@[j - 1]), way::<N, B>(#[trigger] rays@[b])) by {
                    if b == j {
                        assert(rays@[j - 1] == before[j as int] && rays@[j as int] == before[j - 1]);
                    } else {
                        assert(rays@[j - 1] == before[j as int] && rays@[b] == before[b]);
                    }
                }
            }
            j -= 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            if j > 0 {
                assert(!same_way(way::<N, B>(rays@[j - 1]), way::<N, B>(rays@[j as int])));
                one_is_earlier(way::<N, B>(rays@[j - 1]), way::<N, B>(rays@[j as int]));
                assert(earlier(way::<N, B>(rays@[j - 1]), way::<N, B>(rays@[j as int])));
            }
            assert forall|a: int, b: int| 0 <= a < b <= i
                implies earlier(way::<N, B>(#[trigger] rays@[a]), way::<N, B>(#[trigger] rays@[b])) by {
                if b == j && a < j - 1 {
                    assert(earlier(way::<N, B>(rays@[a]), way::<N, B>(rays@[j - 1])));
                    earlier_through(way::<N, B>(rays@[a]), way::<N, B>(rays@[j - 1]), way::<N, B>(rays@[j as int]));
                }
            }
        }
        i += 1;
    }
}

/// Whether the angle from the first vector of the basis is a half turn or more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lower(way::<N, B>(*a))))]
fn is_lower<N, B: Exact<N>>(a: &Flat<N>, by: &B) -> bool {
    let y = by.sign(&a.y);
    y < 0 || y == 0 && by.sign(&a.x) < 0
}

/// The sign of the turn from `a` to `b`: above zero where it goes counterclockwise.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out > 0) == (turn(way::<N, B>(*a), way::<N, B>(*b)) > 0real),
        (out < 0) == (turn(way::<N, B>(*a), way::<N, B>(*b)) < 0real),
))]
fn turned<N, B: Exact<N>>(a: &Flat<N>, b: &Flat<N>, by: &B) -> i8 {
    by.sign(&by.minus(&by.times(&a.x, &b.y), &by.times(&a.y, &b.x)))
}

/// The order of two rays by their angle from the first vector of the basis.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Less) == earlier(way::<N, B>(*a), way::<N, B>(*b)),
        (out is Greater) == earlier(way::<N, B>(*b), way::<N, B>(*a)),
))]
pub(crate) fn compared<N, B: Exact<N>>(a: &Flat<N>, b: &Flat<N>, by: &B) -> Ordering {
    #[cfg(verus_keep_ghost)]
    proof! { turned_back(way::<N, B>(*a), way::<N, B>(*b)); }
    let (of_a, of_b) = (is_lower(a, by), is_lower(b, by));
    if of_a != of_b {
        return if of_a { Ordering::Greater } else { Ordering::Less };
    }
    let turn = turned(a, b, by);
    if turn > 0 {
        Ordering::Less
    } else if turn < 0 {
        Ordering::Greater
    } else {
        Ordering::Equal
    }
}

/// A heading inside the sector that goes counterclockwise from `a` to `b`. From a ray to itself that is all but the ray.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires some(way::<N, B>(*a)), some(way::<N, B>(*b)),
    ensures some(way::<N, B>(out)), between(way::<N, B>(*a), way::<N, B>(out), way::<N, B>(*b)),
))]
fn heading<N, B: Exact<N>>(a: &Flat<N>, b: &Flat<N>, by: &B) -> Flat<N> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost from = way::<N, B>(*a); let ghost to = way::<N, B>(*b); }
    let turn = turned(a, b, by);
    if turn == 0 {
        // One line: a quarter turn from the first ray.
        #[cfg(verus_keep_ghost)]
        proof! { a_quarter_turn_is_between(from, to); }
        return Flat { x: by.opposite(&a.y), y: by.copied(&a.x) };
    }
    let (x, y) = (by.plus(&a.x, &b.x), by.plus(&a.y, &b.y));
    #[cfg(verus_keep_ghost)]
    proof! {
        the_sum_is_on_the_short_side(from, to);
        if turn > 0 {
            two_short_turns(from, (from.0 + to.0, from.1 + to.1), to);
        } else {
            two_short_turns(from, (-(from.0 + to.0), -(from.1 + to.1)), to);
        }
    }
    if turn < 0 {
        // The sector is wider than a half turn, and the sum is on its other side.
        return Flat { x: by.opposite(&x), y: by.opposite(&y) };
    }
    Flat { x, y }
}

/// One heading inside each sector that the rays cut around the point. Whatever way leaves the point, it is along a ray, or some
/// heading is in its sector. And no heading is along a ray.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires different::<N, B>(rays@),
    ensures
        out matches Ok(found) ==> found@.len() == rays@.len()
            && (forall|m: int| 0 <= m < found@.len()
                ==> in_one_sector::<N, B>(rays@, way::<N, B>(#[trigger] found@[m]), way::<N, B>(found@[m])))
            && (rays@.len() > 0 ==> forall|d: (real, real)|
                on_a_ray::<N, B>(rays@, d) || #[trigger] looked_at::<N, B>(rays@, found@, d)),
))]
pub(crate) fn headings<N, E, B: Exact<N>, K: Keeps<N, E>>(rays: Vec<Flat<N>>, by: &B, keeper: &mut K) -> Result<Vec<Flat<N>>, E> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost listed = rays@; }
    let mut rays = rays;
    arrange(&mut rays, by);
    let n = rays.len();
    let mut found: Vec<Flat<N>> = Vec::with_capacity(n);
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= n, n == rays@.len(), found@.len() == i, different::<N, B>(rays@),
            forall|m: int| 0 <= m < i ==>
                between(way::<N, B>(rays@[m]), way::<N, B>(#[trigger] found@[m]), way::<N, B>(rays@[next(m, n as int)])),
        decreases n - i,
    ))]
    while i < n {
        let after = if i + 1 == n { 0 } else { i + 1 };
        match keeper.account(&rays[i], &rays[after]) { Ok(()) => {}, Err(error) => return Err(error) }
        let inside = heading(&rays[i], &rays[after], by);
        found.push(inside);
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|m: int| 0 <= m < n
            implies in_one_sector::<N, B>(listed, way::<N, B>(#[trigger] found@[m]), way::<N, B>(found@[m])) by {
            let (a, b) = (rays@[m], rays@[next(m, n as int)]);
            neighbours_have_none_between::<N, B>(rays@, m);
            sectors_have_no_order::<N, B>(rays@, listed, a, b);
            assert(rays@.contains(a) && rays@.contains(b));
            assert(listed.contains(a) && listed.contains(b));
        }
        if n > 0 {
            assert forall|d: (real, real)| on_a_ray::<N, B>(listed, d) || #[trigger] looked_at::<N, B>(listed, found@, d) by {
                if !on_a_ray::<N, B>(listed, d) {
                    assert forall|j: int| 0 <= j < rays@.len() implies !same_way(way::<N, B>(#[trigger] rays@[j]), d) by {
                        assert(rays@.contains(rays@[j]));
                        assert(listed.contains(rays@[j]));
                    }
                    let m = a_way_has_a_sector::<N, B>(rays@, d);
                    let (a, b) = (rays@[m], rays@[next(m, n as int)]);
                    neighbours_have_none_between::<N, B>(rays@, m);
                    sectors_have_no_order::<N, B>(rays@, listed, a, b);
                    assert(rays@.contains(a) && rays@.contains(b));
                    assert(listed.contains(a) && listed.contains(b));
                    assert(in_one_sector::<N, B>(listed, way::<N, B>(found@[m]), d));
                }
            }
        }
    }
    Ok(found)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures B::value(out) == along::<N, B>(*a, *b)))]
fn dot<N, B: Exact<N>>(a: &[N; 3], b: &[N; 3], by: &B) -> N {
    by.plus(&by.plus(&by.times(&a[0], &b[0]), &by.times(&a[1], &b[1])), &by.times(&a[2], &b[2]))
}

/// How far a number is from zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures B::value(out) >= 0real, B::value(*a) != 0real ==> B::value(out) > 0real,
))]
fn size<N, B: Exact<N>>(a: &N, by: &B) -> N {
    if by.sign(a) < 0 { by.opposite(a) } else { by.copied(a) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<N> Basis<N> {
    /// The basis of two vectors at a right angle, neither of them zero.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            along::<N, B>(first, quarter) == 0real,
            exists|i: int| 0 <= i < 3 && #[trigger] part::<N, B>(first, i) != 0real,
            exists|i: int| 0 <= i < 3 && #[trigger] part::<N, B>(quarter, i) != 0real,
        ensures out.sound::<B>(), out.first() == first, out.quarter() == quarter,
    ))]
    pub(crate) fn new<B: Exact<N>>(first: [N; 3], quarter: [N; 3], by: &B) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
            a_square_is_above_zero(part::<N, B>(first, 0), part::<N, B>(first, 1), part::<N, B>(first, 2));
            a_square_is_above_zero(part::<N, B>(quarter, 0), part::<N, B>(quarter, 1), part::<N, B>(quarter, 2));
        }
        let (of_first, of_quarter) = (dot(&first, &first, by), dot(&quarter, &quarter, by));
        Basis { first, quarter, of_first, of_quarter }
    }

    /// A ray of the plane by its parts. Each part has the other vector's square as a factor: without it the parts name another
    /// way, since the two vectors have two lengths. The parts add up to one, so that a sum of two is well between them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            self.sound::<B>(), in_plane::<N, B>(*self, *ray),
            exists|i: int| 0 <= i < 3 && #[trigger] part::<N, B>(*ray, i) != 0real,
        ensures some(way::<N, B>(out)), names_the_way::<N, B>(*self, out, *ray),
    ))]
    pub(crate) fn flattened<B: Exact<N>>(&self, ray: &[N; 3], by: &B) -> Flat<N> {
        let x = by.times(&dot(ray, &self.first, by), &self.of_quarter);
        let y = by.times(&dot(ray, &self.quarter, by), &self.of_first);
        let length = by.plus(&size(&x, by), &size(&y, by));
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost (s, t) = choose|s: real, t: real| #[trigger] named::<N, B>(*self, s, t, *ray, 1real, 1real);
            let ghost (ff, qq) = (B::value(self.of_first), B::value(self.of_quarter));
            let ghost n = B::value(length);
            let ghost k = ff * qq;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let f = |i: int| part::<N, B>(self.first, i);
            let q = |i: int| part::<N, B>(self.quarter, i);
            let r = |i: int| part::<N, B>(*ray, i);
            assert forall|i: int| 0 <= i < 3 implies part::<N, B>(*ray, i) == s * f(i) + t * q(i) by {
                assert(1real * (s * part::<N, B>(self.first(), i) + t * part::<N, B>(self.quarter(), i)) == 1real * part::<N, B>(*ray, i));
            }
            assert(r(0) == s * f(0) + t * q(0) && r(1) == s * f(1) + t * q(1) && r(2) == s * f(2) + t * q(2));
            parts_along(s, t, f(0), f(1), f(2), q(0), q(1), q(2));
            let (r0, r1, r2, f0, f1, f2, q0, q1, q2) = (r(0), r(1), r(2), f(0), f(1), f(2), q(0), q(1), q(2));
            assert(r0 * f0 == (s * f0 + t * q0) * f0 && r0 * q0 == (s * f0 + t * q0) * q0) by (nonlinear_arith)
                requires r0 == s * f0 + t * q0;
            assert(r1 * f1 == (s * f1 + t * q1) * f1 && r1 * q1 == (s * f1 + t * q1) * q1) by (nonlinear_arith)
                requires r1 == s * f1 + t * q1;
            assert(r2 * f2 == (s * f2 + t * q2) * f2 && r2 * q2 == (s * f2 + t * q2) * q2) by (nonlinear_arith)
                requires r2 == s * f2 + t * q2;
            assert(along::<N, B>(*ray, self.first) == s * ff && along::<N, B>(*ray, self.quarter) == t * qq);
            assert(B::value(x) == (s * ff) * qq);
            assert(B::value(y) == (t * qq) * ff);
            assert(k > 0real) by (nonlinear_arith) requires k == ff * qq, ff > 0real, qq > 0real;
            if s == 0real && t == 0real {
                assert forall|i: int| 0 <= i < 3 implies part::<N, B>(*ray, i) == 0real by {
                    let (fi, qi) = (f(i), q(i));
                    assert(s * fi + t * qi == 0real) by (nonlinear_arith) requires s == 0real, t == 0real;
                }
                assert(false);
            }
            assert((s * ff) * qq == s * k && (t * qq) * ff == t * k) by (nonlinear_arith) requires k == ff * qq;
            if s != 0real { assert(s * k != 0real) by (nonlinear_arith) requires s != 0real, k > 0real; }
            if t != 0real { assert(t * k != 0real) by (nonlinear_arith) requires t != 0real, k > 0real; }
            assert(n > 0real);
        }
        let out = Flat { x: by.over(&x, &length), y: by.over(&y, &length) };
        #[cfg(verus_keep_ghost)]
        proof! {
            let (ox, oy) = (B::value(out.x), B::value(out.y));
            assert(ox * n == s * k && oy * n == t * k);
            if ox == 0real && oy == 0real {
                assert(ox * n == 0real && oy * n == 0real) by (nonlinear_arith) requires ox == 0real, oy == 0real;
                assert(s == 0real && t == 0real) by (nonlinear_arith) requires s * k == 0real, t * k == 0real, k > 0real;
            }
            assert forall|i: int| 0 <= i < 3 implies
                n * (ox * part::<N, B>(self.first(), i) + oy * part::<N, B>(self.quarter(), i)) == k * #[trigger] part::<N, B>(*ray, i) by {
                let (fi, qi, ri) = (part::<N, B>(self.first(), i), part::<N, B>(self.quarter(), i), part::<N, B>(*ray, i));
                assert(ri == s * fi + t * qi);
                assert(n * (ox * fi + oy * qi) == n * (ox * fi) + n * (oy * qi)) by (nonlinear_arith);
                assert(n * (ox * fi) == (ox * n) * fi && n * (oy * qi) == (oy * n) * qi) by (nonlinear_arith);
                assert((s * k) * fi == k * (s * fi) && (t * k) * qi == k * (t * qi)) by (nonlinear_arith);
                assert(k * (s * fi) + k * (t * qi) == k * (s * fi + t * qi)) by (nonlinear_arith);
            }
            assert(named::<N, B>(*self, ox, oy, *ray, n, k));
        }
        out
    }

    /// The vector that the parts name.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures named::<N, B>(*self, B::value(parts.x), B::value(parts.y), out, 1real, 1real),
    ))]
    pub(crate) fn raised<B: Exact<N>>(&self, parts: &Flat<N>, by: &B) -> [N; 3] {
        [self.raised_part(parts, 0, by), self.raised_part(parts, 1, by), self.raised_part(parts, 2, by)]
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires i < 3,
        ensures B::value(out) == B::value(parts.x) * part::<N, B>(self.first(), i as int)
            + B::value(parts.y) * part::<N, B>(self.quarter(), i as int),
    ))]
    fn raised_part<B: Exact<N>>(&self, parts: &Flat<N>, i: usize, by: &B) -> N {
        by.plus(&by.times(&parts.x, &self.first[i]), &by.times(&parts.y, &self.quarter[i]))
    }
}

#[cfg(verus_keep_ghost)]
verus! {

proof fn a_square_is_above_zero(a: real, b: real, c: real)
    ensures a != 0real || b != 0real || c != 0real ==> a * a + b * b + c * c > 0real,
{
    assert(a * a >= 0real && b * b >= 0real && c * c >= 0real) by (nonlinear_arith);
    if a != 0real { assert(a * a > 0real) by (nonlinear_arith) requires a != 0real; }
    if b != 0real { assert(b * b > 0real) by (nonlinear_arith) requires b != 0real; }
    if c != 0real { assert(c * c > 0real) by (nonlinear_arith) requires c != 0real; }
}

}
