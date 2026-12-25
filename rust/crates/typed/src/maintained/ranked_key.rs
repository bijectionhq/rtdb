//! The rank of an entry in a maintained ranked window, and its order.
//!
//! Entries rank by their score in one direction, and by their key where the scores are equal. Two ranks of different
//! directions never meet in one window. They still have an order here, the ascending one first, so that the order is lawful
//! for every two ranks and an ordered map can be asked by it. Ranks that compare equal can differ in form, as 1.5 and 1.50.
//!
//! [`Worst`] turns the order round. A map keyed by it gives the last entry of a window first. The Verus area is
//! `ranked_window`.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use rtdb_value::comparison::same;
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_ord, obeys_cmp_partial_ord, obeys_partial_cmp_spec_properties},
    laws_eq::{obeys_eq, obeys_eq_spec_properties}, prelude::*, std_specs::cmp as orders, std_specs::cmp::{OrdSpec, PartialEqSpec, PartialOrdSpec},
};

/// Rank direction before deterministic tiebreaking on `K`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TopKOrder {
    /// Smaller scores rank first (spatial distance, spatial leaf order, vector cosine distance).
    Ascending,
    /// Larger scores rank first (BM25 text score, RRF fused score).
    Descending,
}

/// Deterministic rank key ordered by `order` on `score` and ascending on `key`.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RankedKey<S, K> {
    pub order: TopKOrder,
    pub score: S,
    pub key: K,
}

/// A rank that stands before every better one.
pub struct Worst<S, K>(pub RankedKey<S, K>);

#[cfg(verus_keep_ghost)]
verus! {

/// Scores and keys have a lawful order each.
pub open spec fn ordered<S: Ord, K: Ord>() -> bool { obeys_cmp::<S>() && obeys_cmp::<K>() }

/// What a clone gives compares equal to its original.
pub open spec fn clones_keep<T: Ord + Clone>() -> bool { forall|a: T, b: T| #[trigger] cloned(a, b) ==> same(a, b) }

pub open spec fn decided(first: Ordering, then: Ordering) -> Ordering { if first is Equal { then } else { first } }

pub open spec fn rank_order<S: Ord, K: Ord>(a: RankedKey<S, K>, b: RankedKey<S, K>) -> Ordering {
    match (a.order, b.order) {
        (TopKOrder::Ascending, TopKOrder::Descending) => Ordering::Less,
        (TopKOrder::Descending, TopKOrder::Ascending) => Ordering::Greater,
        (TopKOrder::Ascending, TopKOrder::Ascending) => decided(a.score.cmp_spec(&b.score), a.key.cmp_spec(&b.key)),
        (TopKOrder::Descending, TopKOrder::Descending) => decided(b.score.cmp_spec(&a.score), a.key.cmp_spec(&b.key)),
    }
}

/// What a lawful order says of three values.
pub open spec fn three<T: Ord>(a: T, b: T, c: T) -> bool {
    &&& a.cmp_spec(&a) is Equal
    &&& (a.cmp_spec(&b) is Less) == (b.cmp_spec(&a) is Greater)
    &&& (a.cmp_spec(&b) is Greater) == (b.cmp_spec(&a) is Less)
    &&& (b.cmp_spec(&c) is Less) == (c.cmp_spec(&b) is Greater)
    &&& (b.cmp_spec(&c) is Greater) == (c.cmp_spec(&b) is Less)
    &&& (a.cmp_spec(&c) is Less) == (c.cmp_spec(&a) is Greater)
    &&& (a.cmp_spec(&c) is Greater) == (c.cmp_spec(&a) is Less)
    &&& !(a.cmp_spec(&b) is Greater) && !(b.cmp_spec(&c) is Greater) ==> !(a.cmp_spec(&c) is Greater)
        && ((a.cmp_spec(&b) is Less || b.cmp_spec(&c) is Less) ==> a.cmp_spec(&c) is Less)
}

/// A lawful order compares any three values in every arrangement.
pub proof fn a_lawful_order_compares_three<T: Ord>(a: T, b: T, c: T)
    requires obeys_cmp::<T>(),
    ensures three(a, b, c), three(c, b, a),
{
    reveal(obeys_cmp_ord);
    reveal(obeys_cmp_partial_ord);
    reveal(obeys_eq_spec_properties);
    reveal(obeys_partial_cmp_spec_properties);
    assert forall|x: T, y: T| #[trigger] x.partial_cmp_spec(&y) == Some(x.cmp_spec(&y)) by {}
    assert forall|x: T, y: T| #[trigger] x.eq_spec(&y) == (x.cmp_spec(&y) is Equal) by {
        assert(x.partial_cmp_spec(&y) == Some(x.cmp_spec(&y)));
    }
    assert forall|x: T, y: T| (#[trigger] x.cmp_spec(&y) is Less) == (y.cmp_spec(&x) is Greater) by {
        assert(x.partial_cmp_spec(&y) == Some(x.cmp_spec(&y)));
        assert(y.partial_cmp_spec(&x) == Some(y.cmp_spec(&x)));
    }
    assert forall|x: T| #[trigger] x.cmp_spec(&x) is Equal by { assert((x.cmp_spec(&x) is Less) == (x.cmp_spec(&x) is Greater)); }
    if !(a.cmp_spec(&b) is Greater) && !(b.cmp_spec(&c) is Greater) { not_after(a, b, c); }
    if !(c.cmp_spec(&b) is Greater) && !(b.cmp_spec(&a) is Greater) { not_after(c, b, a); }
}

/// What does not rank after a second value, which does not rank after a third, does not rank after the third.
proof fn not_after<T: Ord>(a: T, b: T, c: T)
    requires
        obeys_cmp::<T>(),
        forall|x: T, y: T| (#[trigger] x.cmp_spec(&y) is Less) == (y.cmp_spec(&x) is Greater),
        forall|x: T, y: T| #[trigger] x.eq_spec(&y) == (x.cmp_spec(&y) is Equal),
        forall|x: T, y: T| #[trigger] x.partial_cmp_spec(&y) == Some(x.cmp_spec(&y)),
        !(a.cmp_spec(&b) is Greater), !(b.cmp_spec(&c) is Greater),
    ensures
        !(a.cmp_spec(&c) is Greater),
        a.cmp_spec(&b) is Less || b.cmp_spec(&c) is Less ==> a.cmp_spec(&c) is Less,
{
    reveal(obeys_eq_spec_properties);
    reveal(obeys_partial_cmp_spec_properties);
    assert(a.partial_cmp_spec(&b) == Some(a.cmp_spec(&b)) && b.partial_cmp_spec(&a) == Some(b.cmp_spec(&a)));
    assert(b.partial_cmp_spec(&c) == Some(b.cmp_spec(&c)) && c.partial_cmp_spec(&b) == Some(c.cmp_spec(&b)));
    assert(a.partial_cmp_spec(&c) == Some(a.cmp_spec(&c)) && c.partial_cmp_spec(&a) == Some(c.cmp_spec(&a)));
    assert(a.eq_spec(&b) == b.eq_spec(&a) && b.eq_spec(&c) == c.eq_spec(&b) && a.eq_spec(&c) == c.eq_spec(&a));
    if a.cmp_spec(&c) is Greater {
        if a.cmp_spec(&b) is Less { assert(c.cmp_spec(&b) is Less); }
        else if b.cmp_spec(&c) is Less { assert(b.cmp_spec(&a) is Less); }
        else { assert(a.eq_spec(&b) && b.eq_spec(&c)); }
    } else if a.cmp_spec(&c) is Equal {
        if a.cmp_spec(&b) is Less && b.cmp_spec(&c) is Equal { assert(a.eq_spec(&c) && c.eq_spec(&b)); }
        if a.cmp_spec(&b) is Equal && b.cmp_spec(&c) is Less { assert(b.eq_spec(&a) && a.eq_spec(&c)); }
    }
}

/// A type whose comparison meets [`three`] everywhere has a lawful order.
proof fn lawful_where_three_are<T: Ord>()
    requires
        T::obeys_eq_spec(), T::obeys_partial_cmp_spec(), T::obeys_cmp_spec(),
        forall|x: T, y: T| #[trigger] x.partial_cmp_spec(&y) == Some(x.cmp_spec(&y)),
        forall|x: T, y: T| #[trigger] x.eq_spec(&y) == (x.cmp_spec(&y) is Equal),
        forall|x: T, y: T, z: T| #[trigger] three(x, y, z),
    ensures obeys_cmp::<T>(),
{
    reveal(obeys_eq_spec_properties);
    reveal(obeys_partial_cmp_spec_properties);
    reveal(obeys_cmp_partial_ord);
    reveal(obeys_cmp_ord);
    assert forall|x: T, y: T| #[trigger] x.eq_spec(&y) <==> y.eq_spec(&x) by { assert(three(x, y, x)); }
    assert forall|x: T, y: T, z: T| x.eq_spec(&y) && #[trigger] y.eq_spec(&z) implies #[trigger] x.eq_spec(&z) by {
        assert(three(x, y, z));
        assert(three(z, y, x));
    }
    assert(obeys_eq::<T>());
    assert forall|x: T, y: T| #[trigger] x.partial_cmp_spec(&y) == Some(Ordering::Less)
        <==> y.partial_cmp_spec(&x) == Some(Ordering::Greater) by { assert(three(x, y, x)); }
    assert forall|x: T, y: T, z: T| x.partial_cmp_spec(&y) == Some(Ordering::Less)
        && #[trigger] y.partial_cmp_spec(&z) == Some(Ordering::Less)
        implies #[trigger] x.partial_cmp_spec(&z) == Some(Ordering::Less) by { assert(three(x, y, z)); }
    assert forall|x: T, y: T, z: T| x.partial_cmp_spec(&y) == Some(Ordering::Greater)
        && #[trigger] y.partial_cmp_spec(&z) == Some(Ordering::Greater)
        implies #[trigger] x.partial_cmp_spec(&z) == Some(Ordering::Greater) by {
        assert(three(x, y, z));
        assert(three(z, y, x));
    }
}

/// Three ranks compare lawfully where scores and keys do.
pub proof fn three_ranks_compare<S: Ord, K: Ord>(a: RankedKey<S, K>, b: RankedKey<S, K>, c: RankedKey<S, K>)
    requires ordered::<S, K>(),
    ensures three(a, b, c), three(c, b, a),
{
    a_lawful_order_compares_three(a.score, b.score, c.score);
    a_lawful_order_compares_three(a.key, b.key, c.key);
}

/// RANKED-KEY-1: ranks have a lawful order, best first and worst first.
pub proof fn ranks_are_ordered<S: Ord, K: Ord>()
    requires ordered::<S, K>(),
    ensures obeys_cmp::<RankedKey<S, K>>(), obeys_cmp::<Worst<S, K>>(),
{
    reveal(obeys_cmp_ord);
    assert forall|x: RankedKey<S, K>, y: RankedKey<S, K>, z: RankedKey<S, K>| #[trigger] three(x, y, z) by { three_ranks_compare(x, y, z); }
    lawful_where_three_are::<RankedKey<S, K>>();
    assert forall|x: Worst<S, K>, y: Worst<S, K>, z: Worst<S, K>| #[trigger] three(x, y, z) by {
        three_ranks_compare(x.0, y.0, z.0);
    }
    lawful_where_three_are::<Worst<S, K>>();
}

/// RANKED-KEY-2: two ranks compare equal exactly where their direction, their score and their key do.
pub proof fn a_tie_is_one_of_all_parts<S: Ord, K: Ord>()
    requires ordered::<S, K>(),
    ensures
        forall|a: RankedKey<S, K>, b: RankedKey<S, K>| #[trigger] same(a, b)
            == (a.order == b.order && same(a.score, b.score) && same(a.key, b.key)),
{
    assert forall|a: RankedKey<S, K>, b: RankedKey<S, K>| #[trigger] same(a, b)
        == (a.order == b.order && same(a.score, b.score) && same(a.key, b.key)) by {
        a_lawful_order_compares_three(a.score, b.score, a.score);
    }
}

impl<S: Ord, K: Ord> orders::PartialEqSpecImpl for RankedKey<S, K> {
    open spec fn obeys_eq_spec() -> bool { S::obeys_cmp_spec() && K::obeys_cmp_spec() }
    open spec fn eq_spec(&self, other: &Self) -> bool { rank_order(*self, *other) is Equal }
}

impl<S: Ord, K: Ord> orders::PartialOrdSpecImpl for RankedKey<S, K> {
    open spec fn obeys_partial_cmp_spec() -> bool { S::obeys_cmp_spec() && K::obeys_cmp_spec() }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(rank_order(*self, *other)) }
}

impl<S: Ord, K: Ord> orders::OrdSpecImpl for RankedKey<S, K> {
    open spec fn obeys_cmp_spec() -> bool { S::obeys_cmp_spec() && K::obeys_cmp_spec() }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { rank_order(*self, *other) }
}

impl<S: Ord, K: Ord> orders::PartialEqSpecImpl for Worst<S, K> {
    open spec fn obeys_eq_spec() -> bool { S::obeys_cmp_spec() && K::obeys_cmp_spec() }
    open spec fn eq_spec(&self, other: &Self) -> bool { rank_order(other.0, self.0) is Equal }
}

impl<S: Ord, K: Ord> orders::PartialOrdSpecImpl for Worst<S, K> {
    open spec fn obeys_partial_cmp_spec() -> bool { S::obeys_cmp_spec() && K::obeys_cmp_spec() }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(rank_order(other.0, self.0)) }
}

impl<S: Ord, K: Ord> orders::OrdSpecImpl for Worst<S, K> {
    open spec fn obeys_cmp_spec() -> bool { S::obeys_cmp_spec() && K::obeys_cmp_spec() }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { rank_order(other.0, self.0) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<S, K> RankedKey<S, K> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.order == order, out.score == score, out.key == key,
    ))]
    pub fn new(order: TopKOrder, score: S, key: K) -> Self { Self { order, score, key } }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<S: Ord + Clone, K: Ord + Clone> RankedKey<S, K> {
    /// A second copy of the rank.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires ordered::<S, K>(), clones_keep::<S>(), clones_keep::<K>(),
        ensures same(*self, out),
    ))]
    pub(super) fn again(&self) -> Self {
        let score = self.score.clone();
        let key = self.key.clone();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(cloned(self.score, score) && cloned(self.key, key));
            a_tie_is_one_of_all_parts::<S, K>();
        }
        Self { order: self.order, score, key }
    }
}

impl<S: Ord, K: Ord> Ord for RankedKey<S, K> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        S::obeys_cmp_spec() && K::obeys_cmp_spec() ==> out == rank_order(*self, *other),
    ))]
    fn cmp(&self, other: &Self) -> Ordering {
        let by_score = match (self.order, other.order) {
            (TopKOrder::Ascending, TopKOrder::Descending) => return Ordering::Less,
            (TopKOrder::Descending, TopKOrder::Ascending) => return Ordering::Greater,
            (TopKOrder::Ascending, TopKOrder::Ascending) => self.score.cmp(&other.score),
            (TopKOrder::Descending, TopKOrder::Descending) => other.score.cmp(&self.score),
        };
        match by_score {
            Ordering::Equal => self.key.cmp(&other.key),
            decided => decided,
        }
    }
}

impl<S: Ord, K: Ord> PartialOrd for RankedKey<S, K> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        S::obeys_cmp_spec() && K::obeys_cmp_spec() ==> out == Some(rank_order(*self, *other)),
    ))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl<S: Ord, K: Ord> PartialEq for RankedKey<S, K> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        S::obeys_cmp_spec() && K::obeys_cmp_spec() ==> out == (rank_order(*self, *other) is Equal),
    ))]
    fn eq(&self, other: &Self) -> bool { matches!(self.cmp(other), Ordering::Equal) }
}

impl<S: Ord, K: Ord> Eq for RankedKey<S, K> {}

impl<S: Ord, K: Ord> Ord for Worst<S, K> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        S::obeys_cmp_spec() && K::obeys_cmp_spec() ==> out == rank_order(other.0, self.0),
    ))]
    fn cmp(&self, other: &Self) -> Ordering { other.0.cmp(&self.0) }
}

impl<S: Ord, K: Ord> PartialOrd for Worst<S, K> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        S::obeys_cmp_spec() && K::obeys_cmp_spec() ==> out == Some(rank_order(other.0, self.0)),
    ))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl<S: Ord, K: Ord> PartialEq for Worst<S, K> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        S::obeys_cmp_spec() && K::obeys_cmp_spec() ==> out == (rank_order(other.0, self.0) is Equal),
    ))]
    fn eq(&self, other: &Self) -> bool { matches!(self.cmp(other), Ordering::Equal) }
}

impl<S: Ord, K: Ord> Eq for Worst<S, K> {}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn ranks_of_two_directions_have_one_order() {
        let ranks: Vec<_> = [TopKOrder::Ascending, TopKOrder::Descending].into_iter()
            .flat_map(|order| (0..3).flat_map(move |score| (0..2).map(move |key| RankedKey::new(order, score, key)))).collect();
        for a in &ranks {
            for b in &ranks {
                assert_eq!(a.cmp(b), b.cmp(a).reverse(), "{a:?} {b:?}");
                assert_eq!(Worst(a.again()).cmp(&Worst(b.again())), b.cmp(a), "{a:?} {b:?}");
                for c in &ranks { assert!(!(a <= b && b <= c) || a <= c, "{a:?} {b:?} {c:?}"); }
            }
        }
        assert!(RankedKey::new(TopKOrder::Descending, 2, 9) < RankedKey::new(TopKOrder::Descending, 1, 0));
        assert!(RankedKey::new(TopKOrder::Descending, 2, 0) < RankedKey::new(TopKOrder::Descending, 2, 9));
    }
}
