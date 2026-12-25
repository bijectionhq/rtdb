//! The search for the least distance between the items of two packed trees.
//!
//! A pair of nodes waits with a bound: no two items below them are nearer than it. The pair with the least bound comes next,
//! and the search ends where that bound is no nearer than what was found. The port [`Measures`] promises nothing, and nothing
//! is assumed of it: the answer says which bounds and which distances it was told, and what follows from them.
//! `verification/verus/box_tree` mounts this file.

#![allow(unexpected_cfgs)]

use super::{frontier::Frontier, nodes::Nodes};
use crate::{boxes::Bounds, float::{is_number, least, may_be_nearer}};

#[cfg(verus_keep_ghost)]
use super::{frontier::Waiting, nodes::{Node, both, pairs_present, parted, popped_members, pushed_members}};
#[cfg(verus_keep_ghost)]
use crate::float::{ieee, in_order, number, ordered_are_numbers};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whoever measures.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) trait Measures<E> {
    /// Accounts for a step.
    fn charge(&mut self) -> Result<(), E>;

    /// Accounts for a pair that waits.
    fn hold(&mut self) -> Result<(), E>;

    /// Accounts for a pair that waits no more.
    fn release(&mut self);

    /// A distance than which nothing in the first box is nearer to anything in the second.
    fn bound(&mut self, ours: &Bounds, theirs: &Bounds) -> f64;

    /// The distance of two items, or `best` where they are no nearer.
    fn measure(&mut self, ours: usize, theirs: usize, best: f64) -> Result<f64, E>;
}

/// The least distance that was found, and what it rests on.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Found {
    pub(crate) best: f64,
    /// Pairs of nodes, each with its bound.
    #[cfg(verus_keep_ghost)]
    bounds: Ghost<Set<Waiting>>,
    /// Pairs of items, each with its distance.
    #[cfg(verus_keep_ghost)]
    distances: Ghost<Set<(usize, usize, f64)>>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Two items stand below the pair of nodes `roots`.
pub open spec fn sought(ours: Nodes, theirs: Nodes, roots: (usize, usize), m: int, n: int, a: usize, b: usize) -> bool {
    both(ours.nodes(), theirs.nodes(), roots, m, n) && ours.item(m) == Some(a) && theirs.item(n) == Some(b)
}

impl Found {
    /// The bound of a pair of nodes was told as `x.0`, or was NaN and is taken as 0.
    pub closed spec fn bounded(self, x: Waiting) -> bool { self.bounds@.contains(x) }

    /// The distance of two items was told as `x.2`.
    pub closed spec fn measured(self, x: (usize, usize, f64)) -> bool { self.distances@.contains(x) }

    /// The two items were measured, and the answer is no farther; or they stand below nodes whose bound the answer reaches.
    pub open spec fn tells(self, ours: Seq<Node>, theirs: Seq<Node>, m: int, n: int, a: usize, b: usize) -> bool {
        ||| exists|d: f64| #[trigger] self.measured((a, b, d)) && (number(d) ==> self.best.ieee_le(d))
        ||| exists|x: Waiting| #[trigger] self.bounded(x) && both(ours, theirs, (x.1, x.2), m, n) && self.best.ieee_le(x.0)
    }

    /// The answer is the distance with which the search began, or one that was measured.
    pub open spec fn comes_from(self, start: f64) -> bool {
        self.best == start || exists|x: (usize, usize, f64)| #[trigger] self.measured(x) && x.2 == self.best
    }

    /// Nothing that was told is forgotten, and the answer gets no farther.
    spec fn goes_on_to(self, later: Found) -> bool {
        &&& forall|x: Waiting| #[trigger] self.bounded(x) ==> later.bounded(x)
        &&& forall|x: (usize, usize, f64)| #[trigger] self.measured(x) ==> later.measured(x)
        &&& number(self.best) ==> later.best.ieee_le(self.best)
    }
}

spec fn waits_for(ours: Seq<Node>, theirs: Seq<Node>, waits: Seq<Waiting>, m: int, n: int) -> bool {
    exists|x: Waiting| #[trigger] waits.contains(x) && both(ours, theirs, (x.1, x.2), m, n)
}

/// Two items stand below a pair that is to be looked at or that waits, or the answer tells of them.
spec fn settled(
    found: Found, ours: Seq<Node>, theirs: Seq<Node>, opened: Seq<(usize, usize)>, waits: Seq<Waiting>, m: int, n: int, a: usize, b: usize,
) -> bool {
    parted(ours, theirs, opened, m, n) || waits_for(ours, theirs, waits, m, n) || found.tells(ours, theirs, m, n, a, b)
}

/// Each pair that waits has the bound that was told, a number, and is a pair of nodes.
spec fn listed(found: Found, ours: Seq<Node>, theirs: Seq<Node>, waits: Seq<Waiting>) -> bool {
    forall|x: Waiting| #[trigger] waits.contains(x) ==> found.bounded(x) && number(x.0) && x.1 < ours.len() && x.2 < theirs.len()
}

/// What holds between two steps.
spec fn kept(
    found: Found, ours: Nodes, theirs: Nodes, roots: (usize, usize), start: f64, opened: Seq<(usize, usize)>, waits: Seq<Waiting>,
) -> bool {
    &&& forall|m: int, n: int, a: usize, b: usize| #[trigger] sought(ours, theirs, roots, m, n, a, b)
        ==> settled(found, ours.nodes(), theirs.nodes(), opened, waits, m, n, a, b)
    &&& pairs_present(ours.nodes(), theirs.nodes(), opened)
    &&& listed(found, ours.nodes(), theirs.nodes(), waits)
    &&& found.comes_from(start)
    &&& number(start) ==> found.best.ieee_le(start)
}

/// What was settled stays settled, but for what stands below the pair of nodes that was taken.
proof fn stays_told(
    found: Found, later: Found, ours: Seq<Node>, theirs: Seq<Node>, opened: Seq<(usize, usize)>, opened_later: Seq<(usize, usize)>,
    waits: Seq<Waiting>, waits_later: Seq<Waiting>, taken: (usize, usize), m: int, n: int, a: usize, b: usize,
)
    requires
        settled(found, ours, theirs, opened, waits, m, n, a, b), found.goes_on_to(later),
        forall|x: (usize, usize)| #[trigger] opened.contains(x) ==> x == taken || opened_later.contains(x),
        forall|x: Waiting| #[trigger] waits.contains(x) ==> (x.1, x.2) == taken || waits_later.contains(x),
    ensures settled(later, ours, theirs, opened_later, waits_later, m, n, a, b) || both(ours, theirs, taken, m, n),
{
    if parted(ours, theirs, opened, m, n) {
        let x = choose|x: (usize, usize)| #[trigger] opened.contains(x) && both(ours, theirs, x, m, n);
        assert(x == taken || opened_later.contains(x));
    } else if waits_for(ours, theirs, waits, m, n) {
        let x = choose|x: Waiting| #[trigger] waits.contains(x) && both(ours, theirs, (x.1, x.2), m, n);
        assert((x.1, x.2) == taken || waits_later.contains(x));
    } else if exists|d: f64| #[trigger] found.measured((a, b, d)) && (number(d) ==> found.best.ieee_le(d)) {
        let d = choose|d: f64| #[trigger] found.measured((a, b, d)) && (number(d) ==> found.best.ieee_le(d));
        assert(later.measured((a, b, d)));
        if number(d) {
            ordered_are_numbers(found.best, d);
            in_order(later.best, found.best, d);
        }
        assert(later.tells(ours, theirs, m, n, a, b));
    } else {
        let x = choose|x: Waiting| #[trigger] found.bounded(x) && both(ours, theirs, (x.1, x.2), m, n) && found.best.ieee_le(x.0);
        assert(later.bounded(x));
        ordered_are_numbers(found.best, x.0);
        in_order(later.best, found.best, x.0);
        assert(later.tells(ours, theirs, m, n, a, b));
    }
}

}

/// The least of `start` and of the distances of all pairs of items below the two nodes. The answer tells of every such pair:
/// it was measured and is no nearer, or its nodes have a bound that is no nearer. Of equal bounds the first nodes come first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(), ours.sound(), theirs.sound(), left < ours.nodes().len(), right < theirs.nodes().len(),
    ensures
        out matches Ok(found) ==> forall|m: int, n: int, a: usize, b: usize| #[trigger] sought(*ours, *theirs, (left, right), m, n, a, b)
            ==> found.tells(ours.nodes(), theirs.nodes(), m, n, a, b),
        out matches Ok(found) ==> found.comes_from(start) && (number(start) ==> found.best.ieee_le(start)),
))]
#[cfg_attr(verus_keep_ghost, verifier::exec_allows_no_decreases_clause)]
pub(crate) fn nearest<E, S: Measures<E>>(
    ours: &Nodes, left: usize, theirs: &Nodes, right: usize, start: f64, by: &mut S,
) -> Result<Found, E> {
    let mut found = Found {
        best: start,
        #[cfg(verus_keep_ghost)]
        bounds: verus_exec_expr!(Ghost(Set::empty())),
        #[cfg(verus_keep_ghost)]
        distances: verus_exec_expr!(Ghost(Set::empty())),
    };
    let mut waiting = Frontier::new();
    let mut opened: Vec<(usize, usize)> = Vec::new();
    opened.push((left, right));
    #[cfg(verus_keep_ghost)]
    proof! {
        pushed_members(Seq::<(usize, usize)>::empty(), (left, right));
        assert(opened@ =~= Seq::<(usize, usize)>::empty().push((left, right)));
        assert forall|m: int, n: int, a: usize, b: usize| #[trigger] sought(*ours, *theirs, (left, right), m, n, a, b)
            implies settled(found, ours.nodes(), theirs.nodes(), opened@, waiting.waits(), m, n, a, b) by {
            assert(opened@.contains((left, right)));
        }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ieee(), ours.sound(), theirs.sound(), waiting.sound(),
            kept(found, *ours, *theirs, (left, right), start, opened@, waiting.waits()),
    ))]
    loop {
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                ieee(), ours.sound(), theirs.sound(), waiting.sound(),
                kept(found, *ours, *theirs, (left, right), start, opened@, waiting.waits()),
            ensures
                opened@.len() == 0, waiting.sound(),
                kept(found, *ours, *theirs, (left, right), start, opened@, waiting.waits()),
        ))]
        loop {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = opened@; let ghost was = found; let ghost waited = waiting.waits(); }
            let Some((one, other)) = opened.pop() else { break };
            #[cfg(verus_keep_ghost)]
            proof! { popped_members(before); assert(opened@ =~= before.drop_last()); assert(before.contains((one, other))); }
            match by.charge() { Ok(()) => {}, Err(error) => return Err(error) }
            let told = by.bound(ours.bbox(one), theirs.bbox(other));
            // NaN says nothing, and a distance is at least 0.
            let lower = if is_number(told) { told } else { 0.0 };
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(0.0f64.ieee_le(0.0f64)) by (bit_vector);
                found.bounds@ = found.bounds@.insert((lower, one, other));
            }
            let nearer = may_be_nearer(lower, found.best);
            if nearer {
                match by.hold() { Ok(()) => {}, Err(error) => return Err(error) }
                waiting.add((lower, one, other));
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(number(lower) && found.best == was.best);
                assert(was.best.ieee_le(was.best) ==> found.best.ieee_le(was.best));
                assert(was.goes_on_to(found));
                assert(found.bounded((lower, one, other)));
                if !nearer { assert(found.best.ieee_le(lower)); }
                assert forall|m: int, n: int, a: usize, b: usize| #[trigger] sought(*ours, *theirs, (left, right), m, n, a, b)
                    implies settled(found, ours.nodes(), theirs.nodes(), opened@, waiting.waits(), m, n, a, b) by {
                    stays_told(
                        was, found, ours.nodes(), theirs.nodes(), before, opened@, waited, waiting.waits(), (one, other), m, n, a, b,
                    );
                    if both(ours.nodes(), theirs.nodes(), (one, other), m, n) {
                        if nearer { assert(waiting.waits().contains((lower, one, other))); }
                        else { assert(found.tells(ours.nodes(), theirs.nodes(), m, n, a, b)); }
                    }
                }
                assert(found.comes_from(start)) by {
                    if was.best != start {
                        let x = choose|x: (usize, usize, f64)| #[trigger] was.measured(x) && x.2 == was.best;
                        assert(found.measured(x));
                    }
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost waited = waiting.waits(); let ghost was = found; let ghost looked = opened@; }
        let Some((lower, one, other)) = waiting.take() else {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|m: int, n: int, a: usize, b: usize| #[trigger] sought(*ours, *theirs, (left, right), m, n, a, b)
                    implies found.tells(ours.nodes(), theirs.nodes(), m, n, a, b) by {
                    assert(settled(found, ours.nodes(), theirs.nodes(), opened@, waited, m, n, a, b));
                    assert(forall|x: (usize, usize)| !opened@.contains(x));
                }
            }
            return Ok(found);
        };
        #[cfg(verus_keep_ghost)]
        proof! { assert(waited.contains((lower, one, other)) && number(lower)); }
        by.release();
        match by.charge() { Ok(()) => {}, Err(error) => return Err(error) }
        if !may_be_nearer(lower, found.best) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(found.best.ieee_le(lower));
                assert forall|m: int, n: int, a: usize, b: usize| #[trigger] sought(*ours, *theirs, (left, right), m, n, a, b)
                    implies found.tells(ours.nodes(), theirs.nodes(), m, n, a, b) by {
                    assert(settled(found, ours.nodes(), theirs.nodes(), opened@, waited, m, n, a, b));
                    assert(forall|x: (usize, usize)| !opened@.contains(x));
                    if waits_for(ours.nodes(), theirs.nodes(), waited, m, n) {
                        let x = choose|x: Waiting| #[trigger] waited.contains(x) && both(ours.nodes(), theirs.nodes(), (x.1, x.2), m, n);
                        assert(x == (lower, one, other) || waiting.waits().contains(x));
                        in_order(found.best, lower, x.0);
                        assert(found.bounded(x));
                    }
                }
            }
            return Ok(found);
        }
        match (ours.item_of(one), theirs.item_of(other)) {
            (Some(a), Some(b)) => {
                let distance = match by.measure(a, b, found.best) { Ok(distance) => distance, Err(error) => return Err(error) };
                found.best = least(found.best, distance);
                #[cfg(verus_keep_ghost)]
                proof! {
                    found.distances@ = found.distances@.insert((a, b, distance));
                    assert(found.measured((a, b, distance)));
                    assert(number(start) ==> found.best.ieee_le(start)) by {
                        if number(start) {
                            ordered_are_numbers(was.best, start);
                            in_order(found.best, was.best, start);
                        }
                    }
                    assert(found.comes_from(start)) by {
                        if found.best != distance && was.best != start {
                            let x = choose|x: (usize, usize, f64)| #[trigger] was.measured(x) && x.2 == was.best;
                            assert(found.measured(x));
                        }
                    }
                }
            }
            (_, _) => ours.split(one, theirs, other, &mut opened),
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(was.goes_on_to(found));
            assert forall|m: int, n: int, a: usize, b: usize| #[trigger] sought(*ours, *theirs, (left, right), m, n, a, b)
                implies settled(found, ours.nodes(), theirs.nodes(), opened@, waiting.waits(), m, n, a, b) by {
                stays_told(
                    was, found, ours.nodes(), theirs.nodes(), looked, opened@, waited, waiting.waits(), (one, other), m, n, a, b,
                );
                if both(ours.nodes(), theirs.nodes(), (one, other), m, n)
                    && ours.item(one as int) is Some && theirs.item(other as int) is Some {
                    ours.an_item_stands_alone(one as int, m);
                    theirs.an_item_stands_alone(other as int, n);
                    assert(found.tells(ours.nodes(), theirs.nodes(), m, n, a, b));
                }
            }
        }
    }
}
