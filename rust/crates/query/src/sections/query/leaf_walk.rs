//! In which order a spatial region meets the entries of its index.
//!
//! A region reads several runs of entries: those of each place, each partition and each larger cell that reaches into its
//! leaves. The page goes by leaf cell, then id, then place, and its cursor stands after one of those. So the walk takes the
//! first head of all runs each time, and refuses a run that goes back.
//!
//! The replay of a recorded page has the rows and not the entries. It walks them here too, as runs of one entry each, and so
//! meets them in the same order. `verification/verus/leaf_walk` mounts this file.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_scalar::lex;

use rtdb_storage_encoding::algebra::first_rows::{self, FirstRows};
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::algebra::first_rows::{Before, ranks};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where one index entry stands in a region's leaf order: its cell, row id and place.
pub type LeafOrder = (u64, Vec<u8>, Vec<u8>);

/// The same, borrowed.
pub(crate) type LeafPlace<'a> = (u64, &'a [u8], &'a [u8]);

/// The next entry of a run. The versions of a row share a leaf, and any of them may go first.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct LeafHead<E> {
    pub(crate) order: LeafOrder,
    pub(crate) entry: E,
}

/// The head of each run, or none where the run has ended.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct LeafWalk<E> {
    heads: FirstRows<Option<LeafHead<E>>>,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) type Leaf = (u64, Seq<u8>, Seq<u8>);

pub(crate) open spec fn leaf(order: LeafOrder) -> Leaf { (order.0, order.1@, order.2@) }

pub(crate) open spec fn leaf_at(place: LeafPlace<'_>) -> Leaf { (place.0, place.1@, place.2@) }

pub(crate) open spec fn leaf_before(a: Leaf, b: Leaf) -> bool {
    a.0 < b.0 || (a.0 == b.0 && (lex::before(a.1, b.1) || (a.1 == b.1 && lex::before(a.2, b.2))))
}

/// The head `a` may be taken ahead of `b`. A run that has ended stands behind all others.
pub(crate) open spec fn no_later<E>(a: Option<LeafHead<E>>, b: Option<LeafHead<E>>) -> bool {
    match (a, b) {
        (_, None) => true,
        (None, Some(_)) => false,
        (Some(a), Some(b)) => !leaf_before(leaf(b.order), leaf(a.order)),
    }
}

/// The order turned round: [`FirstRows`] keeps the last of its rows at hand.
pub(crate) open spec fn turned<E>() -> Before<Option<LeafHead<E>>> {
    |a: Option<LeafHead<E>>, b: Option<LeafHead<E>>| no_later(b, a)
}

pub(crate) proof fn leaves_have_an_order(a: Leaf, b: Leaf)
    ensures leaf_before(a, b) == (a != b && !leaf_before(b, a)),
{
    lex::order(a.1, b.1);
    lex::order(a.2, b.2);
    if a.0 == b.0 && a.1 == b.1 && a.2 == b.2 { assert(a == b); }
}

pub(crate) proof fn leaves_follow(a: Leaf, b: Leaf, c: Leaf)
    requires leaf_before(a, b), leaf_before(b, c),
    ensures leaf_before(a, c),
{
    if a.0 == b.0 && b.0 == c.0 {
        lex::order(a.1, b.1);
        lex::order(b.1, c.1);
        if a.1 != b.1 && b.1 != c.1 { lex::transitive(a.1, b.1, c.1); }
        if a.1 == b.1 && b.1 == c.1 { lex::transitive(a.2, b.2, c.2); }
    }
}

/// No later than, of leaves.
pub(crate) proof fn leaves_chain(a: Leaf, b: Leaf, c: Leaf)
    requires !leaf_before(b, a), !leaf_before(c, b),
    ensures !leaf_before(c, a),
{
    leaves_have_an_order(b, a);
    leaves_have_an_order(c, b);
    leaves_have_an_order(c, a);
    leaves_have_an_order(a, c);
    if a != b && b != c { leaves_follow(a, b, c); }
}

pub(crate) proof fn the_heads_have_an_order<E>()
    ensures ranks(turned::<E>()),
{
    reveal(ranks);
    let before = turned::<E>();
    assert forall|a: Option<LeafHead<E>>, b: Option<LeafHead<E>>| #[trigger] before(a, b) || #[trigger] before(b, a) by {
        if a is Some && b is Some { leaves_have_an_order(leaf(b->Some_0.order), leaf(a->Some_0.order)); }
        assert(no_later(a, b) || no_later(b, a));
    }
    assert forall|a: Option<LeafHead<E>>, b: Option<LeafHead<E>>, c: Option<LeafHead<E>>|
        #[trigger] before(a, b) && #[trigger] before(b, c) implies before(a, c) by {
        if a is Some && b is Some && c is Some { leaves_chain(leaf(c->Some_0.order), leaf(b->Some_0.order), leaf(a->Some_0.order)); }
        assert(no_later(c, a));
    }
}

/// None of the heads stands ahead of `order`.
pub(crate) open spec fn none_ahead<E>(heads: Seq<Option<LeafHead<E>>>, order: Leaf) -> bool {
    forall|i: int| 0 <= i < heads.len() ==>
        ((#[trigger] heads[i]) matches Some(head) ==> !leaf_before(leaf(head.order), order))
}

/// What a run goes on with after `order`.
pub(crate) open spec fn goes_back<E>(next: Option<LeafHead<E>>, order: Leaf) -> bool {
    next matches Some(head) && leaf_before(leaf(head.order), order)
}

impl<E> LeafWalk<E> {
    pub(crate) closed spec fn heads(self) -> Seq<Option<LeafHead<E>>> { self.heads.held() }

    /// The run whose head comes next.
    pub(crate) closed spec fn run(self) -> int { self.heads.latest_at() }

    pub(crate) closed spec fn sound(self) -> bool { self.heads.sound(turned::<E>()) && self.heads.is_full() }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == leaf_before(leaf_at(a), leaf_at(b))))]
fn leaf_ahead(a: LeafPlace<'_>, b: LeafPlace<'_>) -> bool {
    if a.0 != b.0 { return a.0 < b.0; }
    match lex::compare(a.1, b.1) {
        Ordering::Less => true,
        Ordering::Greater => false,
        Ordering::Equal => matches!(lex::compare(a.2, b.2), Ordering::Less),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == leaf_before(leaf(*a), leaf(*b))))]
fn stands_ahead(a: &LeafOrder, b: &LeafOrder) -> bool {
    leaf_ahead((a.0, a.1.as_slice(), a.2.as_slice()), (b.0, b.1.as_slice(), b.2.as_slice()))
}

/// Whether the page is full before the entry at `order`. `last` is the last hit that a full page holds, with its lookahead:
/// an entry at the same leaf still joins, since the versions of a row differ behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (last matches Some(last) && leaf_before(leaf_at(last), leaf_at(order))),
))]
pub(crate) fn behind_page(last: Option<LeafPlace<'_>>, order: LeafPlace<'_>) -> bool {
    match last { Some(last) => leaf_ahead(last, order), None => false }
}

/// Whether two entries are versions of one row at one cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (a.0 == b.0 && a.1@ == b.1@ && a.2@ == b.2@)))]
pub(super) fn same_leaf(a: LeafPlace<'_>, b: LeafPlace<'_>) -> bool {
    a.0 == b.0 && matches!(lex::compare(a.1, b.1), Ordering::Equal) && matches!(lex::compare(a.2, b.2), Ordering::Equal)
}

/// Whether `a` has to be taken ahead of `b`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !no_later(*b, *a)))]
fn sooner<E>(a: &Option<LeafHead<E>>, b: &Option<LeafHead<E>>) -> bool {
    match (a, b) {
        (None, _) => false,
        (Some(_), None) => true,
        (Some(a), Some(b)) => stands_ahead(&a.order, &b.order),
    }
}

/// Begins at the first entry of each run.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.sound(),
        forall|i: int| 0 <= i < heads@.len() ==> #[trigger] out.heads()[i] == heads@[i],
        heads@.len() <= out.heads().len(),
        forall|i: int| heads@.len() <= i < out.heads().len() ==> #[trigger] out.heads()[i] is None,
))]
pub(crate) fn begin_walk<E>(heads: Vec<Option<LeafHead<E>>>) -> LeafWalk<E> {
    let mut heads = heads;
    // A walk without a run has ended.
    if heads.is_empty() { heads.push(None); }
    let first = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !no_later(*b, *a)))]
        |a: &Option<LeafHead<E>>, b: &Option<LeafHead<E>>| -> bool { sooner(a, b) }
    };
    #[cfg(verus_keep_ghost)]
    proof! { the_heads_have_an_order::<E>(); }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(turned::<E>()) }
    let heads = first_rows::every_row(heads, first);
    LeafWalk { heads }
}

/// The next entry and its run, or none where every run has ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires walk.sound(),
    ensures
        0 <= walk.run() < walk.heads().len(),
        out matches Some(next) ==> {
            &&& next.0 == walk.run()
            &&& walk.heads()[walk.run()] == Some(*next.1)
            &&& none_ahead(walk.heads(), leaf(next.1.order))
        },
        out is None ==> forall|i: int| 0 <= i < walk.heads().len() ==> #[trigger] walk.heads()[i] is None,
))]
pub(crate) fn first_entry<E>(walk: &LeafWalk<E>) -> Option<(usize, &LeafHead<E>)> {
    #[cfg(verus_keep_ghost)]
    proof! { the_heads_have_an_order::<E>(); }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(turned::<E>()) }
    let found = first_rows::latest_row(&walk.heads);
    let (run, head) = found;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < walk.heads().len() implies no_later(*head, #[trigger] walk.heads()[i]) by {
            assert(turned::<E>()(walk.heads()[i], *head));
        }
    }
    match head {
        Some(head) => Some((run, head)),
        None => None,
    }
}

/// Takes the next entry, and `next` is what its run goes on with. None where every run has ended, or where the run goes back:
/// the page would then miss `next`, whose place lies ahead of a cursor that a page may hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires old(walk).sound(),
    ensures
        final(walk).sound(),
        0 <= old(walk).run() < old(walk).heads().len(),
        out matches Some(taken) ==> {
            &&& old(walk).heads()[old(walk).run()] == Some(taken)
            &&& final(walk).heads() == old(walk).heads().update(old(walk).run(), next)
            // Whatever is still to come stands no earlier.
            &&& none_ahead(old(walk).heads(), leaf(taken.order))
            &&& none_ahead(final(walk).heads(), leaf(taken.order))
        },
        out is None ==> {
            &&& final(walk).heads() == old(walk).heads()
            &&& (old(walk).heads()[old(walk).run()] matches Some(head) ==> goes_back(next, leaf(head.order)))
        },
))]
pub(crate) fn take_entry<E>(walk: &mut LeafWalk<E>, next: Option<LeafHead<E>>) -> Option<LeafHead<E>> {
    #[cfg(verus_keep_ghost)]
    proof! { the_heads_have_an_order::<E>(); }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(turned::<E>()) }
    let found = first_rows::latest_row(&walk.heads);
    let head = found.1;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < walk.heads().len() implies no_later(*head, #[trigger] walk.heads()[i]) by {
            assert(turned::<E>()(walk.heads()[i], *head));
        }
    }
    let Some(head) = head else { return None };
    if let Some(next) = &next {
        if stands_ahead(&next.order, &head.order) { return None; }
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost order = leaf(head.order); }
    #[cfg(verus_keep_ghost)]
    proof! { assert(none_ahead(walk.heads(), order)); }
    let first = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !no_later(*b, *a)))]
        |a: &Option<LeafHead<E>>, b: &Option<LeafHead<E>>| -> bool { sooner(a, b) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(turned::<E>()) }
    let taken = first_rows::replace_latest(&mut walk.heads, next, first);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(walk.heads() == old(walk).heads().update(old(walk).run(), next));
        assert(none_ahead(walk.heads(), order));
    }
    taken
}

#[cfg(test)]
mod tests {
    use super::*;

    fn head(cell: u64, id: &[u8], place: &[u8]) -> LeafHead<u64> { LeafHead { order: (cell, id.to_vec(), place.to_vec()), entry: cell } }

    fn walked(runs: Vec<Vec<LeafHead<u64>>>) -> Option<Vec<LeafOrder>> {
        let mut runs: Vec<_> = runs.into_iter().map(Vec::into_iter).collect();
        let mut walk = begin_walk(runs.iter_mut().map(Iterator::next).collect());
        let mut met = Vec::new();
        while let Some(run) = first_entry(&walk).map(|(run, _)| run) { met.push(take_entry(&mut walk, runs[run].next())?.order); }
        Some(met)
    }

    #[test]
    fn runs_and_single_rows_are_met_in_one_order() {
        let entries = || vec![
            vec![head(1, b"a", b"q"), head(3, b"a", b"q"), head(3, b"b", b"q")],
            vec![],
            vec![head(1, b"a", b"p"), head(2, b"z", b"p")],
            vec![head(1, b"a", b"q")],
        ];
        let met = walked(entries()).unwrap();
        let mut sorted: Vec<_> = entries().into_iter().flatten().map(|entry| entry.order).collect();
        sorted.sort();
        assert_eq!(met, sorted);
        assert_eq!(walked(entries().into_iter().flatten().rev().map(|entry| vec![entry]).collect()).unwrap(), met);
        assert!(walked(Vec::new()).unwrap().is_empty());
    }

    #[test]
    fn a_run_that_goes_back_is_refused() {
        assert!(walked(vec![vec![head(2, b"a", b"p"), head(1, b"a", b"p")]]).is_none());
        assert!(walked(vec![vec![head(2, b"b", b"p"), head(2, b"a", b"p")]]).is_none());
        assert!(walked(vec![vec![head(2, b"a", b"p"), head(2, b"a", b"p")]]).is_some());
    }

    #[test]
    fn a_full_page_still_takes_the_leaf_that_it_ends_at() {
        let last: LeafPlace<'_> = (2, b"b", b"p");
        assert!(!behind_page(None, (9, b"z", b"z")) && !behind_page(Some(last), last) && !behind_page(Some(last), (2, b"a", b"z")));
        assert!(behind_page(Some(last), (3, b"a", b"a")) && behind_page(Some(last), (2, b"c", b"a")) && behind_page(Some(last), (2, b"b", b"q")));
    }

    #[test]
    fn versions_of_one_row_share_a_leaf() {
        assert!(same_leaf((1, b"a", b"p"), (1, b"a", b"p")));
        assert!(!same_leaf((1, b"a", b"p"), (2, b"a", b"p")));
        assert!(!same_leaf((1, b"a", b"p"), (1, b"b", b"p")));
        assert!(!same_leaf((1, b"a", b"p"), (1, b"a", b"q")));
    }
}
