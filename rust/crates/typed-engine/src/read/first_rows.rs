//! The rows of a page while the read still goes on: the first of the order among all rows that it has offered.
//!
//! The rows stay where they are, because a row owns its key. A heap of their places keeps the last of them at its root
//! ([`rtdb_storage_encoding::algebra::heap`]), so a further row is refused or it takes the place of that one.
//! `verification/verus/first_rows` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::algebra::heap;

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::algebra::heap::{Order, lawful, no_later, ordered_from, parent, root_is_least};
#[cfg(verus_keep_ghost)]
use vstd::{multiset::Multiset, prelude::*, relations::{strongly_connected, transitive}};

/// At most `room` rows. `heap` holds the place of each once, and orders them from when there is no more room.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct FirstRows<T> {
    rows: Vec<T>,
    heap: Vec<usize>,
    room: usize,
}

/// What became of a row.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Offered<T> {
    /// It is held, and no other row leaves.
    Held,
    /// It is held, and this one leaves.
    Replaced(T),
    /// It is not held.
    Refused(T),
}

#[cfg(verus_keep_ghost)]
verus! {
/// When a row may stand before another. Any two rows compare.
pub(crate) type Before<T> = spec_fn(T, T) -> bool;

#[verifier::opaque]
pub(crate) open spec fn ranks<T>(before: Before<T>) -> bool { strongly_connected(before) && transitive(before) }

/// `later` tells when the left row must stand after the right one.
pub(crate) open spec fn tells_later<T, P: Fn(&T, &T) -> bool>(later: P, before: Before<T>) -> bool {
    &&& forall|a: &T, b: &T| #[trigger] call_requires(later, (a, b))
    &&& forall|a: &T, b: &T, out: bool| #[trigger] call_ensures(later, (a, b), out) ==> out == !before(*a, *b)
}

pub(crate) open spec fn total_later<T, P: Fn(&T, &T) -> bool>(later: P) -> bool {
    &&& forall|a: &T, b: &T| #[trigger] call_requires(later, (a, b))
    &&& forall|a: &T, b: &T, x: bool, y: bool|
        #[trigger] call_ensures(later, (a, b), x) && #[trigger] call_ensures(later, (a, b), y) ==> x == y
}

pub(crate) open spec fn before_of<T, P: Fn(&T, &T) -> bool>(later: P) -> Before<T> {
    |a: T, b: T| !(choose|out: bool| call_ensures(later, (&a, &b), out))
}

pub(crate) proof fn total_later_tells<T, P: Fn(&T, &T) -> bool>(later: P)
    requires total_later(later),
    ensures tells_later(later, before_of(later)),
{
    assert forall|a: &T, b: &T, out: bool| #[trigger] call_ensures(later, (a, b), out)
        implies out == !before_of(later)(*a, *b) by {
        assert(exists|y: bool| call_ensures(later, (a, b), y));
        let c = choose|y: bool| call_ensures(later, (a, b), y);
        assert(call_ensures(later, (a, b), c));
        assert(out == c);
        assert(before_of(later)(*a, *b) == !c);
    }
}

/// The places of `rows`, the latest row first.
spec fn by_latest<'a, T>(rows: Seq<T>, before: Before<T>) -> Order<usize, &'a T> {
    Order {
        valid: |place: usize| place < rows.len(),
        key: |place: usize| &rows[place as int],
        no_later: |a: &'a T, b: &'a T| before(*b, *a),
    }
}

/// `heap` holds each place below `len` once.
spec fn places(heap: Seq<usize>, len: nat) -> bool {
    forall|place: usize| #[trigger] heap.to_multiset().count(place) == if place < len { 1nat } else { 0nat }
}

/// `held` and `gone` are the rows of `seen`, and no row that is gone must stand before a held one.
pub(super) open spec fn parted<T>(before: Before<T>, held: Seq<T>, gone: Multiset<T>, seen: Multiset<T>) -> bool {
    &&& held.to_multiset().add(gone) == seen
    &&& forall|i: int, other: T| 0 <= i < held.len() && #[trigger] gone.count(other) > 0 ==> before(#[trigger] held[i], other)
}

/// `held` are the first rows of `seen`, as many as there is room for. No row is gone while there is room.
pub(super) open spec fn firsts<T>(before: Before<T>, held: Seq<T>, room: nat, seen: Multiset<T>) -> bool {
    &&& held.len() <= room
    &&& exists|gone: Multiset<T>| #[trigger] parted(before, held, gone, seen)
        && (held.len() < room ==> gone == Multiset::<T>::empty())
}

impl<T> FirstRows<T> {
    pub(crate) closed spec fn held(self) -> Seq<T> { self.rows@ }

    pub(crate) closed spec fn holds_up_to(self) -> nat { self.room as nat }

    pub(crate) closed spec fn sound(self, before: Before<T>) -> bool {
        &&& 0 < self.room && self.rows@.len() <= self.room && self.heap@.len() == self.rows@.len()
        &&& places(self.heap@, self.rows@.len())
        &&& self.rows@.len() == self.room ==> ordered_from(by_latest(self.rows@, before), self.heap@, 0)
    }

    pub(crate) closed spec fn is_full(self) -> bool { self.rows@.len() == self.room }

    /// The place of the last row, once there is no more room.
    pub(crate) closed spec fn latest_at(self) -> int { self.heap@[0] as int }
}

pub(crate) proof fn compares<T>(before: Before<T>, a: T, b: T)
    requires ranks(before),
    ensures before(a, b) || before(b, a),
{
    reveal(ranks);
}

pub(crate) proof fn follows<T>(before: Before<T>, a: T, b: T, c: T)
    requires ranks(before), before(a, b), before(b, c),
    ensures before(a, c),
{
    reveal(ranks);
}

proof fn the_places_have_an_order<T>(rows: Seq<T>, before: Before<T>)
    requires ranks(before),
    ensures lawful(by_latest(rows, before)),
{
    reveal(lawful);
    let later = by_latest(rows, before).no_later;
    assert forall|a: &T, b: &T| #[trigger] later(a, b) || #[trigger] later(b, a) by { compares(before, *a, *b); }
    assert forall|a: &T, b: &T, c: &T| #[trigger] later(a, b) && #[trigger] later(b, c) implies later(a, c) by {
        follows(before, *c, *b, *a);
    }
}

proof fn a_place_is_a_row(heap: Seq<usize>, len: nat, i: int)
    requires places(heap, len), 0 <= i < heap.len(),
    ensures heap[i] < len,
{
    heap.to_multiset_ensures();
    assert(heap.contains(heap[i]));
    assert(heap.to_multiset().count(heap[i]) > 0);
}

proof fn the_root_stands_once(heap: Seq<usize>, len: nat, i: int)
    requires places(heap, len), 0 < i < heap.len(),
    ensures heap[i] != heap[0],
{
    broadcast use vstd::multiset::group_multiset_properties;
    a_place_is_a_row(heap, len, 0);
    let rest = heap.remove(0);
    heap.to_multiset_ensures();
    rest.to_multiset_ensures();
    assert(rest[i - 1] == heap[i]);
    assert(rest.contains(heap[i]));
    assert(rest.to_multiset().count(heap[i]) > 0);
    assert(rest.to_multiset() =~= heap.to_multiset().remove(heap[0]));
    assert(rest.to_multiset().count(heap[0]) == 0);
}

/// Every row may stand before the one at the root.
proof fn the_root_is_the_latest<T>(rows: Seq<T>, heap: Seq<usize>, before: Before<T>)
    requires
        ranks(before), rows.len() > 0, heap.len() == rows.len(), rows.len() <= usize::MAX,
        places(heap, rows.len()), ordered_from(by_latest(rows, before), heap, 0),
    ensures heap[0] < rows.len(), forall|i: int| 0 <= i < rows.len() ==> before(#[trigger] rows[i], rows[heap[0] as int]),
{
    let order = by_latest(rows, before);
    the_places_have_an_order(rows, before);
    a_place_is_a_row(heap, rows.len(), 0);
    root_is_least(order, heap);
    heap.to_multiset_ensures();
    assert forall|i: int| 0 <= i < rows.len() implies before(#[trigger] rows[i], rows[heap[0] as int]) by {
        let place = i as usize;
        assert(heap.to_multiset().count(place) > 0);
        assert(heap.contains(place));
        let at = choose|at: int| 0 <= at < heap.len() && heap[at] == place;
        assert(no_later(order, heap[0], heap[at]));
    }
}

/// A row that comes while there is room.
proof fn a_row_joins<T>(before: Before<T>, held: Seq<T>, room: nat, seen: Multiset<T>, item: T)
    requires firsts(before, held, room, seen), held.len() < room,
    ensures firsts(before, held.push(item), room, seen.insert(item)),
{
    broadcast use vstd::multiset::group_multiset_properties;
    held.to_multiset_ensures();
    let gone = Multiset::<T>::empty();
    assert(parted(before, held, gone, seen));
    assert(held.push(item).to_multiset().add(gone) =~= seen.insert(item));
    assert(parted(before, held.push(item), gone, seen.insert(item)));
}

/// A row that stands no earlier than the held ones, which fill the room.
proof fn a_row_is_refused<T>(before: Before<T>, held: Seq<T>, room: nat, seen: Multiset<T>, item: T)
    requires
        firsts(before, held, room, seen), held.len() == room,
        forall|i: int| 0 <= i < held.len() ==> before(#[trigger] held[i], item),
    ensures firsts(before, held, room, seen.insert(item)),
{
    broadcast use vstd::multiset::group_multiset_properties;
    let gone = choose|gone: Multiset<T>| #[trigger] parted(before, held, gone, seen);
    let now = gone.insert(item);
    assert(held.to_multiset().add(now) =~= seen.insert(item));
    assert forall|i: int, other: T| 0 <= i < held.len() && #[trigger] now.count(other) > 0
        implies before(#[trigger] held[i], other) by {
        if other != item { assert(gone.count(other) > 0); }
    }
    assert(parted(before, held, now, seen.insert(item)));
}

/// A row that takes the place of the latest one.
proof fn a_row_replaces<T>(before: Before<T>, held: Seq<T>, room: nat, seen: Multiset<T>, item: T, at: int)
    requires
        ranks(before), firsts(before, held, room, seen), held.len() == room, 0 <= at < held.len(),
        before(item, held[at]),
        forall|i: int| 0 <= i < held.len() ==> before(#[trigger] held[i], held[at]),
    ensures firsts(before, held.update(at, item), room, seen.insert(item)),
{
    broadcast use vstd::multiset::group_multiset_properties;
    let gone = choose|gone: Multiset<T>| #[trigger] parted(before, held, gone, seen);
    let latest = held[at];
    let (after, now) = (held.update(at, item), gone.insert(latest));
    held.to_multiset_ensures();
    after.to_multiset_ensures();
    assert(after.remove(at) =~= held.remove(at));
    assert(after[at] == item);
    assert(held.contains(latest) && after.contains(item));
    assert(held.to_multiset().count(latest) > 0 && after.to_multiset().count(item) > 0);
    let rest = held.remove(at).to_multiset();
    assert(rest =~= held.to_multiset().remove(latest));
    assert(rest =~= after.to_multiset().remove(item));
    assert forall|x: T| #[trigger] after.to_multiset().add(now).count(x) == seen.insert(item).count(x) by {
        assert(held.to_multiset().add(gone).count(x) == seen.count(x));
        assert(rest.count(x) == held.to_multiset().remove(latest).count(x));
        assert(rest.count(x) == after.to_multiset().remove(item).count(x));
    }
    assert(after.to_multiset().add(now) =~= seen.insert(item));
    assert forall|i: int, other: T| 0 <= i < after.len() && #[trigger] now.count(other) > 0
        implies before(#[trigger] after[i], other) by {
        assert(before(held[i], latest));
        if other != latest {
            assert(gone.count(other) > 0);
            assert(before(held[at], other));
            assert(before(held[i], other));
            if i == at { follows(before, item, latest, other); }
        }
    }
    assert(parted(before, after, now, seen.insert(item)));
}
}

/// Holds no row yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(before): Ghost<Before<T>>
    requires 0 < room,
    ensures out.sound(before), out.holds_up_to() == room, firsts(before, out.held(), room as nat, Multiset::empty()),
))]
pub(super) fn no_rows<T>(room: usize) -> FirstRows<T> {
    let out = FirstRows { rows: Vec::new(), heap: Vec::new(), room };
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use vstd::multiset::group_multiset_properties;
        let gone = Multiset::<T>::empty();
        out.rows@.to_multiset_ensures();
        out.heap@.to_multiset_ensures();
        assert(out.rows@.to_multiset() =~= gone) by { assert(out.rows@ =~= Seq::empty()); }
        assert(out.heap@.to_multiset() =~= Multiset::empty()) by { assert(out.heap@ =~= Seq::empty()); }
        assert(out.rows@.to_multiset().add(gone) =~= gone);
        assert(parted(before, out.rows@, gone, gone));
    }
    out
}

/// Offers `item`. Whatever rows were offered before, the first of them and `item` are held.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total_later(later), ranks(before_of(later)), old(first).sound(before_of(later)),
    ensures
        final(first).sound(before_of(later)),
        final(first).holds_up_to() == old(first).holds_up_to(),
        forall|seen: Multiset<T>| #[trigger] firsts(before_of(later), old(first).held(), old(first).holds_up_to(), seen) ==>
            firsts(before_of(later), final(first).held(), old(first).holds_up_to(), seen.insert(item)),
        match out {
            Offered::Held => final(first).held() == old(first).held().push(item),
            Offered::Replaced(gone) => old(first).held().contains(gone),
            Offered::Refused(gone) => gone == item && final(first).held() == old(first).held(),
        },
))]
pub(super) fn offer<T, P: Fn(&T, &T) -> bool + Copy>(first: &mut FirstRows<T>, item: T, later: P) -> Offered<T> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost before = before_of(later);
        let ghost held = first.rows@;
        let ghost heap = first.heap@;
        let ghost room = first.room as nat;
        let ghost offered = item;
    }
    #[cfg(verus_keep_ghost)]
    proof! { total_later_tells(later); }
    if first.rows.len() < first.room {
        first.heap.push(first.rows.len());
        first.rows.push(item);
        #[cfg(verus_keep_ghost)]
        proof! {
            broadcast use vstd::multiset::group_multiset_properties;
            heap.to_multiset_ensures();
            assert(first.heap@ =~= heap.push(held.len() as usize));
            assert(places(first.heap@, first.rows@.len()));
            assert forall|seen: Multiset<T>| #[trigger] firsts(before, held, room, seen) implies
                firsts(before, first.rows@, room, seen.insert(offered)) by {
                a_row_joins(before, held, room, seen, offered);
            }
        }
        if first.rows.len() == first.room {
            #[cfg(verus_keep_ghost)]
            proof_with! { Ghost(before) }
            arranged(first, later);
        }
        return Offered::Held;
    }
    let latest = first.heap[0];
    #[cfg(verus_keep_ghost)]
    proof! { the_root_is_the_latest(held, heap, before); }
    if !later(&first.rows[latest], &item) {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|seen: Multiset<T>| #[trigger] firsts(before, held, room, seen) implies
                firsts(before, held, room, seen.insert(offered)) by {
                assert forall|i: int| 0 <= i < held.len() implies before(#[trigger] held[i], offered) by {
                    follows(before, held[i], held[latest as int], offered);
                }
                a_row_is_refused(before, held, room, seen, offered);
            }
        }
        return Offered::Refused(item);
    }
    #[cfg(verus_keep_ghost)]
    proof! { compares(before, held[latest as int], offered); }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(before) }
    let gone = replace_latest(first, item, later);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|seen: Multiset<T>| #[trigger] firsts(before, held, room, seen) implies
            firsts(before, held.update(latest as int, offered), room, seen.insert(offered)) by {
            a_row_replaces(before, held, room, seen, offered, latest as int);
        }
    }
    Offered::Replaced(gone)
}

/// Holds all of `rows` and has no more room. A merge holds the heads of its runs so, in the order turned round.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(before): Ghost<Before<T>>
    requires ranks(before), tells_later(later, before), 0 < rows@.len(),
    ensures out.sound(before), out.is_full(), out.held() == rows@,
))]
pub(crate) fn every_row<T, P: Fn(&T, &T) -> bool + Copy>(rows: Vec<T>, later: P) -> FirstRows<T> {
    let room = rows.len();
    let mut heap: Vec<usize> = Vec::with_capacity(room);
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use vstd::multiset::group_multiset_properties;
        heap@.to_multiset_ensures();
        assert(heap@.to_multiset() =~= Multiset::empty()) by { assert(heap@ =~= Seq::empty()); }
        assert(places(heap@, 0));
    }
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant next <= room, heap@.len() == next, places(heap@, next as nat),
        decreases room - next,
    ))]
    while next < room {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost was = heap@; }
        heap.push(next);
        #[cfg(verus_keep_ghost)]
        proof! {
            broadcast use vstd::multiset::group_multiset_properties;
            was.to_multiset_ensures();
            assert(heap@ =~= was.push(next));
            assert(places(heap@, next as nat + 1));
        }
        next += 1;
    }
    let mut first = FirstRows { rows, heap, room };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(before) }
    arranged(&mut first, later);
    first
}

/// The last of the held rows and its place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(before): Ghost<Before<T>>
    requires ranks(before), first.sound(before), first.is_full(),
    ensures
        0 <= first.latest_at() < first.held().len(),
        out.0 == first.latest_at(),
        *out.1 == first.held()[first.latest_at()],
        forall|i: int| 0 <= i < first.held().len() ==> before(#[trigger] first.held()[i], *out.1),
))]
pub(crate) fn latest_row<T>(first: &FirstRows<T>) -> (usize, &T) {
    let latest = first.heap[0];
    #[cfg(verus_keep_ghost)]
    proof! { the_root_is_the_latest(first.rows@, first.heap@, before); }
    (latest, &first.rows[latest])
}

/// Puts `item` in the place of the last row, wherever it stands in the order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(before): Ghost<Before<T>>
    requires ranks(before), tells_later(later, before), old(first).sound(before), old(first).is_full(),
    ensures
        final(first).sound(before),
        final(first).is_full(),
        final(first).holds_up_to() == old(first).holds_up_to(),
        0 <= old(first).latest_at() < old(first).held().len(),
        final(first).held() == old(first).held().update(old(first).latest_at(), item),
        out == old(first).held()[old(first).latest_at()],
))]
pub(crate) fn replace_latest<T, P: Fn(&T, &T) -> bool + Copy>(first: &mut FirstRows<T>, item: T, later: P) -> T {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost held = first.rows@;
        let ghost heap = first.heap@;
        let ghost offered = item;
    }
    let latest = first.heap[0];
    #[cfg(verus_keep_ghost)]
    proof! { the_root_is_the_latest(held, heap, before); }
    first.rows.push(item);
    let gone = first.rows.swap_remove(latest);
    #[cfg(verus_keep_ghost)]
    proof! {
        let now = held.update(latest as int, offered);
        assert(first.rows@ =~= now);
        assert(gone == held[latest as int]);
        let (old_order, order) = (by_latest(held, before), by_latest(now, before));
        assert forall|child: int| 0 < child < heap.len() && 1 <= parent(child)
            implies no_later(order, heap[parent(child)], #[trigger] heap[child]) by {
            the_root_stands_once(heap, held.len(), child);
            the_root_stands_once(heap, held.len(), parent(child));
            a_place_is_a_row(heap, held.len(), child);
            a_place_is_a_row(heap, held.len(), parent(child));
            assert(no_later(old_order, heap[parent(child)], heap[child]));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(before) }
    settled(first, later);
    gone
}

/// Orders the places once the last room is taken.
#[cfg_attr(verus_keep_ghost, verus_spec(
    with Ghost(before): Ghost<Before<T>>
    requires
        ranks(before), tells_later(later, before), old(first).rows@.len() == old(first).room, 0 < old(first).room,
        old(first).heap@.len() == old(first).rows@.len(), places(old(first).heap@, old(first).rows@.len()),
    ensures final(first).sound(before), final(first).rows@ == old(first).rows@, final(first).room == old(first).room,
))]
fn arranged<T, P: Fn(&T, &T) -> bool + Copy>(first: &mut FirstRows<T>, later: P) {
    let rows = &first.rows;
    let row_at = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => requires place < rows@.len(), ensures *out == rows@[place as int]))]
        |place: usize| -> &T { &rows[place] }
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        the_places_have_an_order(rows@, before);
        assert forall|i: int| 0 <= i < first.heap@.len() implies (#[trigger] first.heap@[i]) < rows@.len() by {
            a_place_is_a_row(first.heap@, rows@.len(), i);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(by_latest(rows@, before)) }
    heap::arrange(&mut first.heap, row_at, later);
}

/// Lets a new row at the root sink to its place.
#[cfg_attr(verus_keep_ghost, verus_spec(
    with Ghost(before): Ghost<Before<T>>
    requires
        ranks(before), tells_later(later, before), old(first).rows@.len() == old(first).room, 0 < old(first).room,
        old(first).heap@.len() == old(first).rows@.len(), places(old(first).heap@, old(first).rows@.len()),
        ordered_from(by_latest(old(first).rows@, before), old(first).heap@, 1),
    ensures final(first).sound(before), final(first).rows@ == old(first).rows@, final(first).room == old(first).room,
))]
fn settled<T, P: Fn(&T, &T) -> bool + Copy>(first: &mut FirstRows<T>, later: P) {
    let rows = &first.rows;
    let row_at = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => requires place < rows@.len(), ensures *out == rows@[place as int]))]
        |place: usize| -> &T { &rows[place] }
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        the_places_have_an_order(rows@, before);
        assert forall|i: int| 0 <= i < first.heap@.len() implies (#[trigger] first.heap@[i]) < rows@.len() by {
            a_place_is_a_row(first.heap@, rows@.len(), i);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(by_latest(rows@, before)) }
    heap::sift(&mut first.heap, 0, row_at, later);
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> FirstRows<T> {
    /// The held rows, in no order.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.held()))]
    pub(super) fn into_rows(self) -> Vec<T> { self.rows }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_held_rows_are_the_first_of_all_that_were_offered() {
        let rows: Vec<String> = [5, 1, 4, 1, 5, 9, 2, 6, 5, 3, 5, 0, 9, 1].iter().map(ToString::to_string).collect();
        for room in 1..=rows.len() + 1 {
            let (mut first, mut gone) = (no_rows(room), Vec::new());
            for row in &rows {
                match offer(&mut first, row.clone(), |a: &String, b: &String| a > b) {
                    Offered::Held => {}
                    Offered::Replaced(row) | Offered::Refused(row) => gone.push(row),
                }
            }
            let mut held = first.into_rows();
            held.sort();
            let mut expected = rows.clone();
            expected.sort();
            assert_eq!(held, expected[..room.min(rows.len())]);
            assert_eq!(held.len() + gone.len(), rows.len());
        }
    }
}
