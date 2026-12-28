#![allow(unexpected_cfgs)]

//! The keys that a walk over primary keys has found and not given out. The Verus area is `primary_walk`.
//!
//! They stand in one list, whose last key is the next that the walk meets ([`rtdb_storage_encoding::near_list`]). It holds at most the
//! keys that the pages read so far named and the walk could not settle, each once, which the read's memory pays for, and
//! after a spent window twice `SPENT_WINDOW_KEYS`. The keys of a page and the live keys of a turn join together. So a page costs
//! at most one move over the list, beside its own decoding, and a turn moves only the keys before the last live one that it
//! took, which are settled and so no more than its room, or tie with one.

use rtdb_format::key_bound::{precedes, settles};
use rtdb_storage_encoding::near_list;
use rtdb_value::lex_native;
use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use rtdb_format::key_bound::trails;
#[cfg(verus_keep_ghost)]
use {rtdb_storage_encoding::near_list::{come_from, held, is_near, orders, Ahead}, rtdb_scalar::lex};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The handle of a key and the identity that it names.
pub type Named = (Vec<u8>, [u8; 16]);

/// The least and greatest payload on a page.
pub type Ends<'a> = (&'a [u8], &'a [u8]);

#[cfg(verus_keep_ghost)]
verus! {

/// A walk in the direction of `reverse` meets `a` before `b`.
pub open spec fn comes(reverse: bool, a: Seq<u8>, b: Seq<u8>) -> bool { if reverse { lex::before(b, a) } else { lex::before(a, b) } }

/// The order of a walk: by key, then by identity.
pub open spec fn ahead(reverse: bool) -> Ahead<Named> {
    |a: Named, b: Named| comes(reverse, a.0@, b.0@) || (a.0@ == b.0@ && comes(reverse, a.1@, b.1@))
}

/// A handle without the tag of its type.
pub open spec fn body_of(handle: Seq<u8>) -> Seq<u8> { if handle.len() > 0 { handle.subrange(1, handle.len() as int) } else { handle } }

/// No unread page and no live key can hold `handle` or a key before it, and it comes before the first key given up.
/// `following` is the first unread page, `Some(None)` where its bounds order nothing.
pub open spec fn is_settled(
    reverse: bool, handle: Seq<u8>, following: Option<Option<Ends<'_>>>, live: Option<&[u8]>, end: Option<&[u8]>,
) -> bool {
    &&& following matches Some(page) ==> (page matches Some(ends) && trails(reverse, body_of(handle), (ends.0@, ends.1@)))
    &&& live matches Some(at) ==> comes(reverse, body_of(handle), at@)
    &&& end matches Some(end) ==> comes(reverse, handle, end@)
}

pub proof fn comes_before_what_does_not(reverse: bool, a: Seq<u8>, b: Seq<u8>, c: Seq<u8>)
    requires comes(reverse, a, b), !comes(reverse, c, b),
    ensures comes(reverse, a, c),
{
    if reverse { lex::trails(c, b, a); } else { lex::leads(a, b, c); }
}

/// The list names the row `iid`.
pub open spec fn waits(items: Seq<Named>, iid: [u8; 16]) -> bool { exists|i: int| 0 <= i < items.len() && (#[trigger] items[i]).1 == iid }

/// What [`Waiting::join`] says of the keys, said of the rows: all wait that waited or came, and no other.
pub proof fn the_rows_of_a_join(reverse: bool, before: Seq<Named>, incoming: Seq<Named>, after: Seq<Named>)
    requires
        come_from(after, before, incoming),
        forall|key: Named| #[trigger] held(before, ahead(reverse), key) ==> held(after, ahead(reverse), key),
        forall|key: Named| #[trigger] held(incoming, ahead(reverse), key) ==> held(after, ahead(reverse), key),
    ensures forall|iid: [u8; 16]| #[trigger] waits(after, iid) <==> waits(before, iid) || waits(incoming, iid),
{
    a_walk_orders_its_keys(reverse);
    assert forall|iid: [u8; 16]| #[trigger] waits(after, iid) <==> waits(before, iid) || waits(incoming, iid) by {
        if waits(after, iid) {
            let k = choose|k: int| 0 <= k < after.len() && (#[trigger] after[k]).1 == iid;
            let from = if before.contains(after[k]) { before } else { incoming };
            assert(from.contains(after[k]));
            let i = choose|i: int| 0 <= i < from.len() && from[i] == after[k];
            assert(from[i].1 == iid);
        }
        if waits(before, iid) || waits(incoming, iid) {
            let from = if waits(before, iid) { before } else { incoming };
            let i = choose|i: int| 0 <= i < from.len() && (#[trigger] from[i]).1 == iid;
            near_list::an_item_is_held(from, ahead(reverse), i);
            assert(held(after, ahead(reverse), from[i]));
            let k = choose|k: int| 0 <= k < after.len() && near_list::tie(ahead(reverse), #[trigger] after[k], from[i]);
            assert(!near_list::leads(ahead(reverse), after[k], from[i]) && !near_list::leads(ahead(reverse), from[i], after[k]));
            lex::order(after[k].0@, from[i].0@);
            lex::order(after[k].1@, from[i].1@);
            assert(after[k].1 =~= from[i].1);
        }
    }
}

pub proof fn a_walk_orders_its_keys(reverse: bool)
    ensures orders(ahead(reverse)),
{
    let order = ahead(reverse);
    assert forall|a: Named, b: Named| #[trigger] near_list::leads(order, a, b) implies !near_list::leads(order, b, a) by {
        lex::order(a.0@, b.0@);
        lex::order(a.1@, b.1@);
    }
    assert forall|a: Named, b: Named, c: Named| #[trigger] near_list::leads(order, a, b) && !#[trigger] near_list::leads(order, c, b)
        implies near_list::leads(order, a, c) by {
        lex::order(c.0@, b.0@);
        if comes(reverse, a.0@, b.0@) {
            comes_before_what_does_not(reverse, a.0@, b.0@, c.0@);
        } else if c.0@ == b.0@ {
            comes_before_what_does_not(reverse, a.1@, b.1@, c.1@);
        }
    }
}

}

/// Whether the walk meets `left` before `right`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == near_list::leads(ahead(reverse), *left, *right)))]
fn is_ahead(reverse: bool, left: &Named, right: &Named) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { lex::order(left.0@, right.0@); }
    let keys = lex_native::compare(left.0.as_slice(), right.0.as_slice());
    match keys {
        Ordering::Equal => precedes(reverse, left.1.as_slice(), right.1.as_slice()),
        _ => precedes(reverse, left.0.as_slice(), right.0.as_slice()),
    }
}

/// Whether the walk can give `handle` out, or start another after it. The two bounds hold payloads, `end` a handle.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == is_settled(reverse, handle@, following, live, end)))]
pub fn may_give(
    reverse: bool, handle: &[u8], following: Option<Option<Ends<'_>>>, live: Option<&[u8]>, end: Option<&[u8]>,
) -> bool {
    let body = if !handle.is_empty() { &handle[1..handle.len()] } else { handle };
    if !settles(reverse, body, following, live) { return false; }
    match end {
        None => true,
        Some(end) => precedes(reverse, handle, end),
    }
}

/// The live run whose next key the walk meets first, the earlier of two with one key. `None` where every run is drained.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        None => forall|i: int| 0 <= i < heads@.len() ==> (#[trigger] heads@[i]) is None,
        Some(run) => run < heads@.len() && heads@[run as int] is Some
            && forall|i: int| 0 <= i < heads@.len() ==>
                ((#[trigger] heads@[i]) matches Some(head) ==> !comes(reverse, head.0@, (heads@[run as int]->Some_0).0@)),
    },
))]
pub fn first_head<I>(reverse: bool, heads: &[Option<(&[u8], I)>]) -> Option<usize> {
    let mut first: Option<usize> = None;
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= heads@.len(),
            match first {
                None => forall|i: int| 0 <= i < at ==> (#[trigger] heads@[i]) is None,
                Some(run) => run < at && heads@[run as int] is Some
                    && forall|i: int| 0 <= i < at ==>
                        ((#[trigger] heads@[i]) matches Some(head) ==> !comes(reverse, head.0@, (heads@[run as int]->Some_0).0@)),
            },
        decreases heads@.len() - at,
    ))]
    while at < heads.len() {
        if let Some(head) = &heads[at] {
            let sooner = match first {
                None => true,
                Some(run) => match &heads[run] {
                    Some(least) => precedes(reverse, head.0, least.0),
                    None => true,
                },
            };
            #[cfg(verus_keep_ghost)]
            proof! {
                lex::order(head.0@, head.0@);
                if sooner {
                    if let Some(run) = first {
                        let least = heads@[run as int]->Some_0;
                        assert forall|i: int| 0 <= i < at implies
                            ((#[trigger] heads@[i]) matches Some(other) ==> !comes(reverse, other.0@, head.0@)) by {
                            if let Some(other) = heads@[i] {
                                if comes(reverse, other.0@, head.0@) {
                                    lex::order(least.0@, head.0@);
                                    comes_before_what_does_not(reverse, other.0@, head.0@, least.0@);
                                }
                            }
                        }
                    }
                }
            }
            if sooner { first = Some(at); }
        }
        at += 1;
    }
    first
}

/// The keys that wait.
pub struct Waiting { reverse: bool, items: Vec<Named> }

#[cfg(verus_keep_ghost)]
verus! {

impl Waiting {
    pub closed spec fn reverse(self) -> bool { self.reverse }
    /// The keys, the next one last.
    pub closed spec fn items(self) -> Seq<Named> { self.items@ }
    /// Each key once, in the order of the walk.
    pub open spec fn stands(self) -> bool { is_near(self.items(), ahead(self.reverse())) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Waiting {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.stands(), out.reverse() == reverse, out.items().len() == 0))]
    pub fn new(reverse: bool) -> Self { Self { reverse, items: Vec::new() } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.items().len()))]
    pub fn len(&self) -> usize { self.items.len() }

    /// Adds `incoming`, which can be in any order. One that waits already is dropped.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).stands(),
        ensures
            final(self).stands(), final(self).reverse() == old(self).reverse(),
            come_from(final(self).items(), old(self).items(), incoming@),
            forall|key: Named| #[trigger] held(old(self).items(), ahead(old(self).reverse()), key)
                ==> held(final(self).items(), ahead(old(self).reverse()), key),
            forall|key: Named| #[trigger] held(incoming@, ahead(old(self).reverse()), key)
                ==> held(final(self).items(), ahead(old(self).reverse()), key),
    ))]
    pub fn join(&mut self, incoming: Vec<Named>) {
        let reverse = self.reverse;
        #[cfg(verus_keep_ghost)]
        proof! { a_walk_orders_its_keys(reverse); }
        let test = {
            #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == near_list::leads(ahead(reverse), *left, *right)))]
            |left: &Named, right: &Named| -> bool { is_ahead(reverse, left, right) }
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost given = incoming@; }
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(ahead(reverse)) }
        let more = near_list::arrange(incoming, test);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = self.items@;
            let ghost sorted = more@;
        }
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(ahead(reverse)) }
        near_list::join(&mut self.items, more, test);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < self.items@.len() implies
                before.contains(#[trigger] self.items@[i]) || given.contains(self.items@[i]) by {
                if !before.contains(self.items@[i]) {
                    let k = choose|k: int| 0 <= k < sorted.len() && sorted[k] == self.items@[i];
                    assert(given.contains(sorted[k]));
                }
            }
        }
    }

    /// How many keys from the next one on are settled, `room` of them at most.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <= room, out <= self.items().len(),
        forall|k: int| self.items().len() - out <= k < self.items().len()
            ==> is_settled(self.reverse(), (#[trigger] self.items()[k]).0@, following, live, end),
        out < room && out < self.items().len()
            ==> !is_settled(self.reverse(), self.items()[self.items().len() - 1 - out].0@, following, live, end),
    ))]
    pub fn settled(
        &self, room: usize, following: Option<Option<Ends<'_>>>, live: Option<&[u8]>, end: Option<&[u8]>,
    ) -> usize {
        let mut count = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                count <= room, count <= self.items@.len(),
                forall|k: int| self.items@.len() - count <= k < self.items@.len()
                    ==> is_settled(self.reverse, (#[trigger] self.items@[k]).0@, following, live, end),
            decreases room - count,
        ))]
        while count < room && count < self.items.len() {
            let next = &self.items[self.items.len() - 1 - count];
            if !may_give(self.reverse, next.0.as_slice(), following, live, end) { return count; }
            count += 1;
        }
        count
    }

    /// Takes the next `count` keys, in the walk's order.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).stands(),
        ensures
            final(self).stands(), final(self).reverse() == old(self).reverse(),
            out@.len() == if count < old(self).items().len() { count as int } else { old(self).items().len() as int },
            final(self).items() == old(self).items().take(old(self).items().len() - out@.len()),
            forall|k: int| 0 <= k < out@.len() ==> #[trigger] out@[k] == old(self).items()[old(self).items().len() - 1 - k],
            forall|j: int, k: int| 0 <= j < k < out@.len()
                ==> near_list::leads(ahead(old(self).reverse()), #[trigger] out@[j], #[trigger] out@[k]),
            forall|k: int, i: int| 0 <= k < out@.len() && 0 <= i < final(self).items().len()
                ==> near_list::leads(ahead(old(self).reverse()), #[trigger] out@[k], #[trigger] final(self).items()[i]),
    ))]
    pub fn take(&mut self, count: usize) -> Vec<Named> { near_list::take(&mut self.items, count) }

    /// Gives up the keys after the next `keep`. The first of them stands last.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).stands(),
        ensures
            final(self).stands(), final(self).reverse() == old(self).reverse(),
            old(self).items() =~= out@ + final(self).items(),
            final(self).items().len() == if keep < old(self).items().len() { keep as int } else { old(self).items().len() as int },
            forall|k: int, i: int| 0 <= k < final(self).items().len() && 0 <= i < out@.len()
                ==> near_list::leads(ahead(old(self).reverse()), #[trigger] final(self).items()[k], #[trigger] out@[i]),
            forall|i: int| 0 <= i < out@.len() - 1
                ==> near_list::leads(ahead(old(self).reverse()), out@.last(), #[trigger] out@[i]),
    ))]
    pub fn give_up(&mut self, keep: usize) -> Vec<Named> { near_list::cut_to(&mut self.items, keep) }
}
