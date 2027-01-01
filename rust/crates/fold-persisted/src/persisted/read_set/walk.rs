//! One range of a seek: its live keys, its pages and the keys that wait, and the moves between them. The Verus area is
//! `primary_walk`.
//!
//! For each [`Stored`] consistent with the pages and live keys, the walk starts with every stored row available.
//! For every sequence of moves, each stored row is given out once, in the order of the walk, and
//! a walk that stops has left out no row up to the last one it gave (`RangeWalk::a_stop_leaves_nothing_out`).

#![allow(unexpected_cfgs)]

use crate::header_range::typed_key;
use super::{live_runs::{Charged, LiveKey, LiveRuns}, nomination::{NominationPage, arranged}, waiting::{Ends, Named, Waiting, may_give}};
use rtdb_format::key_bound::{WalkStep, precedes, walk_step};
use rtdb_value::lex_native;
use std::{cmp::Ordering, collections::BTreeSet};

#[cfg(verus_keep_ghost)]
use super::{live_runs::{is_less, is_run}, nomination::{bound_of, in_turn, is_listed, sooner}};
#[cfg(verus_keep_ghost)]
use super::waiting::{ahead, body_of, comes, comes_before_what_does_not, is_settled, the_rows_of_a_join, waits};
#[cfg(verus_keep_ghost)]
use rtdb_format::key_bound::{cut, cuts_order, encloses, tagged, trailing_page_holds_later_keys, trails};
#[cfg(verus_keep_ghost)]
use {rtdb_storage_encoding::near_list, rtdb_scalar::{byte_order_keys::arrays_are_ordered, lex}};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::{btree::*, iter::IteratorSpec}};

/// The keys that a walk gave up.
pub struct Shed {
    pub keys: usize,
    pub bytes: usize,
}

/// What a walk needs from its reader next.
pub enum Turn {
    /// The keys of the first unread page, through [`RangeWalk::read_page`]. `again` where a page of the same one row was
    /// read before: it names no other key, so a window is not charged for it.
    Page { trie: usize, page: usize, again: bool },
    /// The histories of these keys, in the walk's direction. No key left in the walk comes before one of them.
    Keys(Vec<Named>),
    /// Nothing: every key of the range was given out.
    Drained,
}

/// The keys one range of a seek has still to give out, from the live runs and the persisted pages.
pub struct RangeWalk<'k, L> {
    reverse: bool,
    /// The type byte of a binary id, which the live keys leave out.
    tag: u8,
    live: LiveRuns<'k, L>,
    pages: Vec<NominationPage>,
    /// How many of `pages` were read.
    read: usize,
    waiting: Waiting,
    /// The rows given out. A row that damaged pages name under two keys is still given out once.
    resolved: BTreeSet<[u8; 16]>,
    /// Rows of `waiting` and `resolved`.
    named: BTreeSet<[u8; 16]>,
    /// The one row of the last such page read. The pages of one row stand together, since they have the same key bounds.
    last_row: Option<[u8; 16]>,
    /// The nearest key that was given up. The walk gives out no key from there on, and its range is not exhausted.
    end: Option<Vec<u8>>,
    /// The furthest key passed over that no key left in the walk comes before.
    passed: Option<Vec<u8>>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What the walk is told of the store. A row is known by its identity.
pub ghost struct Stored {
    /// The rows of the range that a source of the walk has to name. A put that a delete on its own page took is none.
    pub stored: spec_fn([u8; 16]) -> bool,
    /// Page `page` of file `trie` has to name the row, unless it was given out.
    pub on: spec_fn(usize, usize, [u8; 16]) -> bool,
    /// The key of a row, with the tag of its type. Of an identity that no row has it says nothing.
    pub key: spec_fn([u8; 16]) -> Seq<u8>,
    /// The one tag of all keys of the range, where they have one.
    pub tag: Option<u8>,
}

impl Stored {
    /// No two rows have one key.
    pub open spec fn sound(self) -> bool {
        &&& forall|a: [u8; 16], b: [u8; 16]| #[trigger] (self.key)(a) == #[trigger] (self.key)(b) ==> a == b
        &&& self.tag matches Some(tag) ==> forall|a: [u8; 16]| (#[trigger] (self.key)(a)).len() > 0 && (self.key)(a)[0] == tag
    }
}

pub closed spec fn page_holds(t: Stored, page: NominationPage, iid: [u8; 16]) -> bool { (t.on)(page.trie, page.page, iid) }

/// The bounds and the one row of a page say the truth. Bounds are kept only where all keys of the range have one tag.
pub closed spec fn page_is_true(t: Stored, page: NominationPage) -> bool {
    &&& page.keys is Some ==> t.tag is Some
    &&& forall|iid: [u8; 16]| #[trigger] page_holds(t, page, iid) ==> {
        &&& page.keys matches Some(ends) ==> encloses((ends.0@, ends.1@), body_of((t.key)(iid)))
        &&& page.row matches Some(row) ==> iid == row
    }
}

/// A live key is that of the row it names.
pub closed spec fn live_is_true(t: Stored, tag: u8, key: LiveKey<'_>) -> bool {
    t.tag == Some(tag) && (t.key)(key.1) == tagged(tag, key.0@)
}

/// Each listed key is that of the row beside it.
pub open spec fn keyed(t: Stored, rows: Seq<Named>) -> bool {
    forall|i: int| 0 <= i < rows.len() ==> (t.key)((#[trigger] rows[i]).1) == rows[i].0@
}

pub closed spec fn pages_hold(t: Stored, pages: Seq<NominationPage>, from: int, iid: [u8; 16]) -> bool {
    exists|p: int| from <= p < pages.len() && #[trigger] page_holds(t, pages[p], iid)
}

#[verifier::prophetic]
pub closed spec fn runs_hold<'k, L: Iterator<Item = LiveKey<'k>>>(live: LiveRuns<'k, L>, iid: [u8; 16]) -> bool {
    exists|run: int, i: int| 0 <= run < live.count() && 0 <= i < live.left(run).len() && (#[trigger] live.left(run)[i]).1 == iid
}

/// The initial sources agree with the store and cover every row of the range.
#[verifier::prophetic]
pub closed spec fn sources_cover<'k, L: Iterator<Item = LiveKey<'k>>>(
    t: Stored, tag: u8, live: Seq<L>, found: Seq<Named>, pages: Seq<NominationPage>,
) -> bool {
    &&& t.sound()
    &&& keyed(t, found)
    &&& forall|run: int, i: int| 0 <= run < live.len() && 0 <= i < IteratorSpec::remaining(&live[run]).len()
        ==> live_is_true(t, tag, #[trigger] IteratorSpec::remaining(&live[run])[i])
    &&& forall|p: int| 0 <= p < pages.len() ==> page_is_true(t, #[trigger] pages[p])
    &&& forall|iid: [u8; 16]| #[trigger] (t.stored)(iid) ==> {
        ||| pages_hold(t, pages, 0, iid)
        ||| waits(found, iid)
        ||| exists|run: int, i: int| 0 <= run < live.len() && 0 <= i < IteratorSpec::remaining(&live[run]).len()
            && (#[trigger] IteratorSpec::remaining(&live[run])[i]).1 == iid
    }
}

/// The bounds of the first unread page, if there is one.
pub closed spec fn is_following(pages: Seq<NominationPage>, read: int, following: Option<Option<Ends<'_>>>) -> bool {
    match following {
        None => read >= pages.len(),
        Some(ends) => read < pages.len() && match (ends, pages[read].keys) {
            (None, None) => true,
            (Some(ends), Some(keys)) => ends.0@ == keys.0@ && ends.1@ == keys.1@,
            _ => false,
        },
    }
}

/// `key` has the tag of the range.
pub open spec fn is_typed(t: Stored, key: Seq<u8>) -> bool { t.tag matches Some(tag) ==> key.len() > 0 && key[0] == tag }

pub open spec fn is_end(end: Option<Vec<u8>>, out: Option<&[u8]>) -> bool {
    match (end, out) { (None, None) => true, (Some(end), Some(out)) => end@ == out@, _ => false }
}

/// `out` are the rows that a walk gave between `before` and `after`: each for the first time and with its key, in the order
/// of the walk, and after all that it gave before.
pub open spec fn gave(t: Stored, reverse: bool, before: Set<[u8; 16]>, after: Set<[u8; 16]>, out: Seq<Named>) -> bool {
    &&& keyed(t, out)
    &&& forall|k: int| 0 <= k < out.len() ==> !before.contains((#[trigger] out[k]).1)
    &&& forall|j: int, k: int| 0 <= j < k < out.len() ==> comes(reverse, (#[trigger] out[j]).0@, (#[trigger] out[k]).0@)
    &&& forall|a: [u8; 16], k: int| #[trigger] before.contains(a) && 0 <= k < out.len()
        ==> comes(reverse, (t.key)(a), (#[trigger] out[k]).0@)
    &&& forall|iid: [u8; 16]| #[trigger] after.contains(iid) <==> before.contains(iid) || waits(out, iid)
}

/// `nominee` answers for row `row` of a page with the row `iid` and its key.
#[verifier::prophetic]
pub closed spec fn tells_row<S, E, F: Fn(&mut S, usize, &BTreeSet<[u8; 16]>) -> Result<Option<Named>, E>>(
    nominee: F, given: &BTreeSet<[u8; 16]>, row: usize, iid: [u8; 16],
) -> bool {
    forall|state: &mut S, out: Option<Named>| #[trigger] call_ensures(nominee, (state, row, given), Ok(out))
        ==> (out matches Some(named) && named.1 == iid)
}

/// What `nominee` has to say of `page` and its `rows` rows: only rows that the page holds, each with its key, and each of them
/// at some row of the page, or it was given out.
#[verifier::prophetic]
pub closed spec fn tells_page<S, E, F: Fn(&mut S, usize, &BTreeSet<[u8; 16]>) -> Result<Option<Named>, E>>(
    nominee: F, given: &BTreeSet<[u8; 16]>, rows: usize, t: Stored, page: NominationPage,
) -> bool {
    &&& forall|state: &mut S, row: usize| #[trigger] call_requires(nominee, (state, row, given))
    &&& forall|state: &mut S, row: usize, named: Named| #[trigger] call_ensures(nominee, (state, row, given), Ok(Some(named)))
        ==> page_holds(t, page, named.1) && (t.key)(named.1) == named.0@
    &&& forall|iid: [u8; 16]| #[trigger] page_holds(t, page, iid)
        ==> given@.contains(iid) || exists|row: usize| row < rows && #[trigger] tells_row::<S, E, F>(nominee, given, row, iid)
}

/// The nominees of the first `rows` rows are listed.
#[verifier::prophetic]
pub open spec fn lists_rows<S, E, F: Fn(&mut S, usize, &BTreeSet<[u8; 16]>) -> Result<Option<Named>, E>>(
    nominee: F, given: &BTreeSet<[u8; 16]>, rows: int, found: Seq<Named>,
) -> bool {
    forall|row: usize| 0 <= row < rows ==> #[trigger] row_is_listed::<S, E, F>(nominee, given, row, found)
}

#[verifier::prophetic]
pub open spec fn row_is_listed<S, E, F: Fn(&mut S, usize, &BTreeSet<[u8; 16]>) -> Result<Option<Named>, E>>(
    nominee: F, given: &BTreeSet<[u8; 16]>, row: usize, found: Seq<Named>,
) -> bool {
    exists|state: &mut S, out: Option<Named>| #[trigger] call_ensures(nominee, (state, row, given), Ok(out))
        && (out matches Some(named) ==> waits(found, named.1))
}

/// Each listed key is an answer of `nominee`.
#[verifier::prophetic]
pub closed spec fn are_answers<S, E, F: Fn(&mut S, usize, &BTreeSet<[u8; 16]>) -> Result<Option<Named>, E>>(
    nominee: F, given: &BTreeSet<[u8; 16]>, found: Seq<Named>,
) -> bool {
    forall|k: int| 0 <= k < found.len() ==> #[trigger] is_answer::<S, E, F>(nominee, given, found[k])
}

#[verifier::prophetic]
pub closed spec fn is_answer<S, E, F: Fn(&mut S, usize, &BTreeSet<[u8; 16]>) -> Result<Option<Named>, E>>(
    nominee: F, given: &BTreeSet<[u8; 16]>, named: Named,
) -> bool {
    exists|state: &mut S, row: usize| #[trigger] call_ensures(nominee, (state, row, given), Ok(Some(named)))
}

/// Two keys of one tag stand as their payloads do.
proof fn payloads_order_their_keys(reverse: bool, a: Seq<u8>, b: Seq<u8>)
    requires a.len() > 0, b.len() > 0, a[0] == b[0], comes(reverse, body_of(a), body_of(b)),
    ensures comes(reverse, a, b),
{
    let tag = seq![a[0]];
    assert(tag + body_of(a) =~= a);
    assert(tag + body_of(b) =~= b);
    lex::shifted(tag, body_of(a), body_of(b));
    lex::shifted(tag, body_of(b), body_of(a));
}

/// `a` is no later than `b`, and `b` comes before `c`.
proof fn no_later_than_what_comes(reverse: bool, a: Seq<u8>, b: Seq<u8>, c: Seq<u8>)
    requires !comes(reverse, b, a), comes(reverse, b, c),
    ensures comes(reverse, a, c),
{
    if reverse { lex::leads(c, b, a); } else { lex::trails(a, b, c); }
}

proof fn no_key_leads_itself(reverse: bool, key: Seq<u8>)
    ensures !comes(reverse, key, key),
{
    lex::order(key, key);
}

/// Of two waiting keys the nearer one is another row with an earlier key.
proof fn the_nearer_key_comes_first(t: Stored, reverse: bool, a: Named, b: Named)
    requires t.sound(), near_list::leads(ahead(reverse), a, b), (t.key)(a.1) == a.0@, (t.key)(b.1) == b.0@,
    ensures comes(reverse, a.0@, b.0@), a.1 != b.1,
{
    no_key_leads_itself(reverse, a.0@);
    no_key_leads_itself(reverse, a.1@);
    if a.0@ == b.0@ { assert(a.1 == b.1); }
}

impl<'k, L: Iterator<Item = LiveKey<'k>>> RangeWalk<'k, L> {
    pub closed spec fn reverse(self) -> bool { self.reverse }

    /// The rows given out.
    pub closed spec fn given(self) -> Set<[u8; 16]> { self.resolved@ }

    pub closed spec fn given_set(&self) -> &BTreeSet<[u8; 16]> { &self.resolved }

    pub closed spec fn end(self) -> Option<Seq<u8>> { match self.end { Some(end) => Some(end@), None => None } }

    /// The pages in the order in which the walk reads them, and the place of the first unread one.
    pub closed spec fn listed(self) -> Seq<NominationPage> { self.pages@ }

    pub closed spec fn place(self) -> nat { self.read as nat }

    pub open spec fn unread(self) -> Option<NominationPage> {
        if self.place() < self.listed().len() { Some(self.listed()[self.place() as int]) } else { None }
    }

    pub closed spec fn passed(self) -> Option<Seq<u8>> { match self.passed { Some(key) => Some(key@), None => None } }

    /// The one row of the last such page that was read.
    pub closed spec fn last_row(self) -> Option<[u8; 16]> { self.last_row }

    /// How many keys wait.
    pub closed spec fn waits(self) -> nat { self.waiting.items().len() }

    /// The row was given out, or its key waits.
    pub closed spec fn has_named(self, iid: [u8; 16]) -> bool { self.resolved@.contains(iid) || waits(self.waiting.items(), iid) }

    /// A page or a live run still holds the row.
    #[verifier::prophetic]
    closed spec fn unmet(self, t: Stored, iid: [u8; 16]) -> bool {
        pages_hold(t, self.pages@, self.read as int, iid) || runs_hold(self.live, iid)
    }

    /// The row has still to be given out. `aside` are live keys that were taken and do not wait yet.
    #[verifier::prophetic]
    closed spec fn is_left(self, t: Stored, aside: Seq<Named>, iid: [u8; 16]) -> bool {
        self.unmet(t, iid) || waits(self.waiting.items(), iid) || waits(aside, iid)
    }

    /// The row stands at the first key that was given up, or after it.
    pub open spec fn is_past(self, t: Stored, iid: [u8; 16]) -> bool {
        self.end() matches Some(end) && !comes(self.reverse(), (t.key)(iid), end)
    }

    /// Structural invariants of the walk that do not depend on the store.
    #[verifier::prophetic]
    pub closed spec fn well(self) -> bool {
        &&& self.waiting.stands() && self.waiting.reverse() == self.reverse
        &&& self.live.stands() && self.live.reverse() == self.reverse
        &&& btree_set_inv(&self.resolved) && btree_set_inv(&self.named)
        &&& self.read <= self.pages@.len()
        &&& in_turn(self.reverse, self.pages@)
        &&& forall|iid: [u8; 16]| #[trigger] self.named@.contains(iid)
            ==> self.resolved@.contains(iid) || waits(self.waiting.items(), iid)
    }

    #[verifier::prophetic]
    closed spec fn stands_beside(self, t: Stored, aside: Seq<Named>) -> bool {
        &&& t.sound()
        &&& self.well()
        &&& forall|p: int| 0 <= p < self.pages@.len() ==> page_is_true(t, #[trigger] self.pages@[p])
        &&& forall|run: int, i: int| 0 <= run < self.live.count() && 0 <= i < self.live.left(run).len()
            ==> live_is_true(t, self.tag, #[trigger] self.live.left(run)[i])
        &&& keyed(t, self.waiting.items()) && keyed(t, aside)
        &&& forall|a: [u8; 16], b: [u8; 16]| #[trigger] self.resolved@.contains(a) && #[trigger] self.is_left(t, aside, b)
            ==> comes(self.reverse, (t.key)(a), (t.key)(b))
        &&& forall|iid: [u8; 16]| #[trigger] (t.stored)(iid)
            ==> self.resolved@.contains(iid) || self.is_left(t, aside, iid) || self.is_past(t, iid)
        &&& self.end matches Some(end)
            ==> forall|a: [u8; 16]| #[trigger] self.resolved@.contains(a) ==> comes(self.reverse, (t.key)(a), end@)
        &&& self.passed matches Some(key) ==> is_typed(t, key@)
    }

    /// Every stored row was given out, or is left in the walk after all that were, or stands past the first key that was
    /// given up. Each move of a walk keeps this.
    #[verifier::prophetic]
    pub closed spec fn stands(self, t: Stored) -> bool { self.stands_beside(t, Seq::empty()) }

    /// The walk gave out every stored row before the first key that it gave up. Without such a key that is every row.
    pub open spec fn is_done(self, t: Stored) -> bool {
        forall|iid: [u8; 16]| #[trigger] (t.stored)(iid) ==> self.given().contains(iid) || self.is_past(t, iid)
    }

    /// Where a walk stops, it left out no row up to one that it gave.
    pub proof fn a_stop_leaves_nothing_out(self, t: Stored, last: [u8; 16], iid: [u8; 16])
        requires
            self.stands(t), self.given().contains(last), (t.stored)(iid),
            !comes(self.reverse(), (t.key)(last), (t.key)(iid)),
        ensures self.given().contains(iid),
    {
        let none = Seq::<Named>::empty();
        if !self.resolved@.contains(iid) {
            assert(!self.is_left(t, none, iid));
            assert(self.is_past(t, iid));
            comes_before_what_does_not(self.reverse, (t.key)(last), self.end->Some_0@, (t.key)(iid));
        }
    }

    /// No unread page and no live run can hold `key` or a key before it, and it comes before the first key that was given up.
    #[verifier::prophetic]
    pub closed spec fn settles(self, key: Seq<u8>) -> bool {
        &&& self.read < self.pages@.len() ==> (self.pages@[self.read as int].keys matches Some(ends)
            && trails(self.reverse, body_of(key), (ends.0@, ends.1@)))
        &&& forall|run: int, i: int| 0 <= run < self.live.count() && 0 <= i < self.live.left(run).len()
            ==> comes(self.reverse, body_of(key), (#[trigger] self.live.left(run)[i]).0@)
        &&& self.end matches Some(end) ==> comes(self.reverse, key, end@)
    }

    /// The question that the walk asks of a key is [`Self::settles`]: the least live key speaks for all.
    proof fn the_least_live_key_speaks_for_all(
        self, following: Option<Option<Ends<'_>>>, next: Option<(usize, &[u8], [u8; 16])>, live: Option<&[u8]>, end: Option<&[u8]>,
        key: Seq<u8>,
    )
        requires
            is_following(self.pages@, self.read as int, following), is_end(self.end, end),
            next is None <==> live is None, next matches Some(next) ==> live matches Some(at) && at == next.1,
            match next {
                None => forall|run: int| 0 <= run < self.live.count() ==> (#[trigger] self.live.left(run)).len() == 0,
                Some(next) => {
                    &&& next.0 < self.live.count()
                    &&& self.live.left(next.0 as int).len() > 0
                    &&& self.live.left(next.0 as int)[0].0 == next.1
                    &&& forall|run: int, i: int| 0 <= run < self.live.count() && 0 <= i < self.live.left(run).len()
                        ==> !comes(self.reverse, (#[trigger] self.live.left(run)[i]).0@, next.1@)
                },
            },
        ensures is_settled(self.reverse, key, following, live, end) == self.settles(key),
    {
        if let Some(next) = next {
            assert forall|run: int, i: int| 0 <= run < self.live.count() && 0 <= i < self.live.left(run).len()
                && comes(self.reverse, body_of(key), next.1@)
                implies comes(self.reverse, body_of(key), (#[trigger] self.live.left(run)[i]).0@) by {
                comes_before_what_does_not(self.reverse, body_of(key), next.1@, self.live.left(run)[i].0@);
            }
            if self.settles(key) { assert(comes(self.reverse, body_of(key), self.live.left(next.0 as int)[0].0@)); }
        } else {
            assert forall|run: int, i: int| 0 <= run < self.live.count() && 0 <= i < self.live.left(run).len()
                implies comes(self.reverse, body_of(key), (#[trigger] self.live.left(run)[i]).0@) by {
                assert(self.live.left(run).len() == 0);
            }
        }
    }

    /// A settled key comes before every key that an unread page or a live run holds.
    proof fn a_settled_key_comes_first(self, t: Stored, key: Seq<u8>, iid: [u8; 16])
        requires self.stands(t), self.settles(key), is_typed(t, key), self.unmet(t, iid),
        ensures comes(self.reverse, key, (t.key)(iid)),
    {
        let reverse = self.reverse;
        let other = (t.key)(iid);
        if pages_hold(t, self.pages@, self.read as int, iid) {
            let read = self.read as int;
            let p = choose|p: int| read <= p < self.pages@.len() && #[trigger] page_holds(t, self.pages@[p], iid);
            let (first, page) = (self.pages@[read], self.pages@[p]);
            assert(page_is_true(t, first) && page_is_true(t, page));
            let near = bound_of(reverse, first)->Some_0;
            assert(comes(reverse, cut(body_of(key)), near));
            no_key_leads_itself(reverse, near);
            if p > read { assert(!sooner(reverse, bound_of(reverse, page), bound_of(reverse, first))); }
            let ends = page.keys->Some_0;
            comes_before_what_does_not(reverse, cut(body_of(key)), near, bound_of(reverse, page)->Some_0);
            assert(trails(reverse, body_of(key), (ends.0@, ends.1@)));
            trailing_page_holds_later_keys(reverse, body_of(key), (ends.0@, ends.1@), body_of(other));
        } else {
            let (run, i) = choose|run: int, i: int| 0 <= run < self.live.count() && 0 <= i < self.live.left(run).len()
                && (#[trigger] self.live.left(run)[i]).1 == iid;
            let held = self.live.left(run)[i];
            assert(live_is_true(t, self.tag, held));
            assert(comes(reverse, body_of(key), held.0@));
            assert(body_of(tagged(self.tag, held.0@)) =~= held.0@);
        }
        payloads_order_their_keys(reverse, key, other);
    }

    /// A key that is no later than a settled one is settled too.
    proof fn a_key_up_to_a_settled_one_is_settled(self, t: Stored, key: Seq<u8>, sooner: Seq<u8>)
        requires
            self.stands(t), self.settles(key), is_typed(t, key), is_typed(t, sooner), !comes(self.reverse, key, sooner),
        ensures self.settles(sooner),
    {
        let reverse = self.reverse;
        let (a, b) = (body_of(sooner), body_of(key));
        if t.tag is Some {
            if comes(reverse, b, a) { payloads_order_their_keys(reverse, key, sooner); }
            if comes(reverse, cut(b), cut(a)) { if reverse { cuts_order(a, b); } else { cuts_order(b, a); } }
        }
        if self.read < self.pages@.len() {
            let first = self.pages@[self.read as int];
            assert(page_is_true(t, first));
            no_later_than_what_comes(reverse, cut(a), cut(b), bound_of(reverse, first)->Some_0);
        }
        assert forall|run: int, i: int| 0 <= run < self.live.count() && 0 <= i < self.live.left(run).len()
            implies comes(reverse, a, (#[trigger] self.live.left(run)[i]).0@) by {
            assert(live_is_true(t, self.tag, self.live.left(run)[i]));
            no_later_than_what_comes(reverse, a, b, self.live.left(run)[i].0@);
        }
        if let Some(end) = self.end { no_later_than_what_comes(reverse, sooner, key, end@); }
    }

    /// The next `count` waiting keys are settled.
    #[verifier::prophetic]
    closed spec fn can_leave(self, count: int) -> bool {
        &&& 0 <= count <= self.waiting.items().len()
        &&& forall|k: int| self.waiting.items().len() - count <= k < self.waiting.items().len()
            ==> self.settles((#[trigger] self.waiting.items()[k]).0@)
    }

    /// The waiting key after the next `count` is not settled, or there is none.
    #[verifier::prophetic]
    closed spec fn stops_after(self, count: int) -> bool {
        count < self.waiting.items().len() ==> !self.settles(self.waiting.items()[self.waiting.items().len() - 1 - count].0@)
    }

    /// The walk still stands where the next `out.len()` waiting keys left it and are noted as given out.
    proof fn a_walk_stands_without_the_keys_it_gave(self, after: Self, t: Stored, out: Seq<Named>)
        requires
            self.stands(t), self.can_leave(out.len() as int),
            after == (Self { waiting: after.waiting, resolved: after.resolved, ..self }),
            after.waiting.stands(), after.waiting.reverse() == self.reverse, btree_set_inv(&after.resolved),
            after.waiting.items() == self.waiting.items().take(self.waiting.items().len() - out.len()),
            forall|k: int| 0 <= k < out.len() ==> #[trigger] out[k] == self.waiting.items()[self.waiting.items().len() - 1 - k],
            forall|k: int, i: int| 0 <= k < out.len() && 0 <= i < after.waiting.items().len()
                ==> near_list::leads(ahead(self.reverse), #[trigger] out[k], #[trigger] after.waiting.items()[i]),
            forall|iid: [u8; 16]| #[trigger] after.resolved@.contains(iid) <==> self.resolved@.contains(iid) || waits(out, iid),
        ensures after.stands(t),
    {
        let none = Seq::<Named>::empty();
        let (all, rest) = (self.waiting.items(), after.waiting.items());
        assert forall|iid: [u8; 16]| #[trigger] waits(all, iid) == (waits(out, iid) || waits(rest, iid)) by {
            if waits(all, iid) {
                let i = choose|i: int| 0 <= i < all.len() && (#[trigger] all[i]).1 == iid;
                if i < rest.len() { assert(rest[i] == all[i]); } else { assert(out[all.len() - 1 - i] == all[i]); }
            }
            if waits(out, iid) {
                let k = choose|k: int| 0 <= k < out.len() && (#[trigger] out[k]).1 == iid;
                assert(all[all.len() - 1 - k].1 == iid);
            }
            if waits(rest, iid) {
                let i = choose|i: int| 0 <= i < rest.len() && (#[trigger] rest[i]).1 == iid;
                assert(all[i].1 == iid);
            }
        }
        assert(keyed(t, rest)) by {
            assert forall|i: int| 0 <= i < rest.len() implies (t.key)((#[trigger] rest[i]).1) == rest[i].0@ by { assert(all[i] == rest[i]); }
        }
        assert forall|iid: [u8; 16]| after.unmet(t, iid) == #[trigger] self.unmet(t, iid) by {}
        assert forall|a: [u8; 16], b: [u8; 16]| #[trigger] after.resolved@.contains(a) && #[trigger] after.is_left(t, none, b)
            implies comes(self.reverse, (t.key)(a), (t.key)(b)) by {
            assert(self.is_left(t, none, b)) by { assert(waits(rest, b) ==> waits(all, b)); }
            if !self.resolved@.contains(a) {
                let k = choose|k: int| 0 <= k < out.len() && (#[trigger] out[k]).1 == a;
                let at = all.len() - 1 - k;
                assert(all[at] == out[k]);
                assert((t.key)(all[at].1) == all[at].0@);
                assert(self.settles(all[at].0@));
                if self.unmet(t, b) {
                    self.a_settled_key_comes_first(t, all[at].0@, b);
                } else {
                    let i = choose|i: int| 0 <= i < rest.len() && (#[trigger] rest[i]).1 == b;
                    assert(all[i] == rest[i]);
                    the_nearer_key_comes_first(t, self.reverse, out[k], rest[i]);
                }
            }
        }
        assert forall|iid: [u8; 16]| #[trigger] (t.stored)(iid)
            implies after.resolved@.contains(iid) || after.is_left(t, none, iid) || after.is_past(t, iid) by {
            assert(self.resolved@.contains(iid) || self.is_left(t, none, iid) || self.is_past(t, iid));
            assert(waits(all, iid) == (waits(out, iid) || waits(rest, iid)));
        }
        assert forall|iid: [u8; 16]| #[trigger] after.named@.contains(iid)
            implies after.resolved@.contains(iid) || waits(rest, iid) by {
            assert(waits(all, iid) == (waits(out, iid) || waits(rest, iid)));
        }
        if let Some(end) = self.end {
            assert forall|a: [u8; 16]| #[trigger] after.resolved@.contains(a) implies comes(self.reverse, (t.key)(a), end@) by {
                if !self.resolved@.contains(a) {
                    let k = choose|k: int| 0 <= k < out.len() && (#[trigger] out[k]).1 == a;
                    let at = all.len() - 1 - k;
                    assert((t.key)(all[at].1) == all[at].0@);
                    assert(self.settles(all[at].0@));
                }
            }
        }
    }

    /// The next `out.len()` waiting keys are rows that were not given out, in the order of the walk.
    proof fn the_next_keys_are_new_and_in_order(self, t: Stored, out: Seq<Named>)
        requires
            self.stands(t), out.len() <= self.waiting.items().len(),
            forall|k: int| 0 <= k < out.len() ==> #[trigger] out[k] == self.waiting.items()[self.waiting.items().len() - 1 - k],
        ensures
            keyed(t, out),
            forall|k: int| 0 <= k < out.len() ==> !self.resolved@.contains((#[trigger] out[k]).1),
            forall|j: int, k: int| 0 <= j < k < out.len()
                ==> comes(self.reverse, (#[trigger] out[j]).0@, (#[trigger] out[k]).0@) && out[j].1 != out[k].1,
            forall|a: [u8; 16], k: int| #[trigger] self.resolved@.contains(a) && 0 <= k < out.len()
                ==> comes(self.reverse, (t.key)(a), (#[trigger] out[k]).0@),
    {
        let none = Seq::<Named>::empty();
        let all = self.waiting.items();
        let last = all.len() - 1;
        assert forall|k: int| 0 <= k < out.len() implies (t.key)((#[trigger] out[k]).1) == out[k].0@ by {
            assert((t.key)(all[last - k].1) == all[last - k].0@);
        }
        assert forall|a: [u8; 16], k: int| #[trigger] self.resolved@.contains(a) && 0 <= k < out.len()
            implies comes(self.reverse, (t.key)(a), (#[trigger] out[k]).0@) by {
            assert(all[last - k].1 == out[k].1);
            assert(self.is_left(t, none, out[k].1));
        }
        assert forall|k: int| 0 <= k < out.len() implies !self.resolved@.contains((#[trigger] out[k]).1) by {
            if self.resolved@.contains(out[k].1) { no_key_leads_itself(self.reverse, out[k].0@); }
        }
        assert forall|j: int, k: int| 0 <= j < k < out.len()
            implies comes(self.reverse, (#[trigger] out[j]).0@, (#[trigger] out[k]).0@) && out[j].1 != out[k].1 by {
            assert(near_list::leads(ahead(self.reverse), all[last - j], all[last - k]));
            the_nearer_key_comes_first(t, self.reverse, out[j], out[k]);
        }
    }

    /// Keys that were set aside join the waiting ones. `incoming` are those, or the keys of the page that was just read.
    proof fn a_walk_stands_with_the_keys_that_joined(self, after: Self, t: Stored, aside: Seq<Named>, incoming: Seq<Named>)
        requires
            self.stands_beside(t, aside), keyed(t, incoming),
            after == (Self { waiting: after.waiting, named: after.named, read: after.read, last_row: after.last_row, ..self }),
            self.read <= after.read <= self.pages@.len(),
            after.waiting.stands(), after.waiting.reverse() == self.reverse, btree_set_inv(&after.named),
            near_list::come_from(after.waiting.items(), self.waiting.items(), incoming),
            forall|iid: [u8; 16]| #[trigger] waits(after.waiting.items(), iid)
                <==> waits(self.waiting.items(), iid) || waits(incoming, iid),
            forall|iid: [u8; 16]| #[trigger] after.named@.contains(iid) <==> self.named@.contains(iid) || waits(incoming, iid),
            forall|iid: [u8; 16]| #[trigger] waits(incoming, iid) ==> self.is_left(t, aside, iid),
            forall|iid: [u8; 16]| #[trigger] waits(aside, iid) ==> waits(incoming, iid),
            forall|p: int, iid: [u8; 16]| self.read <= p < after.read && #[trigger] page_holds(t, self.pages@[p], iid)
                ==> self.resolved@.contains(iid) || waits(self.waiting.items(), iid) || waits(incoming, iid),
        ensures after.stands(t),
    {
        let none = Seq::<Named>::empty();
        let (all, joined) = (self.waiting.items(), after.waiting.items());
        assert forall|i: int| 0 <= i < joined.len() implies (t.key)((#[trigger] joined[i]).1) == joined[i].0@ by {
            let from = if all.contains(joined[i]) { all } else { incoming };
            assert(from.contains(joined[i]));
            let k = choose|k: int| 0 <= k < from.len() && from[k] == joined[i];
            assert((t.key)(from[k].1) == from[k].0@);
        }
        assert forall|a: [u8; 16], b: [u8; 16]| #[trigger] after.resolved@.contains(a) && #[trigger] after.is_left(t, none, b)
            implies comes(self.reverse, (t.key)(a), (t.key)(b)) by {
            assert(self.is_left(t, aside, b)) by {
                if pages_hold(t, after.pages@, after.read as int, b) {
                    let p = choose|p: int| after.read <= p < after.pages@.len() && #[trigger] page_holds(t, after.pages@[p], b);
                    assert(page_holds(t, self.pages@[p], b));
                }
                assert(waits(joined, b) ==> waits(all, b) || waits(incoming, b));
            }
        }
        assert forall|iid: [u8; 16]| #[trigger] (t.stored)(iid)
            implies after.resolved@.contains(iid) || after.is_left(t, none, iid) || after.is_past(t, iid) by {
            assert(self.resolved@.contains(iid) || self.is_left(t, aside, iid) || self.is_past(t, iid));
            assert(waits(joined, iid) <==> waits(all, iid) || waits(incoming, iid));
            assert(waits(aside, iid) ==> waits(incoming, iid));
            if pages_hold(t, self.pages@, self.read as int, iid) {
                let p = choose|p: int| self.read <= p < self.pages@.len() && #[trigger] page_holds(t, self.pages@[p], iid);
                if p >= after.read { assert(page_holds(t, after.pages@[p], iid)); }
            }
        }
        assert forall|iid: [u8; 16]| #[trigger] after.named@.contains(iid)
            implies after.resolved@.contains(iid) || waits(joined, iid) by {
            assert(waits(joined, iid) <==> waits(all, iid) || waits(incoming, iid));
        }
    }

    /// One live key leaves its run and is set aside.
    proof fn a_walk_stands_with_a_live_key_aside(self, after: Self, t: Stored, aside: Seq<Named>, run: int, key: Named)
        requires
            self.stands_beside(t, aside),
            after == (Self { live: after.live, ..self }),
            0 <= run < self.live.count(), self.live.left(run).len() > 0,
            key.1 == self.live.left(run)[0].1, key.0@ == tagged(self.tag, self.live.left(run)[0].0@),
            after.live.stands(), after.live.reverse() == self.live.reverse(), after.live.count() == self.live.count(),
            after.live.left(run) == self.live.left(run).drop_first(),
            forall|other: int| 0 <= other < self.live.count() && other != run
                ==> #[trigger] after.live.left(other) == self.live.left(other),
        ensures after.stands_beside(t, aside.push(key)), !self.resolved@.contains(key.1),
    {
        let more = aside.push(key);
        let taken = self.live.left(run)[0];
        assert(live_is_true(t, self.tag, taken));
        assert forall|other: int, i: int| 0 <= other < after.live.count() && 0 <= i < after.live.left(other).len()
            implies live_is_true(t, after.tag, #[trigger] after.live.left(other)[i]) by {
            if other == run {
                assert(after.live.left(run)[i] == self.live.left(run)[i + 1]);
            } else {
                assert(after.live.left(other)[i] == self.live.left(other)[i]);
            }
        }
        assert forall|i: int| 0 <= i < more.len() implies (t.key)((#[trigger] more[i]).1) == more[i].0@ by {
            if i < aside.len() { assert(more[i] == aside[i]); }
        }
        assert forall|iid: [u8; 16]| #[trigger] self.is_left(t, aside, iid) == after.is_left(t, more, iid) by {
            if runs_hold(self.live, iid) {
                let (other, i) = choose|other: int, i: int| 0 <= other < self.live.count() && 0 <= i < self.live.left(other).len()
                    && (#[trigger] self.live.left(other)[i]).1 == iid;
                if other != run {
                    assert(after.live.left(other)[i].1 == iid);
                } else if i > 0 {
                    assert(after.live.left(run)[i - 1].1 == iid);
                } else {
                    assert(more[aside.len() as int].1 == iid);
                }
            }
            if waits(aside, iid) {
                let i = choose|i: int| 0 <= i < aside.len() && (#[trigger] aside[i]).1 == iid;
                assert(more[i].1 == iid);
            }
            if runs_hold(after.live, iid) {
                let (other, i) = choose|other: int, i: int| 0 <= other < after.live.count() && 0 <= i < after.live.left(other).len()
                    && (#[trigger] after.live.left(other)[i]).1 == iid;
                if other != run {
                    assert(self.live.left(other)[i].1 == iid);
                } else {
                    assert(self.live.left(run)[i + 1].1 == iid);
                }
            }
            if waits(more, iid) {
                let i = choose|i: int| 0 <= i < more.len() && (#[trigger] more[i]).1 == iid;
                if i < aside.len() { assert(aside[i].1 == iid); } else { assert(self.live.left(run)[0].1 == iid); }
            }
        }
        if self.resolved@.contains(key.1) {
            assert(self.live.left(run)[0].1 == key.1);
            assert(self.is_left(t, aside, key.1));
            no_key_leads_itself(self.reverse, (t.key)(key.1));
        }
        assert forall|a: [u8; 16], b: [u8; 16]| #[trigger] after.resolved@.contains(a) && #[trigger] after.is_left(t, more, b)
            implies comes(after.reverse, (t.key)(a), (t.key)(b)) by { assert(self.is_left(t, aside, b)); }
        assert forall|iid: [u8; 16]| #[trigger] (t.stored)(iid)
            implies after.resolved@.contains(iid) || after.is_left(t, more, iid) || after.is_past(t, iid) by {
            assert(self.resolved@.contains(iid) || self.is_left(t, aside, iid) || self.is_past(t, iid));
        }
    }

    /// Without an unread page, a live key or a settled one the walk is done.
    proof fn a_walk_without_settled_keys_is_done(self, t: Stored)
        requires
            self.stands(t), self.read == self.pages@.len(), self.stops_after(0),
            forall|run: int| 0 <= run < self.live.count() ==> (#[trigger] self.live.left(run)).len() == 0,
        ensures self.is_done(t),
    {
        let none = Seq::<Named>::empty();
        let items = self.waiting.items();
        assert forall|iid: [u8; 16]| #[trigger] (t.stored)(iid) implies self.given().contains(iid) || self.is_past(t, iid) by {
            assert(self.resolved@.contains(iid) || self.is_left(t, none, iid) || self.is_past(t, iid));
            if runs_hold(self.live, iid) {
                let (run, i) = choose|run: int, i: int| 0 <= run < self.live.count() && 0 <= i < self.live.left(run).len()
                    && (#[trigger] self.live.left(run)[i]).1 == iid;
                assert(self.live.left(run).len() == 0);
            }
            if waits(items, iid) {
                let i = choose|i: int| 0 <= i < items.len() && (#[trigger] items[i]).1 == iid;
                let last = items.len() - 1;
                assert((t.key)(items[i].1) == items[i].0@ && (t.key)(items[last].1) == items[last].0@);
                assert(!self.settles(items[last].0@));
                assert forall|run: int, i: int| 0 <= run < self.live.count() && 0 <= i < self.live.left(run).len()
                    implies comes(self.reverse, body_of(items[last].0@), (#[trigger] self.live.left(run)[i]).0@) by {
                    assert(self.live.left(run).len() == 0);
                }
                let end = self.end->Some_0@;
                if i < last && comes(self.reverse, items[i].0@, end) {
                    assert(near_list::leads(ahead(self.reverse), items[last], items[i]));
                    the_nearer_key_comes_first(t, self.reverse, items[last], items[i]);
                    lex::order(items[last].0@, items[i].0@);
                    no_later_than_what_comes(self.reverse, items[last].0@, items[i].0@, end);
                }
            }
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures is_following(pages@, read as int, out)))]
fn following(pages: &[NominationPage], read: usize) -> Option<Option<Ends<'_>>> {
    if read >= pages.len() { return None; }
    match &pages[read].keys {
        Some(ends) => Some(Some((ends.0.as_slice(), ends.1.as_slice()))),
        None => Some(None),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures is_end(*end, out)))]
fn end_of(end: &Option<Vec<u8>>) -> Option<&[u8]> {
    match end {
        Some(end) => Some(end.as_slice()),
        None => None,
    }
}

/// Whether both name one row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*left is Some && *left == *right)))]
fn is_same(left: &Option<[u8; 16]>, right: &Option<[u8; 16]>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => {
            let order = lex_native::compare(left.as_slice(), right.as_slice());
            #[cfg(verus_keep_ghost)]
            proof! { if left@ == right@ { assert(*left =~= *right); } }
            matches!(order, Ordering::Equal)
        }
        _ => false,
    }
}

/// Sets a live key that was taken aside, unless its row was given out. It was charged for just that.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires _charged.waits() == if waits { Some(key.0.len()) } else { None::<usize> },
    ensures final(taken)@ == if waits { old(taken)@.push(key) } else { old(taken)@ },
))]
fn set_aside(taken: &mut Vec<Named>, key: Named, waits: bool, _charged: &Charged) {
    if waits { taken.push(key); }
}

/// Adds the rows of `listed` to `names`.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires btree_set_inv(old(names)),
    ensures
        btree_set_inv(final(names)),
        forall|iid: [u8; 16]| #[trigger] final(names)@.contains(iid) <==> old(names)@.contains(iid) || waits(listed@, iid),
))]
fn add_names(names: &mut BTreeSet<[u8; 16]>, listed: &[Named]) {
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use lemma_btree_set_insert_ensures_if_obeys_cmp_concrete_eq;
        arrays_are_ordered::<16>();
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            vstd::laws_cmp::obeys_cmp::<[u8; 16]>(), vstd::laws_cmp::obeys_cmp_concrete_eq::<[u8; 16]>(),
            at <= listed@.len(), btree_set_inv(&*names),
            forall|iid: [u8; 16]| #[trigger] names@.contains(iid) <==> old(names)@.contains(iid) || waits(listed@.take(at as int), iid),
        decreases listed@.len() - at,
    ))]
    while at < listed.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = names@; }
        names.insert(listed[at].1);
        #[cfg(verus_keep_ghost)]
        proof! {
            let (some, more) = (listed@.take(at as int), listed@.take(at + 1));
            assert forall|iid: [u8; 16]| #[trigger] names@.contains(iid) <==> old(names)@.contains(iid) || waits(more, iid) by {
                assert(before.contains(iid) <==> old(names)@.contains(iid) || waits(some, iid));
                assert(more[at as int] == listed@[at as int]);
                if waits(some, iid) {
                    let i = choose|i: int| 0 <= i < some.len() && (#[trigger] some[i]).1 == iid;
                    assert(more[i].1 == iid);
                }
                if waits(more, iid) {
                    let i = choose|i: int| 0 <= i < more.len() && (#[trigger] more[i]).1 == iid;
                    if i < at { assert(some[i].1 == iid); }
                }
            }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(listed@.take(at as int) =~= listed@); }
}

/// Notes the rows of `taken` in `given`, and leaves out those that stood there. On sound pages there are none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires btree_set_inv(old(given)),
    ensures
        btree_set_inv(final(given)), out@.len() <= taken@.len(),
        forall|iid: [u8; 16]| #[trigger] final(given)@.contains(iid) <==> old(given)@.contains(iid) || waits(taken@, iid),
        (forall|k: int| 0 <= k < taken@.len() ==> !old(given)@.contains((#[trigger] taken@[k]).1))
            && (forall|j: int, k: int| 0 <= j < k < taken@.len() ==> (#[trigger] taken@[j]).1 != (#[trigger] taken@[k]).1)
            ==> out@ == taken@,
))]
fn new_ones(given: &mut BTreeSet<[u8; 16]>, taken: Vec<Named>) -> Vec<Named> {
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use lemma_btree_set_insert_ensures_if_obeys_cmp_concrete_eq;
        arrays_are_ordered::<16>();
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = taken@;
        let ghost mut seen: int = 0;
        let ghost fresh: bool =
            (forall|k: int| 0 <= k < all.len() ==> !old(given)@.contains((#[trigger] all[k]).1))
            && (forall|j: int, k: int| 0 <= j < k < all.len() ==> (#[trigger] all[j]).1 != (#[trigger] all[k]).1);
    }
    let mut out: Vec<Named> = Vec::new();
    let mut rest = taken.into_iter();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            vstd::laws_cmp::obeys_cmp::<[u8; 16]>(), vstd::laws_cmp::obeys_cmp_concrete_eq::<[u8; 16]>(),
            all == taken@, 0 <= seen <= all.len(), out@.len() <= seen, btree_set_inv(&*given),
            IteratorSpec::remaining(&rest) == all.skip(seen),
            IteratorSpec::obeys_prophetic_iter_laws(&rest),
            IteratorSpec::decrease(&rest) is Some,
            fresh <==> (
                (forall|k: int| 0 <= k < all.len() ==> !old(given)@.contains((#[trigger] all[k]).1))
                && (forall|j: int, k: int| 0 <= j < k < all.len() ==> (#[trigger] all[j]).1 != (#[trigger] all[k]).1)
            ),
            fresh ==> out@ == all.take(seen),
            forall|iid: [u8; 16]| #[trigger] given@.contains(iid) <==> old(given)@.contains(iid) || waits(all.take(seen), iid),
        decreases IteratorSpec::decrease(&rest)->Some_0,
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost some = all.take(seen);
            let ghost before = given@;
        }
        let Some(named) = rest.next() else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(all.take(seen) =~= all); }
            return out;
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(named == all[seen]);
            assert(all.skip(seen).drop_first() =~= all.skip(seen + 1));
            if fresh {
                assert(!before.contains(named.1)) by {
                    if waits(some, named.1) {
                        let i = choose|i: int| 0 <= i < some.len() && (#[trigger] some[i]).1 == named.1;
                        assert(all[i].1 == all[seen].1);
                    }
                }
            }
        }
        if given.insert(named.1) {
            out.push(named);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            seen = seen + 1;
            let more = all.take(seen);
            if fresh { assert(out@ =~= more); }
            assert forall|iid: [u8; 16]| #[trigger] given@.contains(iid) <==> old(given)@.contains(iid) || waits(more, iid) by {
                assert(before.contains(iid) <==> old(given)@.contains(iid) || waits(some, iid));
                assert(more[seen - 1] == all[seen - 1]);
                if waits(some, iid) {
                    let i = choose|i: int| 0 <= i < some.len() && (#[trigger] some[i]).1 == iid;
                    assert(more[i].1 == iid);
                }
                if waits(more, iid) {
                    let i = choose|i: int| 0 <= i < more.len() && (#[trigger] more[i]).1 == iid;
                    if i < seen - 1 { assert(some[i].1 == iid); }
                }
            }
        }
    }
}

/// The keys that the rows of a page name: each row is asked once, in the order of the page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|state: &mut S, row: usize| #[trigger] call_requires(nominee, (state, row, given)),
    ensures out matches Ok(found) ==> lists_rows::<S, E, F>(nominee, given, rows as int, found@) && are_answers::<S, E, F>(nominee, given, found@),
))]
fn nominated<S, E, F: Fn(&mut S, usize, &BTreeSet<[u8; 16]>) -> Result<Option<Named>, E>>(
    rows: usize, given: &BTreeSet<[u8; 16]>, state: &mut S, nominee: F,
) -> Result<Vec<Named>, E> {
    let mut found: Vec<Named> = Vec::new();
    let mut row = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            row <= rows, lists_rows::<S, E, F>(nominee, given, row as int, found@), are_answers::<S, E, F>(nominee, given, found@),
            forall|state: &mut S, row: usize| #[trigger] call_requires(nominee, (state, row, given)),
        decreases rows - row,
    ))]
    while row < rows {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost some = found@; }
        let answer = match nominee(&mut *state, row, given) {
            Ok(answer) => answer,
            Err(refusal) => return Err(refusal),
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost told = answer; }
        if let Some(named) = answer { found.push(named); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(exists|state: &mut S| #[trigger] call_ensures(nominee, (state, row, given), Ok(told)));
            assert forall|iid: [u8; 16]| #[trigger] waits(some, iid) implies waits(found@, iid) by {
                let i = choose|i: int| 0 <= i < some.len() && (#[trigger] some[i]).1 == iid;
                assert(found@[i].1 == iid);
            }
            if let Some(named) = told { assert(found@[some.len() as int] == named); }
            assert forall|asked: usize| 0 <= asked < row + 1 implies #[trigger] row_is_listed::<S, E, F>(nominee, given, asked, found@) by {
                if asked < row {
                    assert(row_is_listed::<S, E, F>(nominee, given, asked, some));
                }
            }
            assert forall|k: int| 0 <= k < found@.len() implies #[trigger] is_answer::<S, E, F>(nominee, given, found@[k]) by {
                if k < some.len() { assert(is_answer::<S, E, F>(nominee, given, some[k])); }
            }
        }
        row += 1;
    }
    Ok(found)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'k, L: Iterator<Item = LiveKey<'k>>> RangeWalk<'k, L> {
    /// `found` are the live keys of a table whose live runs are not ordered by key. `pages` are the pages that may
    /// hold a key of the range, in any order.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires forall|run: int| 0 <= run < live@.len() ==> is_run(reverse, #[trigger] live@[run]),
        ensures
            out.well(), out.reverse() == reverse, out.given() == Set::<[u8; 16]>::empty(),
            out.place() == 0, out.end() is None, out.passed() is None, out.last_row() is None,
            forall|iid: [u8; 16]| #[trigger] out.has_named(iid) <==> waits(found@, iid),
            forall|t: Stored| sources_cover(t, tag, live@, found@, pages@) ==> #[trigger] out.stands(t),
    ))]
    pub fn new(reverse: bool, tag: u8, live: Vec<L>, found: Vec<Named>, pages: Vec<NominationPage>) -> Self {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost runs = live@;
            let ghost listed = pages@;
            let ghost first = found@;
        }
        let mut named = BTreeSet::new();
        add_names(&mut named, found.as_slice());
        let mut waiting = Waiting::new(reverse);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost fresh = waiting.items(); }
        waiting.join(found);
        let pages = arranged(reverse, pages);
        let live = LiveRuns::new(reverse, live);
        let out = Self { reverse, tag, live, pages, read: 0, waiting, resolved: BTreeSet::new(), named, last_row: None, end: None, passed: None };
        #[cfg(verus_keep_ghost)]
        proof! {
            let none = Seq::<Named>::empty();
            the_rows_of_a_join(reverse, fresh, first, out.waiting.items());
            let joined = out.waiting.items();
            assert(out.resolved@ =~= Set::<[u8; 16]>::empty());
            assert(in_turn(reverse, out.pages@));
            assert forall|t: Stored| sources_cover(t, tag, runs, first, listed) implies #[trigger] out.stands(t) by {
                assert forall|i: int| 0 <= i < joined.len() implies (t.key)((#[trigger] joined[i]).1) == joined[i].0@ by {
                    assert(first.contains(joined[i]));
                    let k = choose|k: int| 0 <= k < first.len() && first[k] == joined[i];
                    assert((t.key)(first[k].1) == first[k].0@);
                }
                assert forall|p: int| 0 <= p < out.pages@.len() implies page_is_true(t, #[trigger] out.pages@[p]) by {
                    let k = choose|k: int| 0 <= k < listed.len() && listed[k] == out.pages@[p];
                    assert(page_is_true(t, listed[k]));
                }
                assert forall|run: int, i: int| 0 <= run < out.live.count() && 0 <= i < out.live.left(run).len()
                    implies live_is_true(t, tag, #[trigger] out.live.left(run)[i]) by {
                    assert(out.live.left(run)[i] == IteratorSpec::remaining(&runs[run])[i]);
                }
                assert forall|iid: [u8; 16]| #[trigger] (t.stored)(iid) implies out.is_left(t, none, iid) by {
                    if pages_hold(t, listed, 0, iid) {
                        let p = choose|p: int| 0 <= p < listed.len() && #[trigger] page_holds(t, listed[p], iid);
                        assert(is_listed(out.pages@, listed[p].trie, listed[p].page));
                        let k = choose|k: int| 0 <= k < out.pages@.len() && (#[trigger] out.pages@[k]).trie == listed[p].trie
                            && out.pages@[k].page == listed[p].page;
                        assert(page_holds(t, out.pages@[k], iid));
                    } else if waits(first, iid) {
                        assert(waits(joined, iid));
                    } else {
                        let (run, i) = choose|run: int, i: int| 0 <= run < runs.len() && 0 <= i < IteratorSpec::remaining(&runs[run]).len()
                            && (#[trigger] IteratorSpec::remaining(&runs[run])[i]).1 == iid;
                        assert(out.live.left(run) == IteratorSpec::remaining(&runs[run]));
                        assert(out.live.left(run)[i].1 == iid);
                    }
                }
            }
        }
        out
    }

    /// The pages in the order the walk reads them, the ones read included.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.listed()))]
    pub fn pages(&self) -> &[NominationPage] { self.pages.as_slice() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.place() == 0)))]
    pub fn untouched(&self) -> bool { self.read == 0 }

    /// The place in [`Self::pages`] of the first unread page.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.place()))]
    pub fn at(&self) -> usize { self.read }

    /// Whether `page` can name no row that is not named already.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            out ==> forall|t: Stored, iid: [u8; 16]| page_is_true(t, *page) && #[trigger] page_holds(t, *page, iid)
                ==> self.has_named(iid),
    ))]
    pub fn is_named(&self, page: &NominationPage) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            broadcast use lemma_btree_set_contains_ensures_if_obeys_cmp_concrete_eq;
            arrays_are_ordered::<16>();
        }
        match &page.row {
            Some(row) => self.named.contains(row),
            None => false,
        }
    }

    /// Leaves the first unread pages that name nothing new.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).well(),
        ensures
            final(self).well(), *final(self) == (Self { read: final(self).read, ..*old(self) }),
            forall|t: Stored| #[trigger] old(self).stands(t) ==> final(self).stands(t),
    ))]
    fn pass(&mut self) {
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.well(), *self == (Self { read: self.read, ..*old(self) }),
                forall|t: Stored| #[trigger] old(self).stands(t) ==> self.stands(t),
            decreases self.pages@.len() - self.read,
        ))]
        while self.read < self.pages.len() {
            let again = self.is_named(&self.pages[self.read]);
            if !again { return; }
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = *self; }
            self.read += 1;
            #[cfg(verus_keep_ghost)]
            proof! {
                let (none, items) = (Seq::<Named>::empty(), before.waiting.items());
                assert forall|t: Stored| #[trigger] old(self).stands(t) implies self.stands(t) by {
                    assert(before.stands(t));
                    assert(page_is_true(t, before.pages@[before.read as int]));
                    assert forall|i: int| 0 <= i < items.len() implies items.contains(#[trigger] items[i]) by {}
                    assert forall|p: int, iid: [u8; 16]| before.read <= p < self.read && #[trigger] page_holds(t, before.pages@[p], iid)
                        implies before.resolved@.contains(iid) || waits(items, iid) by { assert(before.has_named(iid)); }
                    before.a_walk_stands_with_the_keys_that_joined(*self, t, none, none);
                }
            }
        }
    }

    /// Whether the walk can give `key` out, or start another after it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.live.stands(), self.live.reverse() == self.reverse,
        ensures out == self.settles(key@),
    ))]
    fn may_give(&self, key: &[u8]) -> bool {
        let next = self.live.next();
        let live = match &next { Some(next) => Some(next.1), None => None };
        let (following, end) = (following(self.pages.as_slice(), self.read), end_of(&self.end));
        #[cfg(verus_keep_ghost)]
        proof! { self.the_least_live_key_speaks_for_all(following, next, live, end, key@); }
        may_give(self.reverse, key, following, live, end)
    }

    /// How many waiting keys from the next one on are settled, `room` of them at most.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.live.stands(), self.live.reverse() == self.reverse, self.waiting.reverse() == self.reverse,
        ensures out <= room, self.can_leave(out as int), out < room ==> self.stops_after(out as int),
    ))]
    fn settled(&self, room: usize) -> usize {
        let next = self.live.next();
        let live = match &next { Some(next) => Some(next.1), None => None };
        let (following, end) = (following(self.pages.as_slice(), self.read), end_of(&self.end));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|key: Seq<u8>| #[trigger] is_settled(self.reverse, key, following, live, end) == self.settles(key) by {
                self.the_least_live_key_speaks_for_all(following, next, live, end, key);
            }
        }
        self.waiting.settled(room, following, live, end)
    }

    /// Gives out the next `count` waiting keys.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(), old(self).can_leave(count as int),
        ensures
            final(self).well(), final(self).reverse() == old(self).reverse(), final(self).end() == old(self).end(),
            out@.len() <= count,
            forall|t: Stored| #[trigger] old(self).stands(t) ==> final(self).stands(t)
                && out@.len() == count
                && gave(t, old(self).reverse(), old(self).given(), final(self).given(), out@),
    ))]
    fn give(&mut self, count: usize) -> Vec<Named> {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = *self; }
        let taken = self.waiting.take(count);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost picked = taken@; }
        let out = new_ones(&mut self.resolved, taken);
        #[cfg(verus_keep_ghost)]
        proof! {
            let (all, rest) = (before.waiting.items(), self.waiting.items());
            assert forall|iid: [u8; 16]| #[trigger] self.named@.contains(iid)
                implies self.resolved@.contains(iid) || waits(rest, iid) by {
                assert(before.resolved@.contains(iid) || waits(all, iid));
                if waits(all, iid) {
                    let i = choose|i: int| 0 <= i < all.len() && (#[trigger] all[i]).1 == iid;
                    if i < rest.len() { assert(rest[i] == all[i]); } else { assert(picked[all.len() - 1 - i] == all[i]); }
                }
            }
            assert forall|t: Stored| #[trigger] before.stands(t)
                implies self.stands(t) && out@.len() == count && gave(t, before.reverse(), before.given(), self.given(), out@) by {
                before.the_next_keys_are_new_and_in_order(t, picked);
                before.a_walk_stands_without_the_keys_it_gave(*self, t, out@);
            }
        }
        out
    }

    /// Decides the next move, with room for `room` more keys. `took` admits each live key taken, with the bytes of a key
    /// that waits from then on.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            old(self).well(), 0 < room,
            forall|state: &mut S, bytes: Option<usize>| #[trigger] call_requires(took, (state, bytes)),
            forall|state: &mut S, bytes: Option<usize>, out: Charged| #[trigger] call_ensures(took, (state, bytes), Ok(out))
                ==> out.waits() == bytes,
        ensures
            final(self).reverse() == old(self).reverse(), final(self).end() == old(self).end(),
            out matches Ok(turn) ==> final(self).well() && match turn {
                Turn::Page { trie, page, again } => final(self).given() == old(self).given()
                    && (final(self).unread() matches Some(next) && next.trie == trie && next.page == page
                        && again == (next.row is Some && next.row == old(self).last_row())),
                Turn::Keys(keys) => keys@.len() <= room,
                Turn::Drained => final(self).given() == old(self).given(),
            },
            forall|t: Stored| #[trigger] old(self).stands(t) ==> (out matches Ok(turn) ==> final(self).stands(t) && match turn {
                Turn::Page { .. } => true,
                Turn::Keys(keys) => 0 < keys@.len() <= room
                    && gave(t, old(self).reverse(), old(self).given(), final(self).given(), keys@),
                Turn::Drained => final(self).is_done(t),
            }),
    ))]
    pub fn turn<S, E, F: Fn(&mut S, Option<usize>) -> Result<Charged, E>>(
        &mut self, room: usize, state: &mut S, took: F,
    ) -> Result<Turn, E> {
        #[cfg(verus_keep_ghost)]
        proof! {
            broadcast use lemma_btree_set_contains_ensures_if_obeys_cmp_concrete_eq;
            arrays_are_ordered::<16>();
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                0 < room, self.well(), self.reverse == old(self).reverse, self.end == old(self).end,
                self.resolved == old(self).resolved, self.last_row == old(self).last_row,
                forall|t: Stored| #[trigger] old(self).stands(t) ==> self.stands(t),
                vstd::laws_cmp::obeys_cmp::<[u8; 16]>(), vstd::laws_cmp::obeys_cmp_concrete_eq::<[u8; 16]>(),
                forall|state: &mut S, bytes: Option<usize>| #[trigger] call_requires(took, (state, bytes)),
                forall|state: &mut S, bytes: Option<usize>, out: Charged| #[trigger] call_ensures(took, (state, bytes), Ok(out))
                    ==> out.waits() == bytes,
            decreases self.live.open(), self.live.moves(),
        ))]
        loop {
            self.pass();
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost start = *self; }
            let settled = self.settled(room);
            // Fill a prefix from whichever source may name the next unsettled key.
            let mut any = false;
            let mut taken: Vec<Named> = Vec::new();
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    start.well(), self.well(), *self == (Self { live: self.live, ..start }),
                    start.reverse == old(self).reverse, start.end == old(self).end,
                    forall|t: Stored| #[trigger] start.stands(t) ==> self.stands_beside(t, taken@),
                    vstd::laws_cmp::obeys_cmp::<[u8; 16]>(), vstd::laws_cmp::obeys_cmp_concrete_eq::<[u8; 16]>(),
                    settled <= room, taken@.len() <= room - settled,
                    any ==> is_less(self.live, start.live), !any ==> self.live == start.live && taken@.len() == 0,
                    forall|state: &mut S, bytes: Option<usize>| #[trigger] call_requires(took, (state, bytes)),
                    forall|state: &mut S, bytes: Option<usize>, out: Charged| #[trigger] call_ensures(took, (state, bytes), Ok(out))
                        ==> out.waits() == bytes,
                ensures
                    !any && settled < room && self.read >= self.pages@.len()
                        ==> forall|run: int| 0 <= run < self.live.count() ==> (#[trigger] self.live.left(run)).len() == 0,
                decreases self.live.open(), self.live.moves(),
            ))]
            loop {
                if taken.len() >= room - settled { break; }
                let (run, payload, iid) = match self.live.next() {
                    Some(next) => next,
                    None => break,
                };
                let key = typed_key(self.tag, payload);
                if !may_give(self.reverse, key.as_slice(), following(self.pages.as_slice(), self.read), None, None) { break; }
                let new = !self.resolved.contains(&iid);
                let charged = match took(state, if new { Some(key.len()) } else { None }) {
                    Ok(charged) => charged,
                    Err(refusal) => return Err(refusal),
                };
                #[cfg(verus_keep_ghost)]
                proof_decl! {
                    let ghost before = *self;
                    let ghost named: Named = (key, iid);
                    let ghost some = taken@;
                }
                set_aside(&mut taken, (key, iid), new, &charged);
                self.live.advance(run, charged);
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|t: Stored| #[trigger] start.stands(t) implies self.stands_beside(t, taken@) by {
                        assert(before.stands_beside(t, some));
                        before.a_walk_stands_with_a_live_key_aside(*self, t, some, run as int, named);
                    }
                }
                any = true;
            }
            if any {
                #[cfg(verus_keep_ghost)]
                proof_decl! {
                    let ghost before = *self;
                    let ghost given = taken@;
                }
                add_names(&mut self.named, taken.as_slice());
                self.waiting.join(taken);
                #[cfg(verus_keep_ghost)]
                proof! {
                    the_rows_of_a_join(self.reverse, before.waiting.items(), given, self.waiting.items());
                    assert forall|iid: [u8; 16]| #[trigger] self.named@.contains(iid)
                        implies self.resolved@.contains(iid) || waits(self.waiting.items(), iid) by {}
                    assert forall|t: Stored| #[trigger] old(self).stands(t) implies self.stands(t) by {
                        assert(start.stands(t));
                        assert(before.stands_beside(t, given));
                        assert forall|iid: [u8; 16]| #[trigger] waits(given, iid) implies before.is_left(t, given, iid) by {}
                        before.a_walk_stands_with_the_keys_that_joined(*self, t, given, given);
                    }
                }
                continue;
            }
            #[cfg(verus_keep_ghost)]
            proof! { assert(*self == start); }
            match walk_step(settled, room, self.read < self.pages.len()) {
                WalkStep::ReadPage => {
                    let next = &self.pages[self.read];
                    let again = is_same(&next.row, &self.last_row);
                    return Ok(Turn::Page { trie: next.trie, page: next.page, again });
                }
                WalkStep::Resolve => {
                    let keys = self.give(settled);
                    return Ok(Turn::Keys(keys));
                }
                WalkStep::Drained => {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert forall|t: Stored| #[trigger] old(self).stands(t) implies self.is_done(t) by {
                            assert(self.stands(t));
                            self.a_walk_without_settled_keys_is_done(t);
                        }
                    }
                    return Ok(Turn::Drained);
                }
            }
        }
    }

    /// The settled keys, `room` of them at most, for a walk that reads no more.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(),
        ensures
            final(self).well(), final(self).reverse() == old(self).reverse(), final(self).end() == old(self).end(),
            out@.len() <= room,
            forall|t: Stored| #[trigger] old(self).stands(t) ==> final(self).stands(t)
                && gave(t, old(self).reverse(), old(self).given(), final(self).given(), out@),
    ))]
    pub fn ready(&mut self, room: usize) -> Vec<Named> {
        let count = self.settled(room);
        let out = self.give(count);
        out
    }

    /// Reads the page that [`Turn::Page`] named: asks each of its `rows` for the key it names, then leaves the page.
    /// `nominee` may leave out a row whose identity was given out.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            old(self).well(),
            old(self).unread() is Some,
            forall|state: &mut S, row: usize| #[trigger] call_requires(nominee, (state, row, old(self).given_set())),
        ensures
            final(self).reverse() == old(self).reverse(), final(self).end() == old(self).end(),
            final(self).given() == old(self).given(),
            out is Ok ==> final(self).well()
                && final(self).last_row() == if old(self).unread()->Some_0.row is Some { old(self).unread()->Some_0.row } else { old(self).last_row() },
            forall|t: Stored| #[trigger] old(self).stands(t)
                && tells_page::<S, E, F>(nominee, old(self).given_set(), rows, t, old(self).unread()->Some_0)
                ==> out is Ok ==> final(self).stands(t),
    ))]
    pub fn read_page<S, E, F: Fn(&mut S, usize, &BTreeSet<[u8; 16]>) -> Result<Option<Named>, E>>(
        &mut self, rows: usize, state: &mut S, nominee: F,
    ) -> Result<(), E> {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = *self; }
        let found = match nominated(rows, &self.resolved, state, nominee) {
            Ok(found) => found,
            Err(refusal) => return Err(refusal),
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost given = found@; }
        add_names(&mut self.named, found.as_slice());
        self.waiting.join(found);
        let row = self.pages[self.read].row;
        let _ = self.pages.len();
        if row.is_some() { self.last_row = row; }
        self.read += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            let (none, resolved, read) = (Seq::<Named>::empty(), before.given_set(), before.read as int);
            let page = before.pages@[read];
            the_rows_of_a_join(self.reverse, before.waiting.items(), given, self.waiting.items());
            assert forall|iid: [u8; 16]| #[trigger] self.named@.contains(iid)
                implies self.resolved@.contains(iid) || waits(self.waiting.items(), iid) by {}
            assert forall|t: Stored| #[trigger] before.stands(t)
                && tells_page::<S, E, F>(nominee, resolved, rows, t, page)
                implies self.stands(t) by {
                assert forall|k: int| 0 <= k < given.len()
                    implies (t.key)((#[trigger] given[k]).1) == given[k].0@ && page_holds(t, page, given[k].1) by {
                    assert(is_answer::<S, E, F>(nominee, resolved, given[k]));
                }
                assert forall|iid: [u8; 16]| #[trigger] waits(given, iid) implies before.is_left(t, none, iid) by {
                    let k = choose|k: int| 0 <= k < given.len() && (#[trigger] given[k]).1 == iid;
                    assert(page_holds(t, before.pages@[read], iid));
                }
                assert forall|p: int, iid: [u8; 16]| before.read <= p < self.read && #[trigger] page_holds(t, before.pages@[p], iid)
                    implies before.resolved@.contains(iid) || waits(given, iid) by {
                    assert(page_holds(t, page, iid));
                    if !before.resolved@.contains(iid) {
                        let row = choose|row: usize| row < rows && #[trigger] tells_row::<S, E, F>(nominee, resolved, row, iid);
                        assert(row_is_listed::<S, E, F>(nominee, resolved, row, given));
                    }
                }
                before.a_walk_stands_with_the_keys_that_joined(*self, t, none, given);
            }
        }
        Ok(())
    }

    /// Notes the keys of rows that show nothing. One that every page left unread and every live key comes after can end a
    /// page of rows (`a_key_that_shows_nothing_ends_a_page`).
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).well(),
        ensures
            final(self).well(), final(self).reverse() == old(self).reverse(), final(self).end() == old(self).end(),
            final(self).given() == old(self).given(),
            final(self).passed() == old(self).passed()
                || (final(self).passed() matches Some(key) && final(self).settles(key)),
            forall|k: int| 0 <= k < keys@.len() && #[trigger] final(self).settles(keys@[k]@)
                ==> (final(self).passed() matches Some(key) && !comes(final(self).reverse(), key, keys@[k]@)),
            forall|t: Stored| #[trigger] old(self).stands(t)
                && (forall|k: int| 0 <= k < keys@.len() ==> is_typed(t, (#[trigger] keys@[k])@))
                ==> final(self).stands(t),
    ))]
    pub fn pass_over(&mut self, keys: Vec<Vec<u8>>) {
        self.pass();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost start = *self;
            let ghost all = keys@;
        }
        let mut rest = keys;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                start.well(), *self == (Self { passed: self.passed, ..start }), all == keys@,
                rest@.len() <= all.len(), rest@ == all.take(rest@.len() as int),
                self.passed == start.passed || exists|k: int| 0 <= k < all.len() && self.passed == Some(#[trigger] all[k]),
                self.passed == start.passed || (self.passed matches Some(key) && start.settles(key@)),
                forall|k: int| rest@.len() <= k < all.len() && start.settles((#[trigger] all[k])@)
                    ==> (self.passed matches Some(key) && !comes(start.reverse, key@, all[k]@)),
            ensures rest@.len() == 0,
            decreases rest@.len(),
        ))]
        loop {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost n = rest@.len() - 1;
                let ghost held = self.passed;
            }
            let key = match rest.pop() {
                Some(key) => key,
                None => break,
            };
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost given = key@; }
            let settled = self.may_give(key.as_slice());
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(key == all[n]);
                assert(rest@ =~= all.take(n));
                assert(self.settles(given) == start.settles(given));
            }
            let further = match &self.passed {
                Some(passed) => precedes(self.reverse, passed.as_slice(), key.as_slice()),
                None => true,
            };
            if settled && further { self.passed = Some(key); }
            #[cfg(verus_keep_ghost)]
            proof! {
                no_key_leads_itself(start.reverse, given);
                if settled && further { assert(self.passed == Some(all[n])); }
                assert forall|k: int| rest@.len() <= k < all.len() && start.settles((#[trigger] all[k])@)
                    implies (self.passed matches Some(key) && !comes(start.reverse, key@, all[k]@)) by {
                    if k > n && settled && further {
                        let first = held->Some_0@;
                        if comes(start.reverse, given, all[k]@) {
                            lex::order(given, all[k]@);
                            comes_before_what_does_not(start.reverse, first, given, all[k]@);
                        }
                    }
                }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|key: Seq<u8>| #[trigger] self.settles(key) == start.settles(key) by {}
            let none = Seq::<Named>::empty();
            assert forall|t: Stored| #[trigger] old(self).stands(t)
                && (forall|k: int| 0 <= k < all.len() ==> is_typed(t, (#[trigger] all[k])@))
                implies self.stands(t) by {
                assert(start.stands(t));
                assert forall|iid: [u8; 16]| #[trigger] self.is_left(t, none, iid) == start.is_left(t, none, iid) by {}
                if self.passed != start.passed {
                    let k = choose|k: int| 0 <= k < all.len() && self.passed == Some(#[trigger] all[k]);
                    assert(is_typed(t, all[k]@));
                }
                assert(self.stands(t));
            }
        }
    }

    /// The furthest key passed over, for a walk that gave none out. There is none while a waiting key is settled, since that
    /// one goes first.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(),
        ensures
            final(self).well(), final(self).reverse() == old(self).reverse(), final(self).given() == old(self).given(),
            forall|t: Stored| #[trigger] old(self).stands(t) ==> final(self).stands(t)
                && (out matches Some(key) ==> forall|iid: [u8; 16]| #[trigger] (t.stored)(iid)
                    ==> final(self).given().contains(iid) || comes(final(self).reverse(), key@, (t.key)(iid))),
    ))]
    pub fn take_passed(&mut self) -> Option<Vec<u8>> {
        if self.settled(1) > 0 { return None; }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = *self; }
        let mut passed = None;
        std::mem::swap(&mut self.passed, &mut passed);
        let key = match passed {
            Some(key) => key,
            None => return None,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            let none = Seq::<Named>::empty();
            assert(self.pages@ == before.pages@ && self.read == before.read && self.live == before.live
                && self.end == before.end && self.reverse == before.reverse);
            assert forall|key: Seq<u8>| #[trigger] self.settles(key) == before.settles(key) by {}
            assert forall|t: Stored| #[trigger] before.stands(t) implies self.stands(t) by {
                assert forall|iid: [u8; 16]| #[trigger] self.is_left(t, none, iid) == before.is_left(t, none, iid) by {}
                assert(self.stands(t));
            }
        }
        if !self.may_give(key.as_slice()) { return None; }
        #[cfg(verus_keep_ghost)]
        proof! {
            let (none, items, reverse) = (Seq::<Named>::empty(), before.waiting.items(), before.reverse);
            assert forall|t: Stored| #[trigger] before.stands(t)
                implies forall|iid: [u8; 16]| #[trigger] (t.stored)(iid)
                    ==> self.given().contains(iid) || comes(reverse, key@, (t.key)(iid)) by {
                assert forall|iid: [u8; 16]| #[trigger] (t.stored)(iid)
                    implies self.given().contains(iid) || comes(reverse, key@, (t.key)(iid)) by {
                    assert(before.resolved@.contains(iid) || before.is_left(t, none, iid) || before.is_past(t, iid));
                    if before.unmet(t, iid) {
                        before.a_settled_key_comes_first(t, key@, iid);
                    } else if waits(items, iid) {
                        let i = choose|i: int| 0 <= i < items.len() && (#[trigger] items[i]).1 == iid;
                        let last = items.len() - 1;
                        assert((t.key)(items[i].1) == items[i].0@ && (t.key)(items[last].1) == items[last].0@);
                        if !comes(reverse, key@, items[last].0@) {
                            before.a_key_up_to_a_settled_one_is_settled(t, key@, items[last].0@);
                        }
                        if i < last {
                            assert(near_list::leads(ahead(reverse), items[last], items[i]));
                            the_nearer_key_comes_first(t, reverse, items[last], items[i]);
                            lex::order(items[last].0@, items[i].0@);
                            comes_before_what_does_not(reverse, key@, items[last].0@, items[i].0@);
                        }
                    } else if before.is_past(t, iid) {
                        comes_before_what_does_not(reverse, key@, before.end->Some_0@, (t.key)(iid));
                    }
                }
            }
        }
        Some(key)
    }

    /// Gives up the last waiting keys once there are twice as many as `keep`. A later walk that starts after a key given
    /// out before them finds them again (`a_walk_that_gives_keys_up_is_sound_before_them`).
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(),
        ensures
            final(self).well(), final(self).reverse() == old(self).reverse(), final(self).given() == old(self).given(),
            out.keys + final(self).waits() == old(self).waits(),
            old(self).waits() > 0 ==> final(self).waits() > 0,
            out.keys == 0 ==> final(self).end() == old(self).end(),
            forall|t: Stored| #[trigger] old(self).stands(t) ==> final(self).stands(t),
    ))]
    pub fn shed(&mut self, keep: usize) -> Shed {
        if self.waiting.len() / 2 < keep { return Shed { keys: 0, bytes: 0 }; }
        #[cfg(verus_keep_ghost)]
        proof! {
            broadcast use lemma_btree_set_remove_ensures_if_obeys_cmp_concrete_eq;
            arrays_are_ordered::<16>();
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = *self; }
        let mut rest = self.waiting.give_up(if keep == 0 { 1 } else { keep });
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost start = *self;
            let ghost gone = rest@;
            let ghost all = before.waiting.items();
            let ghost kept = start.waiting.items();
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.len() == gone.len() + kept.len());
            assert(gone.take(gone.len() as int) =~= gone);
            assert forall|iid: [u8; 16]| #[trigger] waits(all, iid) == (waits(gone, iid) || waits(kept, iid)) by {
                if waits(all, iid) {
                    let i = choose|i: int| 0 <= i < all.len() && (#[trigger] all[i]).1 == iid;
                    if i < gone.len() { assert(gone[i] == all[i]); } else { assert(kept[i - gone.len()] == all[i]); }
                }
                if waits(gone, iid) {
                    let i = choose|i: int| 0 <= i < gone.len() && (#[trigger] gone[i]).1 == iid;
                    assert(all[i].1 == iid);
                }
                if waits(kept, iid) {
                    let i = choose|i: int| 0 <= i < kept.len() && (#[trigger] kept[i]).1 == iid;
                    assert(all[gone.len() + i].1 == iid);
                }
            }
        }
        let keys = rest.len();
        let mut bytes = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                vstd::laws_cmp::obeys_cmp::<[u8; 16]>(), vstd::laws_cmp::obeys_cmp_concrete_eq::<[u8; 16]>(),
                *self == (Self { named: self.named, end: self.end, ..start }), start.end == before.end,
                kept == start.waiting.items(),
                rest@.len() <= gone.len(), rest@ == gone.take(rest@.len() as int), btree_set_inv(&self.named),
                forall|iid: [u8; 16]| #[trigger] self.named@.contains(iid)
                    ==> start.resolved@.contains(iid) || waits(kept, iid) || waits(rest@, iid),
                before.end is Some ==> self.end is Some,
                forall|key: Seq<u8>| before.end is Some && !#[trigger] comes(start.reverse, key, before.end->Some_0@)
                    ==> !comes(start.reverse, key, self.end->Some_0@),
                rest@.len() < gone.len() ==> self.end is Some,
                forall|k: int| rest@.len() <= k < gone.len()
                    ==> (self.end matches Some(end) && !comes(start.reverse, (#[trigger] gone[k]).0@, end@)),
                self.end == before.end || exists|k: int| 0 <= k < gone.len() && self.end->Some_0@ == (#[trigger] gone[k]).0@,
                rest@.len() == gone.len() ==> self.end == before.end,
            ensures rest@.len() == 0,
            decreases rest@.len(),
        ))]
        loop {
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost n = rest@.len() - 1;
                let ghost first = self.end;
                let ghost some = rest@;
                let ghost names = self.named@;
            }
            let (key, iid) = match rest.pop() {
                Some(named) => named,
                None => {
                    #[cfg(verus_keep_ghost)]
                    proof! { assert(rest@ == some); }
                    break;
                }
            };
            #[cfg(verus_keep_ghost)]
            proof! { assert(gone[n] == (key, iid)); }
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost given = key@; }
            self.named.remove(&iid);
            bytes = bytes.saturating_add(key.len());
            let nearer = match &self.end {
                Some(end) => precedes(self.reverse, key.as_slice(), end.as_slice()),
                None => true,
            };
            if nearer { self.end = Some(key); }
            #[cfg(verus_keep_ghost)]
            proof! {
                let reverse = start.reverse;
                assert(rest@ =~= gone.take(n));
                assert forall|other: [u8; 16]| #[trigger] self.named@.contains(other)
                    implies start.resolved@.contains(other) || waits(kept, other) || waits(rest@, other) by {
                    assert(names.contains(other) && other != iid);
                    if waits(some, other) {
                        let i = choose|i: int| 0 <= i < some.len() && (#[trigger] some[i]).1 == other;
                        assert(i != n);
                        assert(rest@[i].1 == other);
                    }
                }
                no_key_leads_itself(reverse, given);
                if nearer && first is Some {
                    let held = first->Some_0@;
                    assert forall|key: Seq<u8>| !comes(reverse, key, held) implies !#[trigger] comes(reverse, key, given) by {
                        if comes(reverse, key, given) {
                            lex::order(given, key);
                            no_later_than_what_comes(reverse, key, given, held);
                        }
                    }
                }
                assert forall|k: int| rest@.len() <= k < gone.len()
                    implies self.end is Some && !comes(reverse, (#[trigger] gone[k]).0@, self.end->Some_0@) by {}
                if nearer { assert(self.end->Some_0@ == gone[n].0@); }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let (none, reverse) = (Seq::<Named>::empty(), before.reverse);
            assert forall|iid: [u8; 16]| #[trigger] self.named@.contains(iid)
                implies self.resolved@.contains(iid) || waits(kept, iid) by {}
            assert forall|t: Stored| #[trigger] before.stands(t) implies self.stands(t) by {
                assert forall|i: int| 0 <= i < kept.len() implies (t.key)((#[trigger] kept[i]).1) == kept[i].0@ by {
                    assert(all[gone.len() + i] == kept[i]);
                }
                assert forall|iid: [u8; 16]| #[trigger] self.unmet(t, iid) == before.unmet(t, iid) by {}
                assert forall|a: [u8; 16], b: [u8; 16]| #[trigger] self.resolved@.contains(a) && #[trigger] self.is_left(t, none, b)
                    implies comes(reverse, (t.key)(a), (t.key)(b)) by {
                    assert(waits(all, b) == (waits(gone, b) || waits(kept, b)));
                    assert(before.is_left(t, none, b));
                }
                assert forall|iid: [u8; 16]| #[trigger] (t.stored)(iid)
                    implies self.resolved@.contains(iid) || self.is_left(t, none, iid) || self.is_past(t, iid) by {
                    assert(before.resolved@.contains(iid) || before.is_left(t, none, iid) || before.is_past(t, iid));
                    assert(waits(all, iid) == (waits(gone, iid) || waits(kept, iid)));
                    if waits(gone, iid) {
                        let k = choose|k: int| 0 <= k < gone.len() && (#[trigger] gone[k]).1 == iid;
                        assert(all[k] == gone[k]);
                        assert((t.key)(all[k].1) == all[k].0@);
                    }
                }
                if self.end is Some && self.end != before.end {
                    let k = choose|k: int| 0 <= k < gone.len() && self.end->Some_0@ == (#[trigger] gone[k]).0@;
                    assert(all[k] == gone[k]);
                    assert((t.key)(all[k].1) == all[k].0@);
                    assert(before.is_left(t, none, all[k].1));
                }
                assert(self.stands(t));
            }
        }
        Shed { keys, bytes }
    }

    /// No page, live key or waiting key is left. A page handed to a prefetch is still unread.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            out ==> forall|t: Stored, iid: [u8; 16]| #[trigger] self.stands(t) && #[trigger] (t.stored)(iid)
                ==> self.given().contains(iid),
    ))]
    pub fn exhausted(&self) -> bool {
        if self.end.is_some() || self.read < self.pages.len() || self.waiting.len() > 0 || self.live.next().is_some() { return false; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|t: Stored, iid: [u8; 16]| #[trigger] self.stands(t) && #[trigger] (t.stored)(iid)
                implies self.given().contains(iid) by {
                self.a_walk_without_settled_keys_is_done(t);
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TAG: u8 = 7;

    fn iid(n: u8) -> [u8; 16] { [n; 16] }

    /// Walks `live` and `pages`, whose keys are single bytes, and answers the keys in the order given out.
    fn walked(reverse: bool, room: usize, live: &[&[u8]], pages: &[&[u8]]) -> Vec<u8> {
        let runs = live.iter().map(|run| {
            let mut keys: Vec<LiveKey<'_>> = run.chunks(1).map(|key| (key, iid(key[0]))).collect();
            keys.sort();
            if reverse { keys.reverse(); }
            keys.into_iter()
        }).collect();
        let bounded = pages.iter().enumerate().map(|(at, keys)| {
            let (least, most) = (*keys.iter().min().unwrap(), *keys.iter().max().unwrap());
            NominationPage { trie: 0, page: at, keys: Some((vec![least], vec![most])), row: (least == most).then(|| iid(least)) }
        }).collect();
        let mut walk = RangeWalk::new(reverse, TAG, runs, Vec::new(), bounded);
        let mut out = Vec::new();
        loop {
            match walk.turn(room, &mut (), |_, waits| Ok::<_, ()>(Charged::of(waits))).unwrap() {
                Turn::Page { page, .. } => walk.read_page(pages[page].len(), &mut (), |_, row, given| {
                    let key = pages[page][row];
                    Ok::<_, ()>((!given.contains(&iid(key))).then(|| (vec![TAG, key], iid(key))))
                }).unwrap(),
                Turn::Keys(batch) => out.extend(batch.into_iter().map(|(key, _)| key[1])),
                Turn::Drained => break,
            }
        }
        assert!(walk.exhausted());
        out
    }

    #[test]
    fn a_new_walk_knows_the_collected_keys_before_reading_any_page() {
        let pages = vec![NominationPage { trie: 1, page: 0, keys: None, row: Some(iid(4)) }];
        let keys = vec![(vec![TAG, 4], iid(4)), (vec![TAG, 4], iid(4))];
        let walk = RangeWalk::new(false, TAG, Vec::<std::iter::Empty<_>>::new(), keys, pages);
        assert!(walk.untouched());
        assert_eq!(walk.at(), 0);
        assert!(walk.is_named(walk.pages().first().unwrap()));
    }

    #[test]
    fn a_walk_that_gives_keys_up_ends_before_the_first_of_them() {
        for reverse in [false, true] {
            let pages = (0..3).map(|page| NominationPage { trie: 0, page, keys: Some((vec![1], vec![9])), row: None }).collect();
            let mut walk = RangeWalk::new(reverse, TAG, Vec::<std::iter::Empty<_>>::new(), Vec::new(), pages);
            let mut out = Vec::new();
            for page in 0..3u8 {
                let keys: Vec<u8> = (1..=9).filter(|key| key % 3 == page).collect();
                walk.read_page(keys.len(), &mut (), |_, row, _| Ok::<_, ()>(Some((vec![TAG, keys[row]], iid(keys[row]))))).unwrap();
                if page < 2 { assert!(walk.ready(9).is_empty()); }
                let Shed { keys, bytes } = walk.shed(2);
                assert_eq!(bytes, keys * 2);
            }
            out.extend(walk.ready(9).into_iter().map(|(key, _)| key[1]));
            let mut expected: Vec<u8> = (1..=9).collect();
            if reverse { expected.reverse(); }
            assert!(!out.is_empty() && out.len() < 9);
            assert_eq!(out, expected[..out.len()], "reverse {reverse}");
            assert!(!walk.exhausted(), "the keys given up are left");
        }
    }

    #[test]
    fn a_key_passed_over_ends_a_page_only_before_every_unread_page() {
        let page = |page, least, most| NominationPage { trie: 0, page, keys: Some((vec![least], vec![most])), row: None };
        let mut walk = RangeWalk::new(
            false, TAG, Vec::<std::iter::Empty<_>>::new(), Vec::new(), vec![page(0, 1, 6), page(1, 4, 9)],
        );
        walk.read_page(0, &mut (), |_, _, _| Ok::<_, ()>(None)).unwrap();
        walk.pass_over([1, 3, 2, 4, 6].map(|key| vec![TAG, key]).to_vec());
        assert_eq!(walk.take_passed(), Some(vec![TAG, 3]));
        assert_eq!(walk.take_passed(), None);
    }

    #[test]
    fn a_page_of_one_row_is_read_only_until_the_row_is_named() {
        for hot in [1u8, 5, 9] {
            for reverse in [false, true] {
                let mut pages = vec![NominationPage { trie: 0, page: 0, keys: Some((vec![1], vec![9])), row: None }];
                pages.extend((1..=10_000).map(|page| NominationPage { trie: 0, page, keys: Some((vec![hot], vec![hot])), row: Some(iid(hot)) }));
                let mut walk = RangeWalk::new(reverse, TAG, Vec::<std::iter::Empty<_>>::new(), Vec::new(), pages);
                let (mut read, mut out) = (Vec::new(), Vec::new());
                loop {
                    match walk.turn(4, &mut (), |_, waits| Ok::<_, ()>(Charged::of(waits))).unwrap() {
                        Turn::Page { page, again, .. } => {
                            // The first page of the hot row holds only versions that the read does not admit.
                            let hidden = page == 1;
                            let keys: Vec<u8> = if page == 0 { (1..=9).filter(|key| *key != hot).collect() } else { vec![hot] };
                            read.push((page, again));
                            walk.read_page(keys.len(), &mut (), |_, row, _| {
                                Ok::<_, ()>((!hidden).then(|| (vec![TAG, keys[row]], iid(keys[row]))))
                            }).unwrap();
                        }
                        Turn::Keys(batch) => out.extend(batch.into_iter().map(|(key, _)| key[1])),
                        Turn::Drained => break,
                    }
                }
                read.sort_unstable();
                assert_eq!(read, [(0, false), (1, false), (2, true)], "hot {hot}, reverse {reverse}");
                let keys = if reverse { (1..=9).rev().collect::<Vec<u8>>() } else { (1..=9).collect() };
                assert_eq!(out, keys);
                assert!(walk.exhausted());
            }
        }
    }

    #[test]
    fn a_walk_gives_out_every_key_once_and_in_order_whichever_source_holds_it() {
        let live: &[&[u8]] = &[&[3, 9, 40], &[4, 9, 41]];
        let pages: &[&[u8]] = &[&[20, 30, 9], &[5, 6], &[6, 22], &[50]];
        let mut keys: Vec<u8> = live.iter().chain(pages).flat_map(|keys| keys.iter().copied()).collect();
        keys.sort();
        keys.dedup();
        for room in [1, 2, 3, 100] {
            assert_eq!(walked(false, room, live, pages), keys, "room {room}");
            assert_eq!(walked(true, room, live, pages), keys.iter().rev().copied().collect::<Vec<_>>(), "room {room}");
        }
        assert_eq!(walked(false, 2, &[], pages), [5, 6, 9, 20, 22, 30, 50]);
        assert_eq!(walked(false, 2, live, &[]), [3, 4, 9, 40, 41]);
        assert!(walked(false, 2, &[], &[]).is_empty());
    }
}
