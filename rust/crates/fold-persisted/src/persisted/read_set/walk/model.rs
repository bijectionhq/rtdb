//! Stored rows, source coverage and the invariants of a range walk.
//! Definitions restricted to the walk stay visible to its transition proofs.

use super::*;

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

pub open(super) spec fn page_holds(t: Stored, page: NominationPage, iid: [u8; 16]) -> bool { (t.on)(page.trie, page.page, iid) }

/// The bounds and the one row of a page say the truth. Bounds are kept only where all keys of the range have one tag.
pub open(super) spec fn page_is_true(t: Stored, page: NominationPage) -> bool {
    &&& page.keys is Some ==> t.tag is Some
    &&& forall|iid: [u8; 16]| #[trigger] page_holds(t, page, iid) ==> {
        &&& page.keys matches Some(ends) ==> encloses((ends.0@, ends.1@), body_of((t.key)(iid)))
        &&& page.row matches Some(row) ==> iid == row
    }
}

/// A live key is that of the row it names.
pub open(super) spec fn live_is_true(t: Stored, tag: u8, key: LiveKey<'_>) -> bool {
    t.tag == Some(tag) && (t.key)(key.1) == tagged(tag, key.0@)
}

/// Each listed key is that of the row beside it.
pub open spec fn keyed(t: Stored, rows: Seq<Named>) -> bool {
    forall|i: int| 0 <= i < rows.len() ==> (t.key)((#[trigger] rows[i]).1) == rows[i].0@
}

pub open(super) spec fn pages_hold(t: Stored, pages: Seq<NominationPage>, from: int, iid: [u8; 16]) -> bool {
    exists|p: int| from <= p < pages.len() && #[trigger] page_holds(t, pages[p], iid)
}

#[verifier::prophetic]
pub open(super) spec fn runs_hold<'k, L: Iterator<Item = LiveKey<'k>>>(live: LiveRuns<'k, L>, iid: [u8; 16]) -> bool {
    exists|run: int, i: int| 0 <= run < live.count() && 0 <= i < live.left(run).len() && (#[trigger] live.left(run)[i]).1 == iid
}

/// The initial sources agree with the store and cover every row of the range.
#[verifier::prophetic]
pub open(super) spec fn sources_cover<'k, L: Iterator<Item = LiveKey<'k>>>(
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
pub open(super) spec fn is_following(pages: Seq<NominationPage>, read: int, following: Option<Option<Ends<'_>>>) -> bool {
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
pub open(super) spec fn tells_row<S, E, F: Fn(&mut S, usize, &BTreeSet<[u8; 16]>) -> Result<Option<Named>, E>>(
    nominee: F, given: &BTreeSet<[u8; 16]>, row: usize, iid: [u8; 16],
) -> bool {
    forall|state: &mut S, out: Option<Named>| #[trigger] call_ensures(nominee, (state, row, given), Ok(out))
        ==> (out matches Some(named) && named.1 == iid)
}

/// What `nominee` has to say of `page` and its `rows` rows: only rows that the page holds, each with its key, and each of them
/// at some row of the page, or it was given out.
#[verifier::prophetic]
pub open(super) spec fn tells_page<S, E, F: Fn(&mut S, usize, &BTreeSet<[u8; 16]>) -> Result<Option<Named>, E>>(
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
pub open(super) spec fn are_answers<S, E, F: Fn(&mut S, usize, &BTreeSet<[u8; 16]>) -> Result<Option<Named>, E>>(
    nominee: F, given: &BTreeSet<[u8; 16]>, found: Seq<Named>,
) -> bool {
    forall|k: int| 0 <= k < found.len() ==> #[trigger] is_answer::<S, E, F>(nominee, given, found[k])
}

#[verifier::prophetic]
pub open(super) spec fn is_answer<S, E, F: Fn(&mut S, usize, &BTreeSet<[u8; 16]>) -> Result<Option<Named>, E>>(
    nominee: F, given: &BTreeSet<[u8; 16]>, named: Named,
) -> bool {
    exists|state: &mut S, row: usize| #[trigger] call_ensures(nominee, (state, row, given), Ok(Some(named)))
}

impl<'k, L: Iterator<Item = LiveKey<'k>>> RangeWalk<'k, L> {
    pub open(super) spec fn reverse(self) -> bool { self.reverse }

    /// The rows given out.
    pub open(super) spec fn given(self) -> Set<[u8; 16]> { self.resolved@ }

    pub open(super) spec fn given_set(&self) -> &BTreeSet<[u8; 16]> { &self.resolved }

    pub open(super) spec fn end(self) -> Option<Seq<u8>> { match self.end { Some(end) => Some(end@), None => None } }

    /// The pages in the order in which the walk reads them, and the place of the first unread one.
    pub open(super) spec fn listed(self) -> Seq<NominationPage> { self.pages@ }

    pub open(super) spec fn place(self) -> nat { self.read as nat }

    pub open spec fn unread(self) -> Option<NominationPage> {
        if self.place() < self.listed().len() { Some(self.listed()[self.place() as int]) } else { None }
    }

    pub open(super) spec fn passed(self) -> Option<Seq<u8>> { match self.passed { Some(key) => Some(key@), None => None } }

    /// The one row of the last such page that was read.
    pub open(super) spec fn last_row(self) -> Option<[u8; 16]> { self.last_row }

    /// How many keys wait.
    pub open(super) spec fn waits(self) -> nat { self.waiting.items().len() }

    /// The row was given out, or its key waits.
    pub open(super) spec fn has_named(self, iid: [u8; 16]) -> bool { self.resolved@.contains(iid) || waits(self.waiting.items(), iid) }

    /// A page or a live run still holds the row.
    #[verifier::prophetic]
    pub(super) open spec fn unmet(self, t: Stored, iid: [u8; 16]) -> bool {
        pages_hold(t, self.pages@, self.read as int, iid) || runs_hold(self.live, iid)
    }

    /// The row has still to be given out. `aside` are live keys that were taken and do not wait yet.
    #[verifier::prophetic]
    pub(super) open spec fn is_left(self, t: Stored, aside: Seq<Named>, iid: [u8; 16]) -> bool {
        self.unmet(t, iid) || waits(self.waiting.items(), iid) || waits(aside, iid)
    }

    /// The row stands at the first key that was given up, or after it.
    pub open spec fn is_past(self, t: Stored, iid: [u8; 16]) -> bool {
        self.end() matches Some(end) && !comes(self.reverse(), (t.key)(iid), end)
    }

    /// Structural invariants of the walk that do not depend on the store.
    #[verifier::prophetic]
    pub open(super) spec fn well(self) -> bool {
        &&& self.waiting.stands() && self.waiting.reverse() == self.reverse
        &&& self.live.stands() && self.live.reverse() == self.reverse
        &&& btree_set_inv(&self.resolved) && btree_set_inv(&self.named)
        &&& self.read <= self.pages@.len()
        &&& in_turn(self.reverse, self.pages@)
        &&& forall|iid: [u8; 16]| #[trigger] self.named@.contains(iid)
            ==> self.resolved@.contains(iid) || waits(self.waiting.items(), iid)
    }

    #[verifier::prophetic]
    pub(super) open spec fn stands_beside(self, t: Stored, aside: Seq<Named>) -> bool {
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
    pub open(super) spec fn stands(self, t: Stored) -> bool { self.stands_beside(t, Seq::empty()) }

    /// The walk gave out every stored row before the first key that it gave up. Without such a key that is every row.
    pub open spec fn is_done(self, t: Stored) -> bool {
        forall|iid: [u8; 16]| #[trigger] (t.stored)(iid) ==> self.given().contains(iid) || self.is_past(t, iid)
    }

    /// No unread page and no live run can hold `key` or a key before it, and it comes before the first key that was given up.
    #[verifier::prophetic]
    pub open(super) spec fn settles(self, key: Seq<u8>) -> bool {
        &&& self.read < self.pages@.len() ==> (self.pages@[self.read as int].keys matches Some(ends)
            && trails(self.reverse, body_of(key), (ends.0@, ends.1@)))
        &&& forall|run: int, i: int| 0 <= run < self.live.count() && 0 <= i < self.live.left(run).len()
            ==> comes(self.reverse, body_of(key), (#[trigger] self.live.left(run)[i]).0@)
        &&& self.end matches Some(end) ==> comes(self.reverse, key, end@)
    }
}

}
