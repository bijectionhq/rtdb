//! Between which ids the rows of a page or of a scan task lie. A scan skips a page by it. The Verus area is `page_range`.

#![allow(unexpected_cfgs)]

use rtdb_format::iid_native::before;
use rtdb_storage_encoding::id::Iid;
#[cfg(verus_keep_ghost)]
use rtdb_scalar::lex;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct PageRange { pub lower: Iid, pub upper: Iid }

#[cfg(verus_keep_ghost)]
verus! {

/// `lower <= id <= upper`.
pub open spec fn between(lower: Iid, id: Seq<u8>, upper: Iid) -> bool { !lex::before(id, lower.0@) && !lex::before(upper.0@, id) }

impl PageRange {
    pub open spec fn holds(self, id: Seq<u8>) -> bool { between(self.lower, id, self.upper) }
}

/// An id is not below the later of two lower ends exactly when it is below neither.
proof fn later_end(one: Seq<u8>, other: Seq<u8>, id: Seq<u8>)
    ensures !lex::before(id, if lex::before(one, other) { other } else { one }) == (!lex::before(id, one) && !lex::before(id, other)),
{
    lex::order(one, other);
    if lex::before(one, other) {
        if !lex::before(id, other) { lex::chained(one, other, id); }
    } else if !lex::before(id, one) {
        lex::chained(other, one, id);
    }
}

/// An id is not above the earlier of two upper ends exactly when it is above neither.
proof fn earlier_end(one: Seq<u8>, other: Seq<u8>, id: Seq<u8>)
    ensures !lex::before(if lex::before(other, one) { other } else { one }, id) == (!lex::before(one, id) && !lex::before(other, id)),
{
    lex::order(one, other);
    if lex::before(other, one) {
        if !lex::before(other, id) { lex::chained(id, other, one); }
    } else if !lex::before(one, id) {
        lex::chained(id, one, other);
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PageRange {
    /// The part of the range within `scope`. Its ends are inverted where the two have no id in common.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        scope is None ==> out == self,
        scope is Some ==> forall|id: Seq<u8>| #[trigger] out.holds(id) == (self.holds(id) && between(scope->Some_0.0, id, scope->Some_0.1)),
    ))]
    pub(crate) fn confined(self, scope: Option<(Iid, Iid)>) -> Self {
        match scope {
            None => self,
            Some((first, last)) => {
                let out = Self {
                    lower: if before(&self.lower.0, &first.0) { first } else { self.lower },
                    upper: if before(&last.0, &self.upper.0) { last } else { self.upper },
                };
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|id: Seq<u8>| #[trigger] out.holds(id) == (self.holds(id) && between(first, id, last)) by {
                        later_end(self.lower.0@, first.0@, id);
                        earlier_end(self.upper.0@, last.0@, id);
                    }
                }
                out
            }
        }
    }

    /// Whether the two may have an id in common.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (!lex::before(other.upper.0@, self.lower.0@) && !lex::before(self.upper.0@, other.lower.0@)),
        !out ==> forall|id: Seq<u8>| #[trigger] self.holds(id) ==> !other.holds(id),
    ))]
    pub(crate) fn intersects(self, other: Self) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|id: Seq<u8>| #[trigger] self.holds(id) && other.holds(id) implies
                !lex::before(other.upper.0@, self.lower.0@) && !lex::before(self.upper.0@, other.lower.0@) by {
                lex::chained(self.lower.0@, id, other.upper.0@);
                lex::chained(other.lower.0@, id, self.upper.0@);
            }
        }
        !before(&other.upper.0, &self.lower.0) && !before(&self.upper.0, &other.lower.0)
    }

    /// Whether every id of `other` is one of this range.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (!lex::before(other.lower.0@, self.lower.0@) && !lex::before(self.upper.0@, other.upper.0@)),
        out ==> forall|id: Seq<u8>| #[trigger] other.holds(id) ==> self.holds(id),
    ))]
    pub(crate) fn contains(self, other: Self) -> bool {
        let out = !before(&other.lower.0, &self.lower.0) && !before(&self.upper.0, &other.upper.0);
        #[cfg(verus_keep_ghost)]
        proof! {
            if out {
                assert forall|id: Seq<u8>| #[trigger] other.holds(id) implies self.holds(id) by {
                    lex::chained(self.lower.0@, other.lower.0@, id);
                    lex::chained(id, other.upper.0@, self.upper.0@);
                }
            }
        }
        out
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// A page `ranges[page]` may hold an id of `part`.
pub open spec fn meets(ranges: Seq<PageRange>, part: PageRange) -> spec_fn(usize) -> bool {
    |page: usize| !lex::before(part.upper.0@, ranges[page as int].lower.0@) && !lex::before(ranges[page as int].upper.0@, part.lower.0@)
}

/// A page of a task that holds an id of a part of the task is one of the pages of the part.
pub proof fn a_part_has_each_page_of_its_ids(ranges: Seq<PageRange>, pages: Seq<usize>, part: PageRange, at: int, id: Seq<u8>)
    requires 0 <= at < pages.len(), ranges[pages[at] as int].holds(id), part.holds(id),
    ensures pages.filter(meets(ranges, part)).contains(pages[at]),
{
    let page = ranges[pages[at] as int];
    lex::chained(page.lower.0@, id, part.upper.0@);
    lex::chained(part.lower.0@, id, page.upper.0@);
    assert(meets(ranges, part)(pages[at]));
    pages.lemma_filter_contains(meets(ranges, part), at);
}

}

/// Adds to `into` the pages of a task that may hold an id of one of its parts, in their order.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        old(into)@.len() == 0,
        forall|i: int| 0 <= i < pages@.len() ==> (#[trigger] pages@[i]) < ranges@.len(),
    ensures final(into)@ == pages@.filter(meets(ranges@, part)),
))]
pub(crate) fn pages_of_part(ranges: &[PageRange], pages: &[usize], part: PageRange, into: &mut Vec<usize>) {
    let mut at = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(Seq::filter);
        assert(into@ =~= pages@.take(0).filter(meets(ranges@, part)));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= pages@.len(),
            forall|i: int| 0 <= i < pages@.len() ==> (#[trigger] pages@[i]) < ranges@.len(),
            into@ == pages@.take(at as int).filter(meets(ranges@, part)),
        decreases pages@.len() - at,
    ))]
    while at < pages.len() {
        let page = pages[at];
        if ranges[page].intersects(part) { into.push(page); }
        #[cfg(verus_keep_ghost)]
        proof! {
            pages@.take(at as int).lemma_filter_push(page, meets(ranges@, part));
            assert(pages@.take(at + 1) =~= pages@.take(at as int).push(page));
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(pages@.take(at as int) =~= pages@); }
}

#[test]
fn a_range_meets_and_holds_what_lies_between_its_ends() {
    let range = |lower, upper| PageRange { lower: Iid([lower; 16]), upper: Iid([upper; 16]) };
    assert_eq!(range(2, 6).confined(None), range(2, 6));
    assert_eq!(range(2, 6).confined(Some((Iid([4; 16]), Iid([9; 16])))), range(4, 6));
    assert_eq!(range(2, 6).confined(Some((Iid([7; 16]), Iid([9; 16])))), range(7, 6));
    assert!(range(2, 6).intersects(range(6, 9)) && !range(2, 6).intersects(range(7, 9)));
    let mut pages = Vec::new();
    pages_of_part(&[range(2, 6), range(1, 3), range(6, 6), range(0, 9)], &[3, 0, 1, 2], range(4, 6), &mut pages);
    assert_eq!(pages, [3, 0, 2]);
    assert!(range(2, 6).contains(range(2, 6)) && !range(2, 6).contains(range(2, 7)) && !range(2, 6).contains(range(1, 6)));
}
