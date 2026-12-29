//! Rows picked from pages: each is named by its page and its place there.
//!
//! Every whole-batch operation that moves rows says which rows it takes in these words, so that its result is a statement
//! about rows and not about buffers:
//!
//! - [`run_of`]: whether the picked rows are one slice of one page, which can be lent and not copied.
//! - [`all_held`]: whether every pick names a row that is there.
//! - [`laid_out`]: the rows of one span of each page, one page after another.
//! - [`by_first_use`]: the same rows over the pages that they name, and over no other one.
//! - [`by_page`]: the rows of each page by themselves, and where each picked row stands among them.
//! - [`NullFilled`]: rows of which some are absent, over the pages and one page more that holds a null.
//! - [`place_of`]: the pages in the order in which they are first named, where a name is not a number.
//!
//! `verification/verus/picked_rows` mounts this file. Its laws say it of the rows that are read.

#![allow(unexpected_cfgs)]

use std::{collections::BTreeMap, ops::Range};

#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::btree::*};

/// A page, and a row of it.
pub type Pick = (usize, usize);

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {
    lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq,
};

/// `pick` names a row of one of `pages` pages.
pub open spec fn in_page(pick: Pick, pages: int, lengths: spec_fn(int) -> int) -> bool {
    pick.0 < pages && pick.1 < lengths(pick.0 as int)
}

pub open spec fn held(rows: Seq<Pick>, pages: int, lengths: spec_fn(int) -> int) -> bool {
    forall|i: int| 0 <= i < rows.len() ==> in_page(#[trigger] rows[i], pages, lengths)
}

/// `pick` lies `after` rows behind the row `start` of `page`.
pub open spec fn follows(pick: Pick, page: usize, start: usize, after: int) -> bool {
    pick.0 == page && pick.1 == start + after
}

/// How many rows a span has.
pub open spec fn reach(span: Range<usize>) -> int { if span.start < span.end { span.end - span.start } else { 0 } }

/// The first `count` rows of `page` from `start` on.
pub open spec fn stretch(page: int, start: int, count: int) -> Seq<Pick> {
    Seq::new(count as nat, |i: int| (page as usize, (start + i) as usize))
}

/// The rows of the first `count` spans, where a span lies in the page of its number.
#[verifier::opaque]
pub open spec fn laid(spans: Seq<Range<usize>>, count: int) -> Seq<Pick>
    decreases count,
{
    if count <= 0 { Seq::empty() }
    else { laid(spans, count - 1) + stretch(count - 1, spans[count - 1].start as int, reach(spans[count - 1])) }
}

/// `new` names the row of `old` where the page `k` is the page `pages[k]`.
pub open spec fn renamed(new: Pick, old: Pick, pages: Seq<usize>) -> bool {
    new.0 < pages.len() && pages[new.0 as int] == old.0 && new.1 == old.1
}

/// One of the first `count` picks names `page`.
pub open spec fn used(rows: Seq<Pick>, count: int, page: usize) -> bool {
    exists|i: int| 0 <= i < count && (#[trigger] rows[i]).0 == page
}

/// The map gives the place of each page in the list, and knows no other page.
spec fn slotted(slots: Map<usize, usize>, pages: Seq<usize>) -> bool {
    &&& forall|k: int| 0 <= k < pages.len() ==> slots.contains_key(#[trigger] pages[k]) && slots[pages[k]] == k
    &&& forall|page: usize| #[trigger] slots.contains_key(page) ==> slots[page] < pages.len() && pages[slots[page] as int] == page
}

proof fn pages_are_ordered()
    ensures obeys_cmp::<usize>(), obeys_cmp_concrete_eq::<usize>(),
{
    reveal(obeys_cmp);
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
    reveal(vstd::laws_cmp::obeys_cmp_ord);
    reveal(obeys_cmp_concrete_eq);
}

}

/// The page and the span of the picked rows, where they are rows of one page that follow one another.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(run) ==> {
            &&& 0 < rows@.len()
            &&& run.1.end == run.1.start + rows@.len()
            &&& forall|i: int| 0 <= i < rows@.len() ==> follows(#[trigger] rows@[i], run.0, run.1.start, i)
        },
        out is None ==> {
            ||| rows@.len() == 0
            ||| rows@[0].1 + rows@.len() > usize::MAX
            ||| exists|i: int| 0 <= i < rows@.len() && !follows(#[trigger] rows@[i], rows@[0].0, rows@[0].1, i)
        },
))]
pub fn run_of(rows: &[Pick]) -> Option<(usize, Range<usize>)> {
    if rows.len() == 0 { return None; }
    let (page, start) = (rows[0].0, rows[0].1);
    let end = match start.checked_add(rows.len()) {
        Some(end) => end,
        None => return None,
    };
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 < rows@.len(), at <= rows@.len(), end == start + rows@.len(), page == rows@[0].0, start == rows@[0].1,
            forall|i: int| 0 <= i < at ==> follows(#[trigger] rows@[i], page, start, i),
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        if rows[at].0 != page || rows[at].1 != start + at {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!follows(rows@[at as int], page, start, at as int)); }
            return None;
        }
        at += 1;
    }
    Some((page, start..end))
}

/// With one span per source, only a complete sole page can pass through unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (pages == 1 && spans@.len() > 0 && spans@[0].start == 0 && spans@[0].end == first_len),
))]
pub fn whole_source(pages: usize, first_len: usize, spans: &[Range<usize>]) -> bool {
    pages == 1 && spans.len() != 0 && spans[0].start == 0 && spans[0].end == first_len
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn within(positions: Seq<usize>, width: int) -> bool {
    forall|i: int| 0 <= i < positions.len() ==> #[trigger] positions[i] < width
}
}

/// Every requested position must exist on each page, even a page that supplies no row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == within(positions@, width as int)))]
pub fn columns_fit(positions: &[usize], width: usize) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= positions@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] positions@[i] < width,
        decreases positions@.len() - at,
    ))]
    while at < positions.len() {
        if positions[at] >= width { return false; }
        at += 1;
    }
    true
}

/// Whether every pick names a row of one of `pages` pages. `length` gives the rows of a page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(lengths): Ghost<Lengths>
    requires
        forall|page: usize| page < pages ==> #[trigger] length.requires((page,)),
        forall|page: usize, said: usize| page < pages && #[trigger] length.ensures((page,), said) ==> said == lengths(page as int),
    ensures out == held(rows@, pages as int, lengths),
))]
pub fn all_held<F: Fn(usize) -> usize>(rows: &[Pick], pages: usize, length: F) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= rows@.len(),
            forall|page: usize| page < pages ==> #[trigger] length.requires((page,)),
            forall|page: usize, said: usize| page < pages && #[trigger] length.ensures((page,), said)
                ==> said == lengths(page as int),
            forall|i: int| 0 <= i < at ==> in_page(#[trigger] rows@[i], pages as int, lengths),
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        let (page, row) = (rows[at].0, rows[at].1);
        if page >= pages || row >= length(page) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!in_page(rows@[at as int], pages as int, lengths)); }
            return false;
        }
        at += 1;
    }
    true
}

/// The rows of `spans`, one after another, where a span lies in the page of its number. `count` is how many rows to hold
/// place for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == laid(spans@, spans@.len() as int)))]
pub fn laid_out(spans: &[Range<usize>], count: usize) -> Vec<Pick> {
    let mut out: Vec<Pick> = Vec::with_capacity(count);
    let mut page = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(laid(spans@, 0) == Seq::empty()) by { reveal(laid); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant page <= spans@.len(), out@ == laid(spans@, page as int),
        decreases spans@.len() - page,
    ))]
    while page < spans.len() {
        let start = spans[page].start;
        let end = if start < spans[page].end { spans[page].end } else { start };
        let mut row = start;
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = out@; }
        #[cfg(verus_keep_ghost)]
        proof! { assert(before + stretch(page as int, start as int, 0) =~= before); }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                start <= row <= end,
                out@ == before + stretch(page as int, start as int, row - start),
            decreases end - row,
        ))]
        while row < end {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost told = out@; }
            out.push((page, row));
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(told.push((page, row)) =~= before + stretch(page as int, start as int, row + 1 - start));
            }
            row += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(row - start == reach(spans@[page as int]));
            assert(laid(spans@, page + 1) == before + stretch(page as int, start as int, reach(spans@[page as int]))) by {
                reveal(laid);
            }
        }
        page += 1;
    }
    out
}

/// The pages that `rows` name, each once and in the order of their first use, and the rows over these pages.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0@.no_duplicates(),
        forall|k: int| 0 <= k < out.0@.len() ==> used(rows@, rows@.len() as int, #[trigger] out.0@[k]),
        out.1@.len() == rows@.len(),
        forall|i: int| 0 <= i < rows@.len() ==> renamed(#[trigger] out.1@[i], rows@[i], out.0@),
))]
pub fn by_first_use(rows: &[Pick]) -> (Vec<usize>, Vec<Pick>) {
    #[cfg(verus_keep_ghost)]
    proof! { pages_are_ordered(); }
    let mut slots: BTreeMap<usize, usize> = BTreeMap::new();
    let mut pages: Vec<usize> = Vec::new();
    let mut out: Vec<Pick> = Vec::with_capacity(rows.len());
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= rows@.len(), out@.len() == at,
            obeys_cmp::<usize>(), obeys_cmp_concrete_eq::<usize>(), btree_map_inv(&slots),
            slotted(slots@, pages@),
            forall|k: int| 0 <= k < pages@.len() ==> used(rows@, at as int, #[trigger] pages@[k]),
            forall|i: int| 0 <= i < at ==> renamed(#[trigger] out@[i], rows@[i], pages@),
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        let (page, row) = (rows[at].0, rows[at].1);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost earlier = pages@;
            let ghost known = slots@;
            let ghost told = out@;
        }
        let found = match slots.get(&page) {
            Some(slot) => Some(*slot),
            None => None,
        };
        let slot = match found {
            Some(slot) => slot,
            None => {
                let slot = pages.len();
                pages.push(page);
                slots.insert(page, slot);
                slot
            }
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            if found is None {
                assert(!known.contains_key(page));
                assert(slots@ =~= known.insert(page, slot));
                assert forall|k: int| 0 <= k < pages@.len() implies
                    slots@.contains_key(#[trigger] pages@[k]) && slots@[pages@[k]] == k by {
                    if k < earlier.len() { assert(pages@[k] == earlier[k] && known.contains_key(earlier[k])); }
                }
                assert forall|other: usize| #[trigger] slots@.contains_key(other) implies
                    slots@[other] < pages@.len() && pages@[slots@[other] as int] == other by {
                    if other != page { assert(known.contains_key(other)); }
                }
            } else {
                assert(known.contains_key(page));
            }
            assert(slotted(slots@, pages@));
            assert(pages@[slot as int] == page);
        }
        out.push((slot, row));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|k: int| 0 <= k < pages@.len() implies used(rows@, at + 1, #[trigger] pages@[k]) by {
                if k < earlier.len() {
                    assert(pages@[k] == earlier[k] && used(rows@, at as int, earlier[k]));
                    let i = choose|i: int| 0 <= i < at && (#[trigger] rows@[i]).0 == earlier[k];
                    assert(rows@[i].0 == pages@[k]);
                } else {
                    assert(rows@[at as int].0 == pages@[k]);
                }
            }
            assert forall|i: int| 0 <= i < at + 1 implies renamed(#[trigger] out@[i], rows@[i], pages@) by {
                if i < at {
                    assert(out@[i] == told[i] && renamed(told[i], rows@[i], earlier));
                    assert(pages@[told[i].0 as int] == earlier[told[i].0 as int]);
                }
            }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int, j: int| 0 <= i < pages@.len() && 0 <= j < pages@.len() && i != j implies pages@[i] != pages@[j] by {
            assert(slots@[pages@[i]] == i && slots@[pages@[j]] == j);
        }
    }
    (pages, out)
}

/// The rows that `rows` name in each of `pages` pages, in their order, and for each of `rows` its place among those of its
/// page. `None` where one names no page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(split) ==> {
            &&& split.0@.len() == pages && split.1@.len() == rows@.len()
            &&& forall|i: int| 0 <= i < rows@.len() ==> placed(#[trigger] rows@[i], split.0@, split.1@[i])
        },
        out is None ==> exists|i: int| 0 <= i < rows@.len() && (#[trigger] rows@[i]).0 >= pages,
))]
pub fn by_page(rows: &[Pick], pages: usize) -> Option<(Vec<Vec<usize>>, Vec<usize>)> {
    let mut parts: Vec<Vec<usize>> = Vec::with_capacity(pages);
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant parts@.len() <= pages, decreases pages - parts@.len()))]
    while parts.len() < pages { parts.push(Vec::new()); }
    let mut places: Vec<usize> = Vec::with_capacity(rows.len());
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= rows@.len(), parts@.len() == pages, places@.len() == at,
            forall|i: int| 0 <= i < at ==> placed(#[trigger] rows@[i], parts@, places@[i]),
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        let (page, row) = (rows[at].0, rows[at].1);
        if page >= pages {
            #[cfg(verus_keep_ghost)]
            proof! { assert(rows@[at as int].0 >= pages); }
            return None;
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = parts@;
            let ghost told = places@;
        }
        places.push(parts[page].len());
        parts[page].push(row);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < at + 1 implies placed(#[trigger] rows@[i], parts@, places@[i]) by {
                if i < at {
                    assert(placed(rows@[i], before, told[i]) && places@[i] == told[i]);
                    let own = rows@[i].0 as int;
                    if own != page as int { assert(parts@[own] == before[own]); }
                }
            }
        }
        at += 1;
    }
    Some((parts, places))
}

/// Picks over some pages and one page more, the first row of which is a null.
pub struct NullFilled { pages: usize, picks: Vec<Pick>, absent: bool }

#[cfg(verus_keep_ghost)]
verus! {

/// The row that `pick` names is the one at the place `at` among those of its page.
pub type Lengths = spec_fn(int) -> int;

pub open spec fn placed(pick: Pick, parts: Seq<Vec<usize>>, at: usize) -> bool {
    pick.0 < parts.len() && at < parts[pick.0 as int]@.len() && parts[pick.0 as int]@[at as int] == pick.1
}

/// `pick` names the row itself, or the null where there is none.
pub open spec fn stands_for(pick: Pick, row: Option<Pick>, pages: int) -> bool {
    match row {
        Some(own) => own.0 < pages && pick == own,
        None => pick.0 == pages && pick.1 == 0,
    }
}

pub open spec fn filled_in(picks: Seq<Pick>, rows: Seq<Option<Pick>>, pages: int) -> bool {
    picks.len() == rows.len() && forall|i: int| 0 <= i < rows.len() ==> stands_for(#[trigger] picks[i], rows[i], pages)
}

pub open spec fn has_none(rows: Seq<Option<Pick>>) -> bool { exists|i: int| 0 <= i < rows.len() && (#[trigger] rows[i]) is None }

impl NullFilled {
    pub closed spec fn over(self) -> int { self.pages as int }

    pub closed spec fn tells(self, rows: Seq<Option<Pick>>) -> bool {
        filled_in(self.picks@, rows, self.pages as int) && self.absent == has_none(rows)
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl NullFilled {
    /// No row yet, over `pages` pages. `rows` is how many rows to hold place for.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.over() == pages, out.tells(Seq::empty())))]
    pub fn new(pages: usize, rows: usize) -> Self { Self { pages, picks: Vec::with_capacity(rows), absent: false } }

    /// One more row, or none. `false`, and no change, where it names no page: it would else be read as absent.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            final(self).over() == old(self).over(),
            out == (row matches Some(own) ==> own.0 < old(self).over()),
            out ==> forall|rows: Seq<Option<Pick>>| #[trigger] old(self).tells(rows) ==> final(self).tells(rows.push(row)),
            !out ==> *final(self) == *old(self),
    ))]
    pub fn push(&mut self, row: Option<Pick>) -> bool {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = *self; }
        match row {
            Some(own) => {
                if own.0 >= self.pages { return false; }
                self.picks.push(own);
            }
            None => {
                self.picks.push((self.pages, 0));
                self.absent = true;
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|rows: Seq<Option<Pick>>| #[trigger] old(self).tells(rows) implies self.tells(rows.push(row)) by {
                let all = rows.push(row);
                assert(all[rows.len() as int] == row);
                assert forall|i: int| 0 <= i < all.len() implies stands_for(#[trigger] self.picks@[i], all[i], self.pages as int) by {
                    if i < rows.len() { assert(self.picks@[i] == before.picks@[i] && all[i] == rows[i]); }
                }
                if has_none(rows) {
                    let i = choose|i: int| 0 <= i < rows.len() && (#[trigger] rows[i]) is None;
                    assert(all[i] is None);
                }
                if has_none(all) && row is Some {
                    let i = choose|i: int| 0 <= i < all.len() && (#[trigger] all[i]) is None;
                    assert(rows[i] is None);
                }
            }
        }
        true
    }

    /// The picks, and whether one of them names the null.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|rows: Seq<Option<Pick>>| #[trigger] self.tells(rows) ==> filled_in(out.0@, rows, self.over()) && out.1 == has_none(rows),
    ))]
    pub fn finish(self) -> (Vec<Pick>, bool) { (self.picks, self.absent) }
}

/// The place of the page `name` among `names`, and whether it is a new one behind the others. `hint` is where the caller
/// believes it to be; a wrong one costs a second place and never another page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|a: &K, b: &K| #[trigger] call_requires(same, (a, b)),
        forall|a: &K, b: &K, said: bool| #[trigger] call_ensures(same, (a, b), said) ==> said == (*a == *b),
    ensures
        out.0 < final(names)@.len() && final(names)@[out.0 as int] == name,
        final(names)@ == if out.1 { old(names)@.push(name) } else { old(names)@ },
))]
pub fn place_of<K, F: Fn(&K, &K) -> bool>(names: &mut Vec<K>, name: K, hint: Option<usize>, same: F) -> (usize, bool) {
    if let Some(at) = hint {
        if at < names.len() && same(&names[at], &name) { return (at, false); }
    }
    let at = names.len();
    names.push(name);
    (at, true)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_whole_page_needs_one_source_and_both_boundaries() {
        assert!(whole_source(1, 0, &[0..0]));
        assert!(whole_source(1, 3, &[0..3]));
        assert!(!whole_source(1, 3, &[]));
        assert!(!whole_source(1, 3, &[1..3]));
        assert!(!whole_source(1, 3, &[0..2]));
        assert!(!whole_source(2, 3, &[0..3, 0..1]));
    }

    #[test]
    fn repeated_columns_must_fit_the_narrowest_page() {
        assert!(columns_fit(&[], 0));
        assert!(columns_fit(&[2, 0, 2], 3));
        assert!(!columns_fit(&[2, 0, 2], 2));
        assert!(!columns_fit(&[0, usize::MAX], usize::MAX));
    }

    #[test]
    fn only_rows_that_follow_one_another_are_a_run() {
        assert_eq!(run_of(&[(2, 5), (2, 6), (2, 7)]), Some((2, 5..8)));
        assert_eq!(run_of(&[(0, 9)]), Some((0, 9..10)));
        for rows in [&[][..], &[(2, 5), (2, 7)], &[(2, 5), (3, 6)], &[(2, 5), (2, 5)], &[(0, usize::MAX)]] {
            assert_eq!(run_of(rows), None, "{rows:?}");
        }
    }

    #[test]
    fn a_pick_outside_its_page_is_found() {
        let lengths = [2, 0, 3];
        let held = |rows: &[Pick]| all_held(rows, lengths.len(), |page| lengths[page]);
        assert!(held(&[]) && held(&[(0, 1), (2, 2), (0, 0)]));
        assert!(!held(&[(0, 1), (1, 0)]) && !held(&[(2, 3)]) && !held(&[(3, 0)]));
    }

    #[test]
    fn spans_give_their_rows_one_page_after_another() {
        assert_eq!(laid_out(&[1..3, 4..4, 0..1], 3), [(0, 1), (0, 2), (2, 0)]);
        assert_eq!(laid_out(&[], 0), []);
    }

    #[test]
    fn pages_are_named_in_the_order_of_their_first_use() {
        let (pages, rows) = by_first_use(&[(7, 1), (3, 0), (7, 2), (9, 4), (3, 5)]);
        assert_eq!(pages, [7, 3, 9]);
        assert_eq!(rows, [(0, 1), (1, 0), (0, 2), (2, 4), (1, 5)]);
    }

    #[test]
    fn the_rows_of_each_page_are_split_and_found_again() {
        let (parts, places) = by_page(&[(1, 7), (0, 3), (1, 5)], 3).unwrap();
        assert_eq!((parts, places), (vec![vec![3], vec![7, 5], vec![]], vec![0, 0, 1]));
        assert_eq!(by_page(&[(0, 0), (3, 0)], 3), None);
    }

    #[test]
    fn an_absent_row_names_the_page_behind_the_others() {
        let mut filled = NullFilled::new(2, 3);
        assert!(filled.push(Some((1, 4))) && filled.push(None) && !filled.push(Some((2, 0))));
        assert_eq!(filled.finish(), (vec![(1, 4), (2, 0)], true));
        assert_eq!(NullFilled::new(2, 0).finish(), (vec![], false));
    }

    #[test]
    fn a_wrong_hint_costs_a_place_and_no_row() {
        let mut names = Vec::new();
        let mut place = |name, hint| place_of(&mut names, name, hint, |a, b| a == b);
        assert_eq!([place('a', None), place('b', None), place('a', Some(0)), place('b', Some(0)), place('a', Some(9))],
            [(0, true), (1, true), (0, false), (2, true), (3, true)]);
    }
}
