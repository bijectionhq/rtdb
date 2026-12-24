//! Rows picked from pages: each is named by its page and its place there.
//!
//! Every whole-batch operation that moves rows says which rows it takes in these words, so that its result is a statement
//! about rows and not about buffers:
//!
//! - [`run_of`]: whether the picked rows are one slice of one page, which can be lent and not copied.
//! - [`all_held`]: whether every pick names a row that is there.
//! - [`laid_out`]: the rows of one span of each page, one page after another.
//! - [`by_first_use`]: the same rows over the pages that they name, and over no other one.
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

/// Whether every pick names a row of one of `pages` pages. `length` gives the rows of a page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(lengths): Ghost<spec_fn(int) -> int>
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
            assert(laid(spans@, page + 1) == before + stretch(page as int, start as int, reach(spans@[page as int])));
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

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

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
}
