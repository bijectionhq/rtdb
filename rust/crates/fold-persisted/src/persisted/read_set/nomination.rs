//! The pages that can name rows of a range, and the order in which a walk reads them. The Verus area is `primary_walk`.
//!
//! Pages without bounds come first, then the others by the bound that the walk approaches from. So once a page has a bound
//! after a key, every later page has one too, and the walk can give that key out. Pages of one row stand together, since they
//! have the same bounds. A page that is listed twice is read once.

#![allow(unexpected_cfgs)]

use rtdb_format::key_bound::precedes;
use rtdb_storage_encoding::near_list;

#[cfg(verus_keep_ghost)]
use super::waiting::{comes, comes_before_what_does_not};
#[cfg(verus_keep_ghost)]
use rtdb_format::key_bound::end_of;
#[cfg(verus_keep_ghost)]
use {rtdb_storage_encoding::near_list::{leads, one_then, orders, tie, Ahead}, rtdb_scalar::lex};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A page that can name rows of a range.
pub struct NominationPage {
    /// The number of its file in the read.
    pub trie: usize,
    /// Its place in the file.
    pub page: usize,
    /// The least and greatest payload recorded for its keys. `None` where the page has no such bounds, or where they do not
    /// order the keys of the range.
    pub keys: Option<(Vec<u8>, Vec<u8>)>,
    /// The one row it holds, where its bounds name one.
    pub row: Option<[u8; 16]>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Nothing comes before something.
pub open spec fn sooner(reverse: bool, a: Option<Seq<u8>>, b: Option<Seq<u8>>) -> bool {
    match (a, b) {
        (None, Some(_)) => true,
        (Some(a), Some(b)) => comes(reverse, a, b),
        _ => false,
    }
}

/// The bound that the walk approaches the page from.
pub open spec fn bound_of(reverse: bool, page: NominationPage) -> Option<Seq<u8>> {
    match page.keys { Some(ends) => Some(if reverse { ends.1@ } else { ends.0@ }), None => None }
}

pub open spec fn row_of(page: NominationPage) -> Option<Seq<u8>> { match page.row { Some(row) => Some(row@), None => None } }

pub closed spec fn by_bound(reverse: bool) -> Ahead<NominationPage> {
    |a: NominationPage, b: NominationPage| sooner(reverse, bound_of(reverse, a), bound_of(reverse, b))
}

pub open spec fn by_row() -> Ahead<NominationPage> { |a: NominationPage, b: NominationPage| sooner(false, row_of(a), row_of(b)) }

pub open spec fn by_place() -> Ahead<NominationPage> {
    |a: NominationPage, b: NominationPage| a.trie < b.trie || (a.trie == b.trie && a.page < b.page)
}

pub closed spec fn reads_first(reverse: bool) -> Ahead<NominationPage> { one_then(by_bound(reverse), one_then(by_row(), by_place())) }

/// No page has a bound that the walk meets after that of a later page.
pub open spec fn in_turn(reverse: bool, pages: Seq<NominationPage>) -> bool {
    forall|i: int, j: int| 0 <= i < j < pages.len()
        ==> !sooner(reverse, bound_of(reverse, #[trigger] pages[j]), bound_of(reverse, #[trigger] pages[i]))
}

/// Page `page` of file `trie` is one of `pages`.
pub open spec fn is_listed(pages: Seq<NominationPage>, trie: usize, page: usize) -> bool {
    exists|i: int| 0 <= i < pages.len() && (#[trigger] pages[i]).trie == trie && pages[i].page == page
}

proof fn sooner_is_an_order(reverse: bool, a: Option<Seq<u8>>, b: Option<Seq<u8>>, c: Option<Seq<u8>>)
    ensures
        sooner(reverse, a, b) ==> !sooner(reverse, b, a),
        sooner(reverse, a, b) && !sooner(reverse, c, b) ==> sooner(reverse, a, c),
{
    match (a, b) {
        (Some(x), Some(y)) => {
            lex::order(x, y);
            if let Some(z) = c {
                if comes(reverse, x, y) && !comes(reverse, z, y) { comes_before_what_does_not(reverse, x, y, z); }
            }
        },
        _ => {},
    }
}

pub proof fn pages_are_ordered(reverse: bool)
    ensures orders(by_bound(reverse)), orders(reads_first(reverse)),
{
    let (bound, row, place) = (by_bound(reverse), by_row(), by_place());
    assert forall|a: NominationPage, b: NominationPage| #[trigger] leads(bound, a, b) implies !leads(bound, b, a) by {
        sooner_is_an_order(reverse, bound_of(reverse, a), bound_of(reverse, b), None);
    }
    assert forall|a: NominationPage, b: NominationPage, c: NominationPage|
        #[trigger] leads(bound, a, b) && !#[trigger] leads(bound, c, b) implies leads(bound, a, c) by {
        sooner_is_an_order(reverse, bound_of(reverse, a), bound_of(reverse, b), bound_of(reverse, c));
    }
    assert forall|a: NominationPage, b: NominationPage| #[trigger] leads(row, a, b) implies !leads(row, b, a) by {
        sooner_is_an_order(false, row_of(a), row_of(b), None);
    }
    assert forall|a: NominationPage, b: NominationPage, c: NominationPage|
        #[trigger] leads(row, a, b) && !#[trigger] leads(row, c, b) implies leads(row, a, c) by {
        sooner_is_an_order(false, row_of(a), row_of(b), row_of(c));
    }
    assert(orders(place));
    near_list::one_order_then_another(row, place);
    near_list::one_order_then_another(bound, one_then(row, place));
}

proof fn pages_that_tie_are_one(reverse: bool, a: NominationPage, b: NominationPage)
    requires tie(reads_first(reverse), a, b),
    ensures a.trie == b.trie, a.page == b.page,
{
    let (bound, row, place) = (by_bound(reverse), by_row(), by_place());
    let rest = one_then(row, place);
    assert(!leads(one_then(bound, rest), a, b) && !leads(one_then(bound, rest), b, a));
    assert(tie(bound, a, b) && tie(bound, b, a));
    assert(!leads(rest, a, b) && !leads(rest, b, a));
    assert(tie(row, a, b) && tie(row, b, a));
    assert(!leads(place, a, b) && !leads(place, b, a));
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sooner(reverse, end_of(left), end_of(right))))]
fn is_sooner(reverse: bool, left: Option<&[u8]>, right: Option<&[u8]>) -> bool {
    match (left, right) {
        (None, Some(_)) => true,
        (Some(left), Some(right)) => precedes(reverse, left, right),
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures end_of(out) == bound_of(reverse, *page)))]
fn bound(reverse: bool, page: &NominationPage) -> Option<&[u8]> {
    match &page.keys {
        Some(ends) => Some(if reverse { ends.1.as_slice() } else { ends.0.as_slice() }),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures end_of(out) == row_of(*page)))]
fn row(page: &NominationPage) -> Option<&[u8]> {
    match &page.row {
        Some(row) => Some(row.as_slice()),
        None => None,
    }
}

/// Whether the walk reads `left` before `right`: by their bounds, then by their rows, then by their places.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == leads(reads_first(reverse), *left, *right)))]
fn reads_before(reverse: bool, left: &NominationPage, right: &NominationPage) -> bool {
    let (a, b) = (bound(reverse, left), bound(reverse, right));
    if is_sooner(reverse, a, b) { return true; }
    if is_sooner(reverse, b, a) { return false; }
    let (a, b) = (row(left), row(right));
    if is_sooner(false, a, b) { return true; }
    if is_sooner(false, b, a) { return false; }
    left.trie < right.trie || (left.trie == right.trie && left.page < right.page)
}

/// `pages` in the order that a walk in the direction of `reverse` reads them, each once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    in_turn(reverse, out@),
    forall|i: int| 0 <= i < out@.len() ==> pages@.contains(#[trigger] out@[i]),
    forall|i: int| 0 <= i < pages@.len() ==> is_listed(out@, (#[trigger] pages@[i]).trie, pages@[i].page),
))]
pub fn arranged(reverse: bool, pages: Vec<NominationPage>) -> Vec<NominationPage> {
    #[cfg(verus_keep_ghost)]
    proof! { pages_are_ordered(reverse); }
    let test = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == leads(reads_first(reverse), *left, *right)))]
        |left: &NominationPage, right: &NominationPage| -> bool { reads_before(reverse, left, right) }
    };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost given = pages@; }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(reads_first(reverse)) }
    let mut list = near_list::arrange(pages, test);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost near = list@; }
    let count = list.len();
    let out = near_list::take(&mut list, count);
    #[cfg(verus_keep_ghost)]
    proof! {
        let order = reads_first(reverse);
        let last = near.len() - 1;
        assert(out@.len() == near.len());
        assert forall|i: int, j: int| 0 <= i < j < out@.len()
            implies !sooner(reverse, bound_of(reverse, #[trigger] out@[j]), bound_of(reverse, #[trigger] out@[i])) by {
            assert(out@[i] == near[last - i] && out@[j] == near[last - j]);
            assert(leads(order, near[last - i], near[last - j]));
            assert(!leads(by_bound(reverse), near[last - j], near[last - i]));
        }
        assert forall|i: int| 0 <= i < out@.len() implies given.contains(#[trigger] out@[i]) by {
            assert(out@[i] == near[last - i]);
        }
        assert forall|i: int| 0 <= i < given.len() implies is_listed(out@, (#[trigger] given[i]).trie, given[i].page) by {
            near_list::an_item_is_held(given, order, i);
            assert(near_list::held(near, order, given[i]));
            let k = choose|k: int| 0 <= k < near.len() && tie(order, #[trigger] near[k], given[i]);
            pages_that_tie_are_one(reverse, near[k], given[i]);
            assert(out@[last - k] == near[k]);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pages_come_by_the_bound_that_the_walk_approaches_from_and_each_once() {
        let page = |page, keys: Option<(u8, u8)>, row: Option<u8>| NominationPage {
            trie: 0, page, keys: keys.map(|(least, most)| (vec![least], vec![most])), row: row.map(|row| [row; 16]),
        };
        let pages = || vec![
            page(0, Some((5, 9)), None), page(1, Some((3, 3)), Some(7)), page(2, None, None), page(3, Some((3, 3)), Some(4)),
            page(4, Some((1, 9)), None), page(5, Some((3, 3)), Some(7)), page(1, Some((3, 3)), Some(7)),
        ];
        let places = |pages: Vec<NominationPage>| pages.iter().map(|page| page.page).collect::<Vec<_>>();
        assert_eq!(places(arranged(false, pages())), [2, 4, 3, 1, 5, 0]);
        assert_eq!(places(arranged(true, pages())), [2, 0, 4, 3, 1, 5]);
        assert!(arranged(true, Vec::new()).is_empty());
    }
}
