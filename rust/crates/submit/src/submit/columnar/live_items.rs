//! The items of a list or a vector that a row holds. No item of a live row may be null.
//!
//! The rows of a column are what `rtdb_columnar::page` proves of its [`Page`] and [`Texts`].
#![allow(unexpected_cfgs, dead_code)]

use rtdb_columnar::page::{Page, Texts};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Every item in order, and `None` where one of them is null.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires items.well(),
    ensures
        (out is Some) == (forall|at: int| 0 <= at < items.rows().len() ==> #[trigger] items.rows()[at] is Some),
        out matches Some(held) ==> held@.len() == items.rows().len()
            && forall|at: int| 0 <= at < held@.len() ==> #[trigger] items.rows()[at] == Some(held@[at]@),
))]
pub(super) fn every_item<'a>(items: Texts<'a>) -> Option<Vec<&'a [u8]>> {
    let mut held: Vec<&'a [u8]> = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            items.well(),
            held@.len() <= items.rows().len(),
            forall|at: int| 0 <= at < held@.len() ==> #[trigger] items.rows()[at] == Some(held@[at]@),
        decreases items.rows().len() - held@.len(),
    ))]
    loop {
        match items.get(held.len()) {
            Some(Some(item)) => held.push(item),
            Some(None) => return None,
            None => return Some(held),
        }
    }
}

/// Whether the page has the rows from `from` up to `to` and none of them is null.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires page.well(),
    ensures out == (from <= to <= page.rows().len()
        && forall|at: int| from <= at < to ==> #[trigger] page.rows()[at] is Some),
))]
pub(super) fn all_live<T: Copy>(page: Page<'_, T>, from: usize, to: usize) -> bool {
    let part = match page.slice(from, to) { Some(part) => part, None => return false };
    let mut done = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            part.well(),
            from <= to <= page.rows().len(),
            part.rows() == page.rows().subrange(from as int, to as int),
            done <= part.rows().len(),
            forall|at: int| from <= at < from + done ==> #[trigger] page.rows()[at] is Some,
        decreases part.rows().len() - done,
    ))]
    while done < part.len() {
        #[cfg(verus_keep_ghost)]
        proof! { assert(part.rows()[done as int] == page.rows()[from + done]); }
        match part.get(done) {
            Some(Some(_)) => {}
            _ => return false,
        }
        done += 1;
    }
    true
}

#[cfg(test)]
mod tests {
    use rtdb_columnar::page::Bits;

    use super::*;

    /// Unrun.
    #[test]
    fn a_null_among_the_items_refuses_the_list_and_one_outside_it_does_not() {
        let nulls = Bits::check(&[0b101], 0, 3).unwrap();
        let items = |valid| Texts::check(&[0, 1, 1, 3], b"abc", valid).unwrap();
        assert_eq!(every_item(items(None)), Some(vec![&b"a"[..], b"", b"bc"]));
        assert_eq!(every_item(items(Some(nulls))), None);
        let page = Page::check(&[1.0f32, 2.0, 3.0], Some(nulls)).unwrap();
        assert_eq!([(0, 1), (0, 2), (2, 3), (1, 1), (2, 4), (2, 1)].map(|(from, to)| all_live(page, from, to)),
            [true, false, true, true, false, false]);
    }
}
