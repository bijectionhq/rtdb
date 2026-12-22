//! How the copy-on-write writer cuts a run of rows into leaves and a run of edges into branch pages.
//!
//! `page_width` balances the run over the fewest pages of at most `max` items: it takes the page count
//! `ceil(count / max)` and spreads the items evenly, `ceil(count / pages)` per page. `cut_pages` then puts the
//! first `width` items on page 0, the next `width` on page 1, and so on, so item `k` lands on page `k / width`.
//! Link area `cow_split` proves `split_width` equal to Lean `RTDB.Repr.CowSplit.splitWidth`, the layout
//! Bijection's `Theory.CowLayout` shows optimal; Verus area `cow_split` checks both functions against these specs.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    /// `ceil(count / max)`, and nothing for an empty bound.
    pub open spec fn rounded_up(count: nat, max: nat) -> nat {
        if max == 0 { 0 } else { count / max + if count % max == 0 { 0nat } else { 1nat } }
    }

    /// The fewest pages of at most `max` items that hold `count` items, and at least one.
    pub open spec fn page_total(count: nat, max: nat) -> nat {
        if rounded_up(count, max) <= 1 { 1 } else { rounded_up(count, max) }
    }

    /// The items per page when `count` items are spread evenly over `page_total(count, max)` pages.
    pub open spec fn split_width(count: nat, max: nat) -> nat {
        rounded_up(count, page_total(count, max))
    }

    /// The end of page `page` of `len` items cut `width` at a time.
    pub open spec fn page_end(page: int, width: int, len: int) -> int {
        if (page + 1) * width <= len { (page + 1) * width } else { len }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires max > 0,
    ensures out as nat == rounded_up(count as nat, max as nat),
))]
fn ceil_div(count: usize, max: usize) -> usize {
    let whole = count / max;
    if count % max == 0 {
        whole
    } else {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(whole < count) by (nonlinear_arith)
                requires max > 0, count % max != 0, whole == count / max;
        }
        whole + 1
    }
}

/// The number of items each page takes when `count` items are cut into pages of at most `max`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires max > 0,
    ensures out as nat == split_width(count as nat, max as nat),
))]
pub(crate) fn page_width(count: usize, max: usize) -> usize {
    let pages = ceil_div(count, max);
    let pages = if pages <= 1 { 1 } else { pages };
    ceil_div(count, pages)
}

/// Cuts `items` into pages of `width` items, in order; the last page holds what is left. No page is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(pages =>
    requires width > 0 || items@.len() == 0,
    ensures
        forall|page: int| 0 <= page < pages@.len() ==> (#[trigger] pages@[page])@
            == items@.subrange(page * width, page_end(page, width as int, items@.len() as int)),
        forall|page: int| 0 <= page < pages@.len() ==> (#[trigger] pages@[page])@.len() > 0,
        pages@.len() * width >= items@.len(),
))]
pub(crate) fn cut_pages<T>(items: Vec<T>, width: usize) -> Vec<Vec<T>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost original = items@; }
    let mut pages: Vec<Vec<T>> = Vec::new();
    let mut rest = items;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            width > 0 || original.len() == 0,
            pages@.len() * width + rest@.len() == original.len(),
            rest@ == original.subrange(pages@.len() * width, original.len() as int),
            forall|page: int| 0 <= page < pages@.len() ==> (#[trigger] pages@[page])@
                == original.subrange(page * width, (page + 1) * width),
            forall|page: int| 0 <= page < pages@.len() ==> (#[trigger] pages@[page])@.len() > 0,
        decreases rest@.len(),
    ))]
    while rest.len() > width {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert((pages@.len() + 1) * width == pages@.len() * width + width) by (nonlinear_arith);
        }
        let tail = rest.split_off(width);
        pages.push(rest);
        rest = tail;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((pages@.len() + 1) * width == pages@.len() * width + width) by (nonlinear_arith);
        assert forall|page: int| 0 <= page < pages@.len() implies (page + 1) * width <= pages@.len() * width by {
            assert((page + 1) * width <= pages@.len() * width) by (nonlinear_arith)
                requires 0 <= page < pages@.len(), width >= 0;
        }
    }
    if rest.len() > 0 {
        pages.push(rest);
    }
    pages
}
