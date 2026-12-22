//! How the copy-on-write writer cuts a run of rows into leaves and a run of edges into branch pages, and when a run is
//! too short to stand as a page of its own.
//!
//! `cut_balanced` cuts a run of `n` items into the fewest pages of at most `max`, `page_total(n, max) =
//! ceil(n / max)`, spread evenly: the first `n % pages` pages take `n / pages + 1` items and the rest `n / pages`
//! (`balanced_size`). No page is empty, none exceeds `split_width(n, max) <= max`, and once the run holds at least
//! `max / 2` items every page does too (`balanced_fill`). `under_half` is the writer's merge rule: a run shorter than
//! `max / 2` is joined (`join_runs`) with a neighbouring sibling's run before it is cut, so every page below the root
//! is at least half full (Bijection `Theory.CowLayout` `rebalanced_height`). Link area `cow_split` proves
//! `split_width` and `balanced_size` equal to Lean `RTDB.Repr.CowSplit.splitWidth` and `balancedSize`; Verus area
//! `cow_split` checks the functions against these specs.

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

    /// The most items a page takes when `count` items are spread evenly over `page_total(count, max)` pages.
    pub open spec fn split_width(count: nat, max: nat) -> nat {
        rounded_up(count, page_total(count, max))
    }

    /// The items page `page` takes when `count` items are cut evenly: one more than `count / pages` for the first
    /// `count % pages` pages.
    pub open spec fn balanced_size(count: nat, max: nat, page: nat) -> nat {
        count / page_total(count, max) + if page < count % page_total(count, max) { 1nat } else { 0nat }
    }

    /// The items before page `page` of an even cut with `base` items per page and `extra` pages of one more.
    pub open spec fn consumed(page: int, base: int, extra: int) -> int {
        page * base + if page < extra { page } else { extra }
    }

    /// The items of `pages`, in order.
    pub open spec fn joined<T>(pages: Seq<Vec<T>>) -> Seq<T>
        decreases pages.len(),
    {
        if pages.len() == 0 { Seq::empty() } else { joined(pages.drop_last()) + pages.last()@ }
    }

    pub proof fn joined_push<T>(pages: Seq<Vec<T>>, page: Vec<T>)
        ensures joined(pages.push(page)) == joined(pages) + page@,
    {
        assert(pages.push(page).drop_last() =~= pages);
    }

    /// `ceil(count / pages)` items on each of `pages` pages hold the run.
    pub proof fn rounded_up_covers(count: nat, pages: nat)
        requires pages > 0,
        ensures count <= rounded_up(count, pages) * pages,
    {
        let q = count / pages;
        let r = count % pages;
        assert(count == q * pages + r && r < pages) by (nonlinear_arith)
            requires pages > 0, q == count / pages, r == count % pages;
        if r != 0 {
            assert((q + 1) * pages == q * pages + pages) by (nonlinear_arith);
        }
    }

    /// No page of an even cut is empty, none takes more than `split_width(count, max) <= max`, and every page takes at
    /// least `max / 2` once the run holds that many (Lean `CowLayout.half_fill`).
    pub proof fn balanced_fill(count: nat, max: nat, page: nat)
        requires max > 0, count > 0, page < page_total(count, max),
        ensures
            count / page_total(count, max) <= balanced_size(count, max, page),
            balanced_size(count, max, page) <= split_width(count, max),
            split_width(count, max) <= max,
            balanced_size(count, max, page) > 0,
            max / 2 <= count ==> max / 2 <= balanced_size(count, max, page),
    {
        let pages = page_total(count, max);
        let base = count / pages;
        let extra = count % pages;
        let q = count / max;
        let r = count % max;
        assert(count == base * pages + extra && extra < pages) by (nonlinear_arith)
            requires pages > 0, base == count / pages, extra == count % pages;
        assert(count == q * max + r && r < max) by (nonlinear_arith)
            requires max > 0, q == count / max, r == count % max;
        // The width: count <= pages * max, so ceil(count / pages) <= max.
        rounded_up_covers(count, max);
        assert(count <= pages * max) by (nonlinear_arith)
            requires count <= rounded_up(count, max) * max, rounded_up(count, max) <= pages;
        if base > max {
            assert(false) by (nonlinear_arith)
                requires base > max, count >= base * pages, count <= pages * max, pages > 0;
        }
        if base == max {
            assert(base * pages == pages * max) by (nonlinear_arith) requires base == max;
        }
        // Not empty: pages <= count, so every page takes at least count / pages >= 1.
        if max == 1 {
            assert(q == count && r == 0) by (nonlinear_arith)
                requires max == 1, q == count / max, r == count % max;
        } else {
            assert(2 * q <= count) by (nonlinear_arith) requires q * max <= count, max >= 2;
        }
        assert(pages <= count);
        assert(base >= 1) by (nonlinear_arith) requires count >= pages, pages > 0, base == count / pages;
        // Half full: count >= pages * (max / 2).
        if max / 2 <= count && pages >= 2 {
            let h = max / 2;
            if r == 0 {
                assert(pages == q);
                assert(count >= pages * h) by (nonlinear_arith) requires count == q * max, pages == q, 2 * h <= max;
            } else {
                assert(pages == q + 1);
                assert(count >= pages * h) by (nonlinear_arith)
                    requires count == q * max + r, r >= 1, pages == q + 1, 2 * h <= max, h * 2 + 1 >= max, pages >= 2;
            }
            assert(base >= h) by (nonlinear_arith)
                requires count >= pages * h, count == base * pages + extra, extra < pages, pages > 0;
        }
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

/// Cuts `items` into `ceil(len / max)` pages in order, at least one for a non-empty run: the first `len % pages`
/// pages take `len / pages + 1` items, the rest `len / pages`.
#[cfg_attr(verus_keep_ghost, verus_spec(pages =>
    requires max > 0,
    ensures
        joined(pages@) == items@,
        items@.len() == 0 ==> pages@.len() == 0,
        items@.len() > 0 ==> pages@.len() == page_total(items@.len() as nat, max as nat),
        forall|page: int| 0 <= page < pages@.len()
            ==> (#[trigger] pages@[page])@.len() == balanced_size(items@.len() as nat, max as nat, page as nat),
))]
pub(crate) fn cut_balanced<T>(items: Vec<T>, max: usize) -> Vec<Vec<T>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost original = items@; }
    let len = items.len();
    if len == 0 {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(original =~= joined(Seq::<Vec<T>>::empty()));
        }
        return Vec::new();
    }
    let pages = ceil_div(len, max);
    let pages = if pages <= 1 { 1 } else { pages };
    let base = len / pages;
    let extra = len % pages;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(len == base * pages + extra && extra < pages) by (nonlinear_arith)
            requires pages > 0, base == len / pages, extra == len % pages;
        assert(original.subrange(0, 0) =~= Seq::<T>::empty());
    }
    let mut cut: Vec<Vec<T>> = Vec::with_capacity(pages);
    let mut rest = items;
    let mut page = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            pages > 0,
            len == original.len(),
            pages as nat == page_total(len as nat, max as nat),
            base == len / pages,
            extra == len % pages,
            len == base * pages + extra,
            extra < pages,
            page <= pages,
            cut@.len() == page,
            0 <= consumed(page as int, base as int, extra as int) <= len,
            rest@ == original.subrange(consumed(page as int, base as int, extra as int), len as int),
            joined(cut@) == original.subrange(0, consumed(page as int, base as int, extra as int)),
            forall|done: int| 0 <= done < page
                ==> (#[trigger] cut@[done])@.len() == base + if done < extra { 1int } else { 0int },
        decreases pages - page,
    ))]
    while page < pages {
        let take = base + if page < extra { 1 } else { 0 };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert((page + 1) * base == page * base + base) by (nonlinear_arith);
            assert((page + 1) * base <= pages * base) by (nonlinear_arith) requires page + 1 <= pages;
            assert(consumed(page + 1, base as int, extra as int)
                == consumed(page as int, base as int, extra as int) + take);
        }
        let tail = rest.split_off(take);
        #[cfg(verus_keep_ghost)]
        proof! {
            joined_push(cut@, rest);
            assert(original.subrange(0, consumed(page as int, base as int, extra as int)) + rest@
                =~= original.subrange(0, consumed(page + 1, base as int, extra as int)));
        }
        cut.push(rest);
        rest = tail;
        page += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(consumed(pages as int, base as int, extra as int) == len);
        assert(original.subrange(0, len as int) =~= original);
    }
    cut
}

/// Whether a run of `len` items is too short to stand as a page of at most `max`: it holds fewer than `max / 2`, so
/// the writer joins it with a neighbouring sibling's run before cutting.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (len < max / 2)))]
pub(crate) fn under_half(len: usize, max: usize) -> bool {
    len < max / 2
}

/// A run joined with its neighbouring sibling's run, in key order (`left` before `right`). The join holds at least
/// `max / 2` items whenever either run does (Lean `Rebal` premise `half`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@ == left@ + right@,
        (left@.len() >= max / 2 || right@.len() >= max / 2) ==> out@.len() >= max / 2,
))]
pub(crate) fn join_runs<T>(left: Vec<T>, right: Vec<T>, max: usize) -> Vec<T> {
    let mut left = left;
    let mut right = right;
    left.append(&mut right);
    left
}
