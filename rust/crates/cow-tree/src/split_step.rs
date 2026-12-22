//! How the copy-on-write writer cuts a run of rows into leaves and a run of edges into branch pages.
//!
//! `page_width` balances the run over the fewest pages of at most `max` items: it takes the page count
//! `ceil(count / max)` and spreads the items evenly, `ceil(count / pages)` per page. `cut_pages` then puts the
//! first `width` items on page 0, the next `width` on page 1, and so on, so item `k` lands on page `k / width`.
//! Link area `cow_split` proves `split_width` equal to Lean `RTDB.Repr.CowSplit.splitWidth`, the layout
//! Bijection's `Theory.CowLayout` shows optimal; Verus area `cow_split` checks both functions against these specs.
//!
//! `settle` is how a branch's children become pages: none is nothing, one child is handed back to be grafted onto a
//! neighbour, and two or more are cut by `cut_pages`, except that a single child left over at the end joins the page
//! before it and the two are re-cut at `tail_cut`. So no branch page the writer publishes holds a single child, and
//! none holds more than `split_width` children (Verus `settle`; link `tail_cut` to Lean `CowSplit.tailCut`).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a branch keeps after an edit, as the writer publishes it.
pub enum Settled<T> {
    /// No child is left: the branch disappears.
    Empty,
    /// One child is left. It is not published as a page of one: the writer grafts it onto a neighbour.
    Lone(T),
    /// The children, cut into pages of at least two.
    Pages(Vec<Vec<T>>),
}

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

    /// Where a full page of `width` items and the single item left over after it are re-cut: the first page takes
    /// `width / 2 + 1` of the `width + 1`, the second the rest.
    pub open spec fn tail_cut(width: nat) -> nat {
        width / 2 + 1
    }

    /// The items of `pages`, in order.
    pub open spec fn joined<T>(pages: Seq<Vec<T>>) -> Seq<T>
        decreases pages.len(),
    {
        if pages.len() == 0 { Seq::empty() } else { joined(pages.drop_last()) + pages.last()@ }
    }

    /// `out` is what a branch publishes of `children`: nothing for none, the child itself for one, and otherwise pages
    /// that hold the children in order, each at least two and at most `width`.
    pub open spec fn settled<T>(children: Seq<T>, out: Settled<T>, width: nat) -> bool {
        match out {
            Settled::Empty => children.len() == 0,
            Settled::Lone(child) => children == seq![child],
            Settled::Pages(pages) => children.len() >= 2 && joined(pages@) == children
                && forall|page: int| 0 <= page < pages@.len()
                    ==> 2 <= (#[trigger] pages@[page])@.len() && pages@[page]@.len() <= width,
        }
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

    /// The page count is at most `count / max + 1`, and `count` holds `count / max` pages of `max`.
    pub proof fn page_total_bound(count: nat, max: nat)
        requires max >= 4,
        ensures
            page_total(count, max) <= count / max + 1,
            4 * (count / max) <= count,
            count / max * max <= count,
    {
        let d = count / max;
        assert(d * max <= count) by (nonlinear_arith) requires max > 0, d == count / max;
        assert(4 * d <= d * max) by (nonlinear_arith) requires max >= 4, d >= 0;
    }

    /// A run of two or more is cut at least two to a page.
    pub proof fn width_holds_two(count: nat, max: nat)
        requires count >= 2, max >= 4,
        ensures split_width(count, max) >= 2,
    {
        let pages = page_total(count, max);
        let width = split_width(count, max);
        rounded_up_covers(count, pages);
        page_total_bound(count, max);
        if width < 2 {
            assert(width * pages <= pages) by (nonlinear_arith) requires width < 2, pages >= 1;
            // count <= pages <= count / max + 1 and 4 * (count / max) <= count leave count <= 1.
            assert(false);
        }
    }

    /// When a cut leaves one item over after `full` full pages, a page is at least three wide, so the last full page
    /// and that item re-cut at `tail_cut` leave two on each side.
    pub proof fn lone_tail_width(count: nat, max: nat, full: nat)
        requires count >= 2, max >= 4, count == full * split_width(count, max) + 1,
        ensures split_width(count, max) >= 3,
    {
        let pages = page_total(count, max);
        let width = split_width(count, max);
        width_holds_two(count, max);
        rounded_up_covers(count, pages);
        page_total_bound(count, max);
        if width == 2 {
            assert(width * pages == 2 * pages && full * width == 2 * full) by (nonlinear_arith)
                requires width == 2;
            let d = count / max;
            // count <= 2 * pages <= 2 * d + 2 and 4 * d <= count, so d <= 1.
            if d == 0 {
                // count <= 2, yet count = 2 * full + 1 >= 2 makes count = 3.
                assert(false);
            } else {
                assert(d == 1);
                assert(max <= count) by (nonlinear_arith) requires d * max <= count, d == 1;
                // 4 <= count <= 4, yet count = 2 * full + 1 is odd.
                assert(false);
            }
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
        forall|page: int| 0 <= page < pages@.len() ==> (#[trigger] pages@[page])@.len() <= width,
        forall|page: int| 0 <= page && page + 1 < pages@.len() ==> (#[trigger] pages@[page])@.len() == width,
        pages@.len() > 0 ==> items@.len() == (pages@.len() - 1) * width + pages@.last()@.len(),
        joined(pages@) == items@,
))]
pub(crate) fn cut_pages<T>(items: Vec<T>, width: usize) -> Vec<Vec<T>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost original = items@; }
    let mut pages: Vec<Vec<T>> = Vec::new();
    let mut rest = items;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(original.subrange(0, 0) =~= Seq::<T>::empty());
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            width > 0 || original.len() == 0,
            pages@.len() * width + rest@.len() == original.len(),
            rest@ == original.subrange(pages@.len() * width, original.len() as int),
            forall|page: int| 0 <= page < pages@.len() ==> (#[trigger] pages@[page])@
                == original.subrange(page * width, (page + 1) * width),
            forall|page: int| 0 <= page < pages@.len() ==> (#[trigger] pages@[page])@.len() > 0,
            forall|page: int| 0 <= page < pages@.len() ==> (#[trigger] pages@[page])@.len() == width,
            joined(pages@) == original.subrange(0, pages@.len() * width),
        decreases rest@.len(),
    ))]
    while rest.len() > width {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert((pages@.len() + 1) * width == pages@.len() * width + width) by (nonlinear_arith);
        }
        let tail = rest.split_off(width);
        #[cfg(verus_keep_ghost)]
        proof! {
            joined_push(pages@, rest);
            assert(original.subrange(0, pages@.len() * width) + rest@
                =~= original.subrange(0, (pages@.len() + 1) * width));
        }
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
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost full = pages@.len(); }
        #[cfg(verus_keep_ghost)]
        proof! {
            joined_push(pages@, rest);
            assert(original.subrange(0, pages@.len() * width) + rest@ =~= original);
        }
        pages.push(rest);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert((pages@.len() - 1) * width == full * width) by (nonlinear_arith)
                requires pages@.len() == full + 1;
        }
    } else {
        #[cfg(verus_keep_ghost)]
        proof! {
            if rest@.len() == 0 {
                assert(original.subrange(0, pages@.len() * width) =~= original);
            }
            if pages@.len() > 0 {
                assert((pages@.len() - 1) * width + width == pages@.len() * width) by (nonlinear_arith)
                    requires pages@.len() > 0;
            }
        }
    }
    pages
}

/// Where a full page and the single item left over after it are re-cut: `width / 2 + 1` items, the rest after.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as nat == tail_cut(width as nat),
))]
fn tail_split(width: usize) -> usize {
    width / 2 + 1
}

/// The pages a branch publishes for `children`, cut at `page_width(count, max)`. A single child is handed back
/// (`Lone`), never published as a page of one. When the cut leaves one child over at the end, that child joins the
/// page before it and the two are re-cut at `tail_split`, so every page holds at least two children.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires max >= 4,
    ensures settled(children@, out, split_width(children@.len() as nat, max as nat)),
))]
pub(crate) fn settle<T>(children: Vec<T>, max: usize) -> Settled<T> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost original = children@; }
    let count = children.len();
    if count < 2 {
        let mut children = children;
        return match children.pop() {
            None => Settled::Empty,
            Some(child) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(original =~= seq![child]);
                }
                Settled::Lone(child)
            }
        };
    }
    let width = page_width(count, max);
    #[cfg(verus_keep_ghost)]
    proof! {
        width_holds_two(count as nat, max as nat);
    }
    let mut pages = cut_pages(children, width);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(pages@.len() >= 1) by (nonlinear_arith)
            requires pages@.len() * width >= count, count >= 2;
    }
    let last = pages.len() - 1;
    if pages[last].len() != 1 {
        return Settled::Pages(pages);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(last >= 1) by (nonlinear_arith)
            requires count == last * width + 1, count >= 2;
        lone_tail_width(count as nat, max as nat, last as nat);
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost cut = pages@; }
    let mut lone = match pages.pop() {
        Some(page) => page,
        None => return Settled::Empty,
    };
    let mut first = match pages.pop() {
        Some(page) => page,
        None => return Settled::Empty,
    };
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost rest = pages@;
        let ghost before = first@;
        let ghost left = lone@;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(cut =~= rest.push(first).push(lone));
        joined_push(rest.push(first), lone);
        joined_push(rest, first);
        assert(before.len() == width && left.len() == 1);
    }
    first.append(&mut lone);
    let second = first.split_off(tail_split(width));
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(first@ + second@ =~= before + left);
        assert(joined(rest) + first@ + second@ =~= joined(rest) + before + left);
    }
    pages.push(first);
    pages.push(second);
    #[cfg(verus_keep_ghost)]
    proof! {
        let k = pages@.len() as int;
        assert(pages@ =~= rest.push(pages@[k - 2]).push(pages@[k - 1]));
        joined_push(rest.push(pages@[k - 2]), pages@[k - 1]);
        joined_push(rest, pages@[k - 2]);
        assert forall|page: int| 0 <= page < pages@.len()
            implies 2 <= (#[trigger] pages@[page])@.len() && pages@[page]@.len() <= width by {
            if page < k - 2 {
                assert(pages@[page] == cut[page]);
            }
        }
    }
    Settled::Pages(pages)
}
