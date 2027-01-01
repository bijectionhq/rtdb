//! How the copy-on-write writer cuts a run of rows into leaves and a run of edges into branch pages, when a run is
//! too short to stand as a page of its own, how two neighbouring runs join, and what the root is.
//!
//! `cut_balanced` cuts a run of `n` items into the fewest pages of at most `max`, `page_total(n, max) =
//! ceil(n / max)`, spread evenly: the first `n % pages` pages take `n / pages + 1` items and the rest `n / pages`
//! (`balanced_size`). No page is empty, none exceeds `split_width(n, max) <= max`, and once the run holds at least
//! `max / 2` items every page does too (`balanced_fill`).
//!
//! The writer's rules (Verus area `cow_split`: every page below the root holds between
//! `max / 2` and `max` items, all leaves lie at one depth, and the root is a leaf or a page of at least two children):
//! - A run has a level (`Shape`): 0 for rows, `h + 1` for edges to pages of height `h`. A run at level `l` is cut into
//!   pages of height `l`, so a page's items are always one level below it.
//! - Below the root a run is cut only when it is `full`: of the page's own level and holding at least `max / 2`
//!   items. `placement` says what the writer does with a rewritten child's run otherwise: an empty one adds nothing,
//!   a short one is carried into the next sibling, joined with the sibling before it when it is the last, or, when
//!   it is the page's whole content, handed up uncut to the parent as a run below the parent's level.
//! - `join_step` joins two runs: runs of one level are concatenated in key order (`join_runs`), and a run below the
//!   other's level is grafted down the other's adjacent spine (first edge for a run on the left, last edge for one
//!   on the right) until the levels meet, then cut (`full` again) in place of that edge (Lean `Cow.graft`).
//! - `top` is the root rule: no item is no tree, one edge is that page, anything else is cut and lifted until one
//!   page is left (`one_root_page`, `lift_shrinks`; a wider run's pages are half full by `balanced_fill`).
//!
//! Link area `cow_split` proves `split_width` and `balanced_size` equal to Lean `RTDB.Repr.CowSplit.splitWidth` and
//! `balancedSize`; Verus area `cow_split` checks the functions against these specs.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::iter::IteratorSpec};

#[cfg(verus_keep_ghost)]
verus! {
    /// `ceil(count / max)`, and nothing for an empty bound.
    // lean-link: cow_split = RTDB.Repr.CowSplit.ceilDiv
    pub open spec fn rounded_up(count: nat, max: nat) -> nat {
        if max == 0 { 0 } else { count / max + if count % max == 0 { 0nat } else { 1nat } }
    }

    /// The fewest pages of at most `max` items that hold `count` items, and at least one.
    // lean-link: cow_split = RTDB.Repr.CowSplit.pageTotal
    pub open spec fn page_total(count: nat, max: nat) -> nat {
        if rounded_up(count, max) <= 1 { 1 } else { rounded_up(count, max) }
    }

    /// The most items a page takes when `count` items are spread evenly over `page_total(count, max)` pages.
    // lean-link: cow_split = RTDB.Repr.CowSplit.splitWidth
    pub open spec fn split_width(count: nat, max: nat) -> nat {
        rounded_up(count, page_total(count, max))
    }

    /// The items page `page` takes when `count` items are cut evenly: one more than `count / pages` for the first
    /// `count % pages` pages.
    // lean-link: cow_split = RTDB.Repr.CowSplit.balancedSize
    pub open spec fn balanced_size(count: nat, max: nat, page: nat) -> nat {
        count / page_total(count, max) + if page < count % page_total(count, max) { 1nat } else { 0nat }
    }

    /// The items before page `page` of an even cut with `base` items per page and `extra` pages of one more.
    pub open spec fn consumed(page: int, base: int, extra: int) -> int {
        page * base + if page < extra { page } else { extra }
    }

    /// The items of `pages`, in order.
    #[verifier::opaque]
    pub open spec fn joined<T>(pages: Seq<Vec<T>>) -> Seq<T>
        decreases pages.len(),
    {
        if pages.len() == 0 { Seq::empty() } else { joined(pages.drop_last()) + pages.last()@ }
    }

    pub proof fn joined_push<T>(pages: Seq<Vec<T>>, page: Vec<T>)
        ensures joined(pages.push(page)) == joined(pages) + page@,
    {
        reveal(joined);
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
    /// least `max / 2` once the run holds that many (Lean sizes: `RTDB.Repr.CowSplit.balancedSize_within`).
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
            assert(original =~= joined(Seq::<Vec<T>>::empty())) by { reveal(joined); }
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
        assert(original.subrange(0, len as int) =~= original);
    }
    let mut cut: Vec<Vec<T>> = Vec::with_capacity(pages);
    #[cfg(verus_keep_ghost)]
    proof! { assert(joined(cut@) =~= Seq::<T>::empty()) by { reveal(joined); } }
    if pages == 1 {
        #[cfg(verus_keep_ghost)]
        proof! {
            joined_push(cut@, items);
            assert(joined(cut@) + original =~= original);
            assert(base == len && extra == 0);
        }
        cut.push(items);
        return cut;
    }
    // Taking a prefix by splitting off the tail would move every later page again at each cut.
    let mut rest = items.into_iter();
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
            IteratorSpec::obeys_prophetic_iter_laws(&rest),
            IteratorSpec::remaining(&rest) == original.subrange(consumed(page as int, base as int, extra as int), len as int),
            joined(cut@) == original.subrange(0, consumed(page as int, base as int, extra as int)),
            forall|done: int| 0 <= done < page
                ==> (#[trigger] cut@[done])@.len() == base + if done < extra { 1int } else { 0int },
        decreases pages - page,
    ))]
    while page < pages {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(base <= base * pages) by (nonlinear_arith) requires pages >= 1, base >= 0;
        }
        let take = base + if page < extra { 1 } else { 0 };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert((page + 1) * base == page * base + base) by (nonlinear_arith);
            assert((page + 1) * base <= pages * base) by (nonlinear_arith) requires page + 1 <= pages;
            assert(consumed(page + 1, base as int, extra as int)
                == consumed(page as int, base as int, extra as int) + take);
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = IteratorSpec::remaining(&rest); }
        let mut part = Vec::with_capacity(take);
        #[cfg(verus_keep_ghost)]
        proof! { assert(part@ + before =~= before); }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                part@.len() <= take <= before.len(),
                IteratorSpec::obeys_prophetic_iter_laws(&rest),
                part@ + IteratorSpec::remaining(&rest) == before,
            ensures
                part@.len() == take,
                part@ + IteratorSpec::remaining(&rest) == before,
            decreases take - part@.len(),
        ))]
        while part.len() < take {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost source = IteratorSpec::remaining(&rest); }
            let Some(item) = rest.next() else { break };
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(source =~= seq![item] + IteratorSpec::remaining(&rest));
                assert(part@.push(item) + IteratorSpec::remaining(&rest) =~= before);
            }
            part.push(item);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let start = consumed(page as int, base as int, extra as int);
            let end = consumed(page + 1, base as int, extra as int);
            assert(part@ =~= before.take(take as int));
            assert(IteratorSpec::remaining(&rest) =~= before.skip(take as int));
            assert(IteratorSpec::remaining(&rest) =~= original.subrange(end, len as int));
            joined_push(cut@, part);
            assert(original.subrange(0, start) + part@ =~= original.subrange(0, end));
        }
        cut.push(part);
        page += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(consumed(pages as int, base as int, extra as int) == len);
        assert(original.subrange(0, len as int) =~= original);
    }
    cut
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

/// A run as the writer's rules see it: how many items it holds and its level, 0 for rows and `h + 1` for edges to
/// pages of height `h`. A run at level `l` is cut into pages of height `l`.
pub(crate) struct Shape {
    pub(crate) len: usize,
    pub(crate) level: usize,
}

/// Whether `run` may be cut into pages of height `level` below the root: it is of that level and holds at least
/// `max / 2` items, so every page of the cut holds between `max / 2` and `max` (`balanced_fill`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (run.len > 0 && run.level == level && run.len >= max / 2),
))]
pub(crate) fn full(run: &Shape, level: usize, max: usize) -> bool {
    run.len > 0 && run.level == level && run.len >= max / 2
}

/// How the writer joins two neighbouring runs, `left` before `right` in key order.
pub(crate) enum JoinStep {
    /// The right run is empty: the left one stands.
    Left,
    /// The left run is empty: the right one stands.
    Right,
    /// Both are of one level: concatenated in key order (`join_runs`).
    Concat,
    /// The left run is below the right one's level: it joins the items of the right run's first page, and that
    /// join, cut, replaces the first edge.
    GraftLeft,
    /// The right run is below the left one's level: it joins the items of the left run's last page, and that join,
    /// cut, replaces the last edge.
    GraftRight,
}

/// Which way two neighbouring runs join. A run of a higher level is never grafted into a lower one, and runs of
/// two levels are never concatenated, so every page keeps items of one level only (one leaf depth).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == JoinStep::Right <==> left.len == 0,
        out == JoinStep::Left <==> left.len > 0 && right.len == 0,
        out == JoinStep::Concat <==> left.len > 0 && right.len > 0 && left.level == right.level,
        out == JoinStep::GraftLeft <==> left.len > 0 && right.len > 0 && left.level < right.level,
        out == JoinStep::GraftRight <==> left.len > 0 && right.len > 0 && right.level < left.level,
        out == JoinStep::GraftLeft ==> right.level >= 1,
        out == JoinStep::GraftRight ==> left.level >= 1,
))]
pub(crate) fn join_step(left: &Shape, right: &Shape) -> JoinStep {
    if left.len == 0 {
        JoinStep::Right
    } else if right.len == 0 {
        JoinStep::Left
    } else if left.level == right.level {
        JoinStep::Concat
    } else if left.level < right.level {
        JoinStep::GraftLeft
    } else {
        JoinStep::GraftRight
    }
}

/// What the writer does with a rewritten child's run inside a branch whose children are of height `level`.
pub(crate) enum Placement {
    /// The run is empty: nothing is added.
    Skip,
    /// The run is `full`: it is cut into pages of height `level`.
    Cut,
    /// The run is short and a sibling follows: it is carried and joined with that sibling's run.
    Carry,
    /// The run is short, the last, and pages stand before it: it is joined with the items of the page just before.
    JoinLeft,
    /// The run is short and the branch's whole content: it is handed up uncut, below the branch's level.
    Return,
}

/// Where a rewritten child's run goes (`next`: a sibling follows it; `left`: the branch already holds a page before
/// it). Only a `full` run is cut, and a short run is handed up only as the whole content of its branch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Placement::Skip <==> run.len == 0,
        out == Placement::Cut <==> run.len > 0 && run.level == level && run.len >= max / 2,
        out == Placement::Carry <==> run.len > 0 && !(run.level == level && run.len >= max / 2) && next,
        out == Placement::JoinLeft <==> run.len > 0 && !(run.level == level && run.len >= max / 2) && !next && left,
        out == Placement::Return <==> run.len > 0 && !(run.level == level && run.len >= max / 2) && !next && !left,
))]
pub(crate) fn placement(run: &Shape, level: usize, max: usize, next: bool, left: bool) -> Placement {
    if run.len == 0 {
        Placement::Skip
    } else if full(run, level, max) {
        Placement::Cut
    } else if next {
        Placement::Carry
    } else if left {
        Placement::JoinLeft
    } else {
        Placement::Return
    }
}

/// What the root over the rewritten content of the old root is.
pub(crate) enum Top {
    /// No item is left: the tree is empty.
    Empty,
    /// One edge is left: its page is the root.
    Edge,
    /// The run is cut into pages and lifted until one page is left.
    Pages,
}

/// The root rule. One edge is a page the writer cut below a root (half full), so it stands as the root; rows or
/// at least two edges become the root page when they fit one (`one_root_page`), and are cut into half-full pages
/// and lifted otherwise (`balanced_fill`, `lift_shrinks`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Top::Empty <==> run.len == 0,
        out == Top::Edge <==> run.len == 1 && run.level >= 1,
        out == Top::Pages <==> (run.len > 1 || (run.len == 1 && run.level == 0)),
))]
pub(crate) fn top(run: &Shape) -> Top {
    if run.len == 0 {
        Top::Empty
    } else if run.len == 1 && run.level >= 1 {
        Top::Edge
    } else {
        Top::Pages
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    /// A run that fits one page is cut into exactly one page: the root.
    pub proof fn one_root_page(count: nat, max: nat)
        requires 0 < count <= max,
        ensures page_total(count, max) == 1,
    {
        if count == max {
            assert(count / max == 1 && count % max == 0) by (nonlinear_arith) requires count == max, max > 0;
        } else {
            assert(count / max == 0 && count % max == count) by (nonlinear_arith) requires count < max, max > 0;
        }
    }

    /// Cutting at least two items with room for two per page leaves fewer pages than items, so lifting a run of edges
    /// ends with one page.
    pub proof fn lift_shrinks(count: nat, max: nat)
        requires count > 1, max >= 2,
        ensures page_total(count, max) < count,
    {
        let q = count / max;
        let r = count % max;
        assert(count == q * max + r && r < max) by (nonlinear_arith)
            requires max > 0, q == count / max, r == count % max;
        assert(2 * q <= count) by (nonlinear_arith) requires count == q * max + r, max >= 2;
        if r != 0 {
            assert(q + 1 < count) by (nonlinear_arith) requires count == q * max + r, max >= 2, r >= 1, count > 1;
        } else {
            assert(q < count) by (nonlinear_arith) requires count == q * max, max >= 2, count > 1;
        }
    }

    /// A join keeps a full side full: concatenating a run of at least `max / 2` items with any other of its level
    /// holds at least `max / 2`, and a graft, which puts the one or more pages of its inner cut in place of one edge,
    /// holds at least as many edges as the run it grafted into.
    pub proof fn join_keeps_full(side: nat, other: nat, inner_pages: nat, max: nat)
        requires side >= max / 2, inner_pages >= 1, side >= 1,
        ensures side + other >= max / 2, inner_pages + (side - 1) >= side, inner_pages + (side - 1) >= max / 2,
    {
    }
}
