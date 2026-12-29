//! What picked rows read, which is what a query operator relies on when it lends, copies or renames them.

use crate::picks::*;
use std::ops::Range;
use vstd::prelude::*;

verus! {

/// A mask containing hidden set bits cannot be reused, even if its raw bits cover the whole input.
fn all_set_with_hidden_bits(bits: usize, rows: usize, visible: usize, hidden: usize)
    requires bits == rows, visible + hidden == bits, hidden > 0,
{
    let fits = crate::selection_step::mask_fits(bits, rows);
    let reuse = crate::selection_step::null_slots_clear(visible, bits);
    let all = crate::selection_step::selects_all(visible, rows);
    assert(fits && !reuse && !all);
}

/// The rows that `rows` pick from `pages`.
pub open spec fn read<T>(pages: Seq<Seq<T>>, rows: Seq<Pick>) -> Seq<T> {
    Seq::new(rows.len(), |i: int| pages[rows[i].0 as int][rows[i].1 as int])
}

pub open spec fn lengths<T>(pages: Seq<Seq<T>>) -> spec_fn(int) -> int { |page: int| pages[page].len() as int }

/// The pages with the given numbers.
pub open spec fn listed<T>(pages: Seq<Seq<T>>, numbers: Seq<usize>) -> Seq<Seq<T>> {
    Seq::new(numbers.len(), |k: int| pages[numbers[k] as int])
}

/// The span of the first page, then that of the second, up to `count` pages.
#[verifier::opaque]
pub open spec fn joined<T>(pages: Seq<Seq<T>>, spans: Seq<Range<usize>>, count: int) -> Seq<T>
    decreases count,
{
    if count <= 0 { Seq::empty() }
    else {
        let span = spans[count - 1];
        joined(pages, spans, count - 1) + pages[count - 1].subrange(span.start as int, span.start + reach(span))
    }
}

/// PICKED-ROWS-1. Rows that are one run read as a slice of their page, so a slice may be lent for them.
fn a_run_reads_as_a_slice<T>(rows: &[Pick], Ghost(pages): Ghost<Seq<Seq<T>>>) -> (out: Option<(usize, Range<usize>)>)
    requires held(rows@, pages.len() as int, lengths(pages)),
    ensures
        out matches Some(run) ==> run.0 < pages.len() && run.1.end <= pages[run.0 as int].len()
            && read(pages, rows@) == pages[run.0 as int].subrange(run.1.start as int, run.1.end as int),
{
    let out = run_of(rows);
    proof {
        if out is Some {
            let run = out->Some_0;
            let last = rows@.len() - 1;
            assert(follows(rows@[last], run.0, run.1.start, last));
            assert(in_page(rows@[last], pages.len() as int, lengths(pages)));
            assert forall|i: int| 0 <= i < rows@.len() implies
                #[trigger] read(pages, rows@)[i] == pages[run.0 as int][run.1.start + i] by {
                assert(follows(rows@[i], run.0, run.1.start, i));
            }
            assert(read(pages, rows@) =~= pages[run.0 as int].subrange(run.1.start as int, run.1.end as int));
        }
    }
    out
}

/// PICKED-ROWS-2. The rows of one span of each page read as these parts of the pages, one after another.
proof fn spans_read_as_their_parts<T>(pages: Seq<Seq<T>>, spans: Seq<Range<usize>>, count: int)
    requires
        0 <= count <= spans.len(), spans.len() <= pages.len(), pages.len() <= usize::MAX,
        forall|page: int| 0 <= page < spans.len() ==> (#[trigger] spans[page]).start + reach(spans[page]) <= pages[page].len(),
    ensures read(pages, laid(spans, count)) == joined(pages, spans, count),
    decreases count,
{
    reveal(laid);
    reveal(joined);
    if count > 0 {
        let last = count - 1;
        let span = spans[last];
        let part = stretch(last, span.start as int, reach(span));
        spans_read_as_their_parts(pages, spans, last);
        assert(span.start + reach(span) <= usize::MAX);
        assert(read(pages, part) =~= pages[last].subrange(span.start as int, span.start + reach(span)));
        assert(read(pages, laid(spans, last) + part) =~= read(pages, laid(spans, last)) + read(pages, part));
    } else {
        assert(read(pages, laid(spans, count)) =~= joined(pages, spans, count));
    }
}

/// The rows that a copy of spans takes are these parts.
fn laid_out_spans_read_as_their_parts<T>(spans: &[Range<usize>], count: usize, Ghost(pages): Ghost<Seq<Seq<T>>>) -> (out: Vec<Pick>)
    requires
        spans@.len() <= pages.len(), pages.len() <= usize::MAX,
        forall|page: int| 0 <= page < spans@.len() ==>
            (#[trigger] spans@[page]).start + reach(spans@[page]) <= pages[page].len(),
    ensures read(pages, out@) == joined(pages, spans@, spans@.len() as int),
{
    proof { spans_read_as_their_parts(pages, spans@, spans@.len() as int); }
    laid_out(spans, count)
}

/// PICKED-ROWS-3. The rows over the pages that they name read as before, and still name rows that are there.
fn renamed_pages_read_the_same_rows<T>(rows: &[Pick], Ghost(pages): Ghost<Seq<Seq<T>>>) -> (out: (Vec<usize>, Vec<Pick>))
    requires held(rows@, pages.len() as int, lengths(pages)),
    ensures
        held(out.1@, out.0@.len() as int, lengths(listed(pages, out.0@))),
        read(listed(pages, out.0@), out.1@) == read(pages, rows@),
{
    let out = by_first_use(rows);
    proof {
        let own = listed(pages, out.0@);
        assert forall|i: int| 0 <= i < rows@.len() implies in_page(#[trigger] out.1@[i], out.0@.len() as int, lengths(own))
            && read(own, out.1@)[i] == read(pages, rows@)[i] by {
            assert(renamed(out.1@[i], rows@[i], out.0@));
            assert(in_page(rows@[i], pages.len() as int, lengths(pages)));
        }
        assert(read(own, out.1@) =~= read(pages, rows@));
    }
    out
}

/// What a row reads where some rows are absent.
pub open spec fn read_or_none<T>(pages: Seq<Seq<Option<T>>>, row: Option<Pick>) -> Option<T> {
    match row { Some(own) => pages[own.0 as int][own.1 as int], None => None }
}

/// PICKED-ROWS-4. Over the pages and one page more that holds a null, the filled picks read each row that is there, and null
/// for each that is absent.
fn absent_rows_read_as_null<T>(rows: &[Option<Pick>], pages: usize, Ghost(held): Ghost<Seq<Seq<Option<T>>>>) -> (out: Option<Vec<Pick>>)
    requires held.len() == pages,
    ensures out matches Some(picks) ==> picks@.len() == rows@.len()
        && forall|i: int| 0 <= i < rows@.len() ==>
            #[trigger] read(held.push(seq![None]), picks@)[i] == read_or_none(held, rows@[i]),
{
    let mut filled = NullFilled::new(pages, rows.len());
    let mut at = 0usize;
    proof { assert(rows@.take(0) =~= Seq::empty()); }
    while at < rows.len()
        invariant at <= rows@.len(), filled.over() == pages, filled.tells(rows@.take(at as int)),
        decreases rows@.len() - at,
    {
        if !filled.push(rows[at]) { return None; }
        proof { assert(rows@.take(at as int).push(rows@[at as int]) =~= rows@.take(at + 1)); }
        at += 1;
    }
    proof { assert(rows@.take(at as int) =~= rows@); }
    let (picks, _) = filled.finish();
    proof {
        let all = held.push(seq![None]);
        assert forall|i: int| 0 <= i < rows@.len() implies #[trigger] read(all, picks@)[i] == read_or_none(held, rows@[i]) by {
            assert(stands_for(picks@[i], rows@[i], pages as int));
            if rows@[i] is Some { assert(all[picks@[i].0 as int] == held[picks@[i].0 as int]); }
        }
    }
    Some(picks)
}

}
