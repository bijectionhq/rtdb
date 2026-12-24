//! Whether the ranges that a history directory names tile its object and its pages.
//!
//! Each range starts at the byte where the one before it ends, and at the row after it or at the first row of the next
//! page. So a directory that [`Tiling`] accepts to its end leaves out no byte and no row and names none twice, and a
//! reader that skips a range by its keys knows what it skipped. `verification/verus/history_tiling` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub struct Span {
    pub page: u32,
    pub first_row: u32,
    pub rows: u32,
    pub offset: u64,
    pub length: u32,
}

pub enum Fault {
    /// The range is empty, or does not start where the one before it ends.
    Misplaced,
    /// The page has more rows than can be numbered.
    Rows,
    /// The range ends past the object.
    PastEnd,
}

pub struct Tiling {
    end: u64,
    /// The last page and the row after its last one.
    place: Option<(u32, u32)>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn end_of(spans: Seq<Span>) -> int {
    if spans.len() == 0 { 0 } else { spans.last().offset + spans.last().length }
}

/// `span` comes right after `spans` in an object of `limit` bytes.
pub open spec fn follows(spans: Seq<Span>, span: Span, limit: int) -> bool {
    &&& span.rows > 0 && span.length > 0
    &&& span.first_row + span.rows <= u32::MAX
    &&& span.offset == end_of(spans)
    &&& span.offset + span.length <= limit
    &&& if spans.len() == 0 {
        span.page == 0 && span.first_row == 0
    } else {
        ||| span.page == spans.last().page && span.first_row == spans.last().first_row + spans.last().rows
        ||| span.page == spans.last().page + 1 && span.first_row == 0
    }
}

#[verifier::opaque]
pub open spec fn tiles(spans: Seq<Span>, limit: int) -> bool {
    forall|i: int| 0 <= i < spans.len() ==> follows(spans.take(i), #[trigger] spans[i], limit)
}

pub proof fn tiles_at(spans: Seq<Span>, limit: int, i: int)
    requires tiles(spans, limit), 0 <= i < spans.len(),
    ensures follows(spans.take(i), spans[i], limit),
{
    reveal(tiles);
}

impl Tiling {
    /// `spans` were accepted so far.
    pub closed spec fn holds(self, spans: Seq<Span>, limit: int) -> bool {
        &&& tiles(spans, limit)
        &&& self.end == end_of(spans)
        &&& match self.place {
            None => spans.len() == 0,
            Some((page, after)) => spans.len() > 0 && page == spans.last().page
                && after == spans.last().first_row + spans.last().rows,
        }
    }

    pub proof fn accepted(self, spans: Seq<Span>, limit: int)
        requires self.holds(spans, limit),
        ensures tiles(spans, limit),
    {
    }
}

proof fn tiles_grow(spans: Seq<Span>, span: Span, limit: int)
    requires tiles(spans, limit), follows(spans, span, limit),
    ensures tiles(spans.push(span), limit),
{
    let all = spans.push(span);
    reveal(tiles);
    assert forall|i: int| 0 <= i < all.len() implies follows(all.take(i), #[trigger] all[i], limit) by {
        if i < spans.len() {
            assert(all.take(i) =~= spans.take(i));
            assert(all[i] == spans[i]);
        } else {
            assert(all.take(i) =~= spans);
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Tiling {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures forall|limit: int| #[trigger] out.holds(Seq::empty(), limit)))]
    pub fn new() -> Tiling {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(tiles); }
        Tiling { end: 0, place: None }
    }

    /// Accepts the next range of an object of `limit` bytes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|spans: Seq<Span>| #[trigger] old(self).holds(spans, limit as int) ==> {
            &&& out is Ok <==> follows(spans, *span, limit as int)
            &&& out is Ok ==> final(self).holds(spans.push(*span), limit as int)
        },
    ))]
    pub fn accept(&mut self, span: &Span, limit: u64) -> Result<(), Fault> {
        let placed = match self.place {
            None => span.page == 0 && span.first_row == 0,
            Some((page, after)) => (span.page == page && span.first_row == after)
                || (page < u32::MAX && span.page == page + 1 && span.first_row == 0),
        };
        if !placed || span.rows == 0 || span.length == 0 || span.offset != self.end { return Err(Fault::Misplaced); }
        let after = match span.first_row.checked_add(span.rows) {
            Some(after) => after,
            None => return Err(Fault::Rows),
        };
        let end = match span.offset.checked_add(span.length as u64) {
            Some(end) => end,
            None => return Err(Fault::PastEnd),
        };
        if end > limit { return Err(Fault::PastEnd); }
        self.end = end;
        self.place = Some((span.page, after));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|spans: Seq<Span>| #[trigger] old(self).holds(spans, limit as int) implies
                follows(spans, *span, limit as int) && self.holds(spans.push(*span), limit as int) by {
                tiles_grow(spans, *span, limit as int);
                assert(spans.push(*span).last() == *span);
            }
        }
        Ok(())
    }

    /// Whether the ranges accepted so far end at `limit`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|spans: Seq<Span>| #[trigger] self.holds(spans, limit as int) ==> out == (end_of(spans) == limit),
    ))]
    pub fn reaches(&self, limit: u64) -> bool { self.end == limit }
}

#[cfg(test)]
mod tests {
    use super::{Fault, Span, Tiling};

    fn accepts(spans: &[(u32, u32, u32, u64, u32)], limit: u64) -> bool {
        let mut tiling = Tiling::new();
        let placed = spans.iter().all(|&(page, first_row, rows, offset, length)| {
            tiling.accept(&Span { page, first_row, rows, offset, length }, limit).is_ok()
        });
        placed && tiling.reaches(limit)
    }

    #[test]
    fn only_ranges_that_leave_no_gap_are_accepted() {
        assert!(accepts(&[], 0));
        assert!(accepts(&[(0, 0, 5, 0, 10), (0, 5, 2, 10, 4), (1, 0, 1, 14, 6)], 20));
        for refused in [
            &[(0, 0, 5, 0, 10)][..],
            &[(1, 0, 5, 0, 20)],
            &[(0, 1, 5, 0, 20)],
            &[(0, 0, 0, 0, 20)],
            &[(0, 0, 5, 1, 19)],
            &[(0, 0, 5, 0, 21)],
            &[(0, 0, 5, 0, 10), (0, 6, 2, 10, 10)],
            &[(0, 0, 5, 0, 10), (0, 4, 2, 10, 10)],
            &[(0, 0, 5, 0, 10), (2, 0, 2, 10, 10)],
            &[(0, 0, 5, 0, 10), (1, 0, 2, 9, 11)],
        ] {
            assert!(!accepts(refused, 20), "{refused:?}");
        }
    }

    #[test]
    fn a_row_or_an_offset_past_its_number_is_refused() {
        let mut tiling = Tiling::new();
        assert!(tiling.accept(&Span { page: 0, first_row: 0, rows: u32::MAX, offset: 0, length: 1 }, u64::MAX).is_ok());
        let past = Span { page: 0, first_row: u32::MAX, rows: 1, offset: 1, length: 1 };
        assert!(matches!(tiling.accept(&past, u64::MAX), Err(Fault::Rows)));
    }
}
