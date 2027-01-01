//! Which leg of a page's operation union each event takes, and where in that leg it lies.
//!
//! The writer places the events in page order and the reader names a row's operation from its tag alone, so a row reads
//! back as the operation it was written with, and a put as its own document.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::sequence::{rank, rank_of_prefix};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The legs in tag order. A page without a put layout has no put leg, and its redacted leg takes the put's tag.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: event_evidence
pub enum Leg {
    Delete,
    Erase,
    Put,
    Redacted,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unplaced {
    /// The page declares no put layout.
    NoPutLayout,
    /// The leg holds as many events as its offsets can name.
    Full,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn tag_of(leg: Leg, has_put: bool) -> Option<i8> {
    match leg {
        Leg::Delete => Some(0i8),
        Leg::Erase => Some(1i8),
        Leg::Put => if has_put { Some(2i8) } else { None },
        Leg::Redacted => Some(if has_put { 3i8 } else { 2i8 }),
    }
}

pub proof fn rank_grows(rows: Seq<Leg>, leg: Leg, i: int, j: int)
    requires 0 <= i <= j <= rows.len(),
    ensures rank(rows, leg, i) <= rank(rows, leg, j),
    decreases j - i,
{
    reveal(rank);
    if i < j { rank_grows(rows, leg, i, j - 1); }
}

}

/// The operation a row's tag names. `None` for a tag no leg has.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(leg) ==> tag_of(leg, has_put) == Some(tag),
        forall|leg: Leg| #[trigger] tag_of(leg, has_put) == Some(tag) ==> out == Some(leg),
))]
pub fn leg(tag: i8, has_put: bool) -> Option<Leg> {
    match tag {
        0 => Some(Leg::Delete),
        1 => Some(Leg::Erase),
        2 => Some(if has_put { Leg::Put } else { Leg::Redacted }),
        3 => if has_put { Some(Leg::Redacted) } else { None },
        _ => None,
    }
}

/// How many events of a page each leg holds so far.
pub struct LegCounts {
    has_put: bool,
    deletes: i32,
    erases: i32,
    puts: i32,
    redacted: i32,
}

/// The tag and offset columns of a page's operation union.
pub struct Legs {
    counts: LegCounts,
    tags: Vec<i8>,
    offsets: Vec<i32>,
}

#[cfg(verus_keep_ghost)]
verus! {
impl LegCounts {
    pub closed spec fn has_put(self) -> bool { self.has_put }

    pub closed spec fn length(self, leg: Leg) -> int {
        match leg {
            Leg::Delete => self.deletes as int,
            Leg::Erase => self.erases as int,
            Leg::Put => self.puts as int,
            Leg::Redacted => self.redacted as int,
        }
    }
}

impl Legs {
    pub closed spec fn has_put(self) -> bool { self.counts.has_put() }

    pub closed spec fn length(self, leg: Leg) -> int { self.counts.length(leg) }

    pub closed spec fn tags(self) -> Seq<i8> { self.tags@ }

    pub closed spec fn offsets(self) -> Seq<i32> { self.offsets@ }

    /// The columns are those of `rows`: each row has its leg's tag and lies after the leg's earlier rows.
    pub open spec fn holds(self, rows: Seq<Leg>) -> bool {
        &&& self.tags().len() == rows.len() && self.offsets().len() == rows.len()
        &&& forall|i: int| 0 <= i < rows.len() ==> tag_of(#[trigger] rows[i], self.has_put()) == Some(self.tags()[i])
        &&& forall|i: int| 0 <= i < rows.len() ==> #[trigger] self.offsets()[i] == rank(rows, rows[i], i)
        &&& forall|leg: Leg| #[trigger] self.length(leg) == rank(rows, leg, rows.len() as int)
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LegCounts {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.has_put() == has_put, forall|leg: Leg| #[trigger] out.length(leg) == 0,
    ))]
    pub fn new(has_put: bool) -> LegCounts {
        LegCounts {
            has_put, deletes: 0, erases: 0, puts: 0, redacted: 0,
        }
    }

    /// The tag and the offset of the next event of the page, which its leg then holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            final(self).has_put() == old(self).has_put(),
            out matches Ok((tag, at)) ==> {
                &&& tag_of(leg, old(self).has_put()) == Some(tag)
                &&& at == old(self).length(leg)
                &&& forall|each: Leg| #[trigger] final(self).length(each)
                    == old(self).length(each) + (if each == leg { 1int } else { 0int })
            },
            out == Err::<(i8, i32), Unplaced>(Unplaced::NoPutLayout) <==> leg is Put && !old(self).has_put(),
            out == Err::<(i8, i32), Unplaced>(Unplaced::Full) ==> old(self).length(leg) == i32::MAX,
    ))]
    pub fn place(&mut self, leg: Leg) -> Result<(i8, i32), Unplaced> {
        let (tag, at) = match leg {
            Leg::Delete => (0i8, self.deletes),
            Leg::Erase => (1i8, self.erases),
            Leg::Put => {
                if !self.has_put { return Err(Unplaced::NoPutLayout); }
                (2i8, self.puts)
            }
            Leg::Redacted => (if self.has_put { 3i8 } else { 2i8 }, self.redacted),
        };
        if at == i32::MAX { return Err(Unplaced::Full); }
        match leg {
            Leg::Delete => self.deletes = at + 1,
            Leg::Erase => self.erases = at + 1,
            Leg::Put => self.puts = at + 1,
            Leg::Redacted => self.redacted = at + 1,
        }
        Ok((tag, at))
    }

    /// How many events the leg holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.length(leg)))]
    pub fn held(&self, leg: Leg) -> i32 {
        match leg {
            Leg::Delete => self.deletes,
            Leg::Erase => self.erases,
            Leg::Put => self.puts,
            Leg::Redacted => self.redacted,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Legs {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.has_put() == has_put, out.holds(Seq::empty()),
    ))]
    pub fn new(has_put: bool, rows: usize) -> Legs {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(rank); }
        Legs {
            counts: LegCounts::new(has_put), tags: Vec::with_capacity(rows), offsets: Vec::with_capacity(rows),
        }
    }

    /// Places the next event of the page.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            final(self).has_put() == old(self).has_put(),
            out is Ok ==> forall|rows: Seq<Leg>| #[trigger] old(self).holds(rows) ==> final(self).holds(rows.push(leg)),
            out == Err::<(), Unplaced>(Unplaced::NoPutLayout) <==> leg is Put && !old(self).has_put(),
    ))]
    pub fn place(&mut self, leg: Leg) -> Result<(), Unplaced> {
        let (tag, at) = match self.counts.place(leg) {
            Ok(placed) => placed,
            Err(unplaced) => return Err(unplaced),
        };
        self.tags.push(tag);
        self.offsets.push(at);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|rows: Seq<Leg>| #[trigger] old(self).holds(rows) implies self.holds(rows.push(leg)) by {
                let all = rows.push(leg);
                assert forall|i: int| 0 <= i < all.len() implies
                    tag_of(#[trigger] all[i], self.has_put()) == Some(self.tags()[i]) by {
                    if i < rows.len() { assert(all[i] == rows[i]); }
                }
                assert forall|i: int| 0 <= i < all.len() implies #[trigger] self.offsets()[i] == rank(all, all[i], i) by {
                    rank_of_prefix(rows, leg, all[i], i);
                    assert(old(self).length(leg) == rank(rows, leg, rows.len() as int));
                    if i < rows.len() { assert(self.offsets()[i] == old(self).offsets()[i]); }
                }
                assert forall|each: Leg| #[trigger] self.length(each) == rank(all, each, all.len() as int) by {
                    reveal(rank);
                    rank_of_prefix(rows, leg, each, rows.len() as int);
                    assert(old(self).length(each) == rank(rows, each, rows.len() as int));
                }
            }
        }
        Ok(())
    }

    /// The columns, and how many deletes, erases and redacted events their legs hold. The put leg holds one document for
    /// each put, in page order.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.0@ == self.tags(), out.1@ == self.offsets(),
            out.2 == self.length(Leg::Delete), out.3 == self.length(Leg::Erase), out.4 == self.length(Leg::Redacted),
    ))]
    pub fn columns(self) -> (Vec<i8>, Vec<i32>, i32, i32, i32) {
        (self.tags, self.offsets, self.counts.deletes, self.counts.erases, self.counts.redacted)
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_row_reads_back_as_the_leg_it_was_placed_in() {
        for has_put in [false, true] {
            let rows: Vec<Leg> = [Leg::Redacted, Leg::Delete, Leg::Put, Leg::Erase, Leg::Put, Leg::Delete, Leg::Redacted]
                .into_iter().filter(|leg| has_put || *leg != Leg::Put).collect();
            let mut legs = Legs::new(has_put, rows.len());
            for row in &rows { legs.place(*row).unwrap(); }
            let (tags, offsets, deletes, erases, redacted) = legs.columns();
            assert_eq!((deletes, erases, redacted), (2, 1, 2));
            for (at, row) in rows.iter().enumerate() {
                assert_eq!(leg(tags[at], has_put), Some(*row));
                assert_eq!(offsets[at] as usize, rows[..at].iter().filter(|other| *other == row).count());
            }
        }
        assert_eq!(Legs::new(false, 1).place(Leg::Put), Err(Unplaced::NoPutLayout));
        assert_eq!((leg(3, false), leg(4, true), leg(-1, true)), (None, None, None));
    }

    #[test]
    fn a_full_leg_refuses_an_event_and_leaves_the_others_open() {
        let mut counts = LegCounts { has_put: true, deletes: i32::MAX, erases: 0, puts: i32::MAX - 1, redacted: 4 };
        assert_eq!(counts.place(Leg::Delete), Err(Unplaced::Full));
        assert_eq!(counts.place(Leg::Put), Ok((2, i32::MAX - 1)));
        assert_eq!(counts.place(Leg::Put), Err(Unplaced::Full));
        assert_eq!(counts.place(Leg::Redacted), Ok((3, 4)));
        assert_eq!([Leg::Delete, Leg::Erase, Leg::Put, Leg::Redacted].map(|leg| counts.held(leg)), [i32::MAX, 0, i32::MAX, 5]);
    }
}
