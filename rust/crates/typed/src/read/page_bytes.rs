//! The bytes of a page of rows under the caller's ceiling: which row still fits, and what is said of one that does not.
//!
//! A row is weighed with what has to stand beside it if the page ends there, which is its cursor and any footprint. So a page
//! that holds a row can always end after it.
//!
//! The Verus area is `page_bytes`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a page does with the next row.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Room {
    /// The page holds it.
    Taken,
    /// The page ends before it, after a row that it holds.
    Ends,
    /// It is the page's first row, and the page needs this many bytes to hold it.
    TooLarge(u64),
    /// Its size has no number.
    Unmeasured,
}

/// The ceiling, and what the rows of the page take of it.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct PageBytes {
    cap: u64,
    kept: u64,
    holds_row: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

impl PageBytes {
    pub closed spec fn cap_of(self) -> int { self.cap as int }
    pub closed spec fn kept(self) -> int { self.kept as int }
    pub closed spec fn holds_row(self) -> bool { self.holds_row }

    /// Whether the page can end with `beside` after what it holds.
    pub(super) open spec fn has_room(self, beside: Option<u64>) -> bool {
        beside is Some && self.kept() + beside->0 <= self.cap_of()
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PageBytes {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.cap_of() == cap, out.kept() == 0, !out.holds_row()))]
    pub(super) fn new(cap: u64) -> Self { Self { cap, kept: 0, holds_row: false } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.cap_of()))]
    pub(super) fn cap(&self) -> u64 { self.cap }

    /// Weighs the next row, with what stands `beside` it if the page ends there. `None` is a size without a number.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            final(self).cap_of() == old(self).cap_of(),
            // The page takes each row that fits, and can then end after it.
            out is Taken == (row is Some && beside is Some && old(self).kept() + row->0 + beside->0 <= old(self).cap_of()),
            out is Taken ==> final(self).holds_row() && final(self).kept() == old(self).kept() + row->0
                && final(self).has_room(beside),
            !(out is Taken) ==> *final(self) == *old(self),
            // It never ends without a row, because nothing would then say where the next one starts.
            out is Ends ==> old(self).holds_row(),
            out matches Room::TooLarge(needed) ==> !old(self).holds_row() && needed > old(self).cap_of()
                && needed == old(self).kept() + row->0 + beside->0,
            out is Unmeasured == (row is None || beside is None || old(self).kept() + row->0 + beside->0 > u64::MAX),
    ))]
    pub(super) fn take(&mut self, row: Option<u64>, beside: Option<u64>) -> Room {
        let (Some(row), Some(beside)) = (row, beside) else { return Room::Unmeasured };
        if row > u64::MAX - self.kept { return Room::Unmeasured; }
        let kept = self.kept + row;
        if beside > u64::MAX - kept { return Room::Unmeasured; }
        let needed = kept + beside;
        if needed > self.cap {
            return if self.holds_row { Room::Ends } else { Room::TooLarge(needed) };
        }
        self.kept = kept;
        self.holds_row = true;
        Room::Taken
    }

    /// Weighs one more part of a page that is whole already, and says whether it fits. `None` is a size without a number.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            final(self).cap_of() == old(self).cap_of(),
            out == (part is Some && old(self).kept() + part->0 <= old(self).cap_of()),
            final(self).kept() == old(self).kept() + (if out { part->0 as int } else { 0 }),
    ))]
    pub(super) fn holds(&mut self, part: Option<u64>) -> bool {
        if !self.ends_with(part) { return false; }
        let Some(part) = part else { return false };
        self.kept += part;
        true
    }

    /// Whether the page can end with another cursor than that of its last row.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.has_room(beside)))]
    pub(super) fn ends_with(&self, beside: Option<u64>) -> bool {
        match beside {
            Some(beside) => self.kept <= self.cap && beside <= self.cap - self.kept,
            None => false,
        }
    }
}

/// Accumulates one answer, including every side of a join. An excess or an unrepresentable
/// charge is sticky. A caller that requested no limit need not walk any row buffers.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct AnswerCharge {
    page: Option<PageBytes>,
    exceeded: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
impl AnswerCharge {
    pub closed spec fn admitted(self) -> bool { !self.exceeded }

    pub closed spec fn ceiling(self) -> Option<u64> {
        match self.page {
            None => None,
            Some(page) => Some(page.cap),
        }
    }

    pub closed spec fn used(self) -> int {
        match self.page {
            None => 0,
            Some(page) => page.kept(),
        }
    }

    pub open spec fn accepts(self, bytes: Option<u64>) -> bool {
        match self.ceiling() {
            None => true,
            Some(cap) => bytes is Some && self.used() + bytes->0 <= cap,
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AnswerCharge {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.ceiling() == limit, out.used() == 0, out.admitted() == (limit != Some(0u64)),
    ))]
    pub fn new(limit: Option<u64>) -> Self {
        match limit {
            Some(cap) => Self { page: Some(PageBytes::new(cap)), exceeded: cap == 0 },
            None => Self { page: None, exceeded: false },
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).ceiling() == old(self).ceiling(),
        final(self).admitted() == (old(self).admitted() && old(self).accepts(bytes)),
        final(self).used() == old(self).used() + (if old(self).ceiling() is Some && old(self).accepts(bytes) {
            bytes->0 as int
        } else { 0 }),
    ))]
    pub(super) fn hold(&mut self, bytes: Option<u64>) {
        if let Some(page) = &mut self.page {
            let fits = page.holds(bytes);
            self.exceeded = self.exceeded || !fits;
        }
    }

    /// The ceiling for the next component of a single answer.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self.ceiling() {
            None => None,
            Some(cap) => if self.admitted() && self.used() <= cap {
                Some((cap - self.used()) as u64)
            } else { Some(0u64) },
        },
    ))]
    pub(super) fn remaining(&self) -> Option<u64> {
        match &self.page {
            None => None,
            Some(page) if self.exceeded || page.kept > page.cap => Some(0),
            Some(page) => Some(page.cap - page.kept),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.admitted()))]
    pub fn fits(&self) -> bool { !self.exceeded }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.ceiling() is Some)))]
    pub(super) fn limited(&self) -> bool { self.page.is_some() }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unlimited_and_zero_caps_differ_even_for_empty_answers() {
        let mut free = AnswerCharge::new(None);
        assert!(!free.limited());
        free.hold(None);
        assert!(free.fits());
        let mut zero = AnswerCharge::new(Some(0));
        assert!(zero.limited());
        zero.hold(Some(0));
        assert!(!zero.fits());
    }

    #[test]
    fn a_whole_page_is_weighed_by_each_of_its_parts() {
        let mut page = PageBytes::new(10);
        assert!(page.holds(Some(4)) && page.holds(Some(6)) && page.holds(Some(0)));
        assert!(!page.holds(Some(1)) && !page.holds(None) && !page.holds(Some(u64::MAX)));
        assert_eq!(page, PageBytes { cap: 10, kept: 10, holds_row: false });
    }

    #[test]
    fn a_page_takes_what_fits_with_its_cursor_and_ends_after_a_row() {
        let mut page = PageBytes::new(10);
        assert_eq!(page.take(Some(8), Some(3)), Room::TooLarge(11));
        assert_eq!(page.take(Some(4), Some(6)), Room::Taken);
        assert_eq!(page.take(Some(4), Some(3)), Room::Ends);
        assert_eq!(page.take(Some(4), Some(2)), Room::Taken);
        assert!(page.ends_with(Some(2)) && !page.ends_with(Some(3)) && !page.ends_with(None));
        assert_eq!(page.take(Some(u64::MAX), Some(1)), Room::Unmeasured);
        assert_eq!(page.take(None, Some(1)), Room::Unmeasured);
        assert_eq!(page, PageBytes { cap: 10, kept: 8, holds_row: true });
    }
}
