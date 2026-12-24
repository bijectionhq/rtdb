//! How much of the interval that a reader asked for one change page gives.
//!
//! Only [`Interval::page`] makes a [`Coverage`], from the interval, the head, the position through which the batches were
//! read, and the place where the page stopped. A page that a restore holds back is therefore never called whole.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The interval of a change page: what was asked, and the position through which its batches are read.
#[derive(Clone, Copy)]
pub struct Interval {
    after: u64,
    end: u64,
    read: u64,
    applied: bool,
    descending: bool,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Reach {
    /// The page gives everything that was asked, or everything through the head where no end was asked.
    Whole,
    /// The head already holds more of the interval than the page gives.
    More,
    /// The page gives everything through the head, and the interval ends above the head.
    Ahead,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Coverage {
    through: u64,
    reach: Reach,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The last position of the interval that the head can answer.
pub open spec fn end_spec(until: Option<u64>, head: u64) -> u64 {
    match until {
        Some(until) if until < head => until,
        _ => head,
    }
}

impl Interval {
    pub closed spec fn asks(self, position: u64) -> bool { self.after < position <= self.end }

    /// The batches at `position` were read.
    pub closed spec fn is_read(self, position: u64) -> bool { position <= self.read }

    pub closed spec fn is_applied(self) -> bool { self.applied }

    pub closed spec fn fits(self) -> bool {
        self.after <= self.read <= self.end && (self.descending ==> self.read == self.end)
    }

    /// An early stop leaves a position that was read for a later page.
    pub closed spec fn stops_at(self, last: u64) -> bool {
        if self.descending { self.after < last <= self.read } else { self.after < last < self.read }
    }

    /// A page that ends at `through` leaves `position` to no later page.
    pub closed spec fn gives(self, through: u64, position: u64) -> bool {
        if self.descending { through < position } else { position <= through }
    }
}

impl Coverage {
    pub closed spec fn through_spec(self) -> u64 { self.through }

    pub closed spec fn reach_spec(self) -> Reach { self.reach }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Interval {
    /// `read` ends the batches of the page. It lies below the end of the interval only where a restore holds the page back:
    /// an ascending page then ends there, and a descending one is refused, since its newest part would be missing unseen.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires after <= read <= end_spec(until, head),
        ensures
            out is None <==> descending && read < end_spec(until, head),
            out matches Some(interval) ==> {
                &&& interval.fits()
                &&& forall|p: u64| #[trigger] interval.asks(p) == (after < p <= end_spec(until, head))
                &&& forall|p: u64| #[trigger] interval.is_read(p) == (p <= read)
                &&& interval.is_applied() == (until matches Some(until) ==> until <= head)
            },
    ))]
    pub fn new(after: u64, until: Option<u64>, head: u64, read: u64, descending: bool) -> Option<Self> {
        let (end, applied) = match until {
            Some(until) if until < head => (until, true),
            Some(until) => (head, until == head),
            None => (head, true),
        };
        if descending && read < end { return None; }
        Some(Self { after, end, read, applied, descending })
    }

    /// `last` is the cursor of a page that stopped before it gave every batch that was read.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            self.fits(),
            last matches Some(last) ==> self.stops_at(last),
        ensures
            out.reach_spec() is Whole ==> last is None && self.is_applied()
                && forall|p: u64| #[trigger] self.asks(p) ==> self.is_read(p) && self.gives(out.through_spec(), p),
            out.reach_spec() is More ==> exists|p: u64| #[trigger] self.asks(p) && !self.gives(out.through_spec(), p),
            last matches Some(last) ==> out.through_spec() == last,
    ))]
    pub fn page(self, last: Option<u64>) -> Coverage {
        let through = match last {
            Some(last) => last,
            None => if self.descending { self.after } else { self.read },
        };
        let reach = if last.is_some() || self.read < self.end {
            Reach::More
        } else if self.applied {
            Reach::Whole
        } else {
            Reach::Ahead
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            if reach is More {
                let left = if self.descending { through } else { (through + 1) as u64 };
                assert(self.asks(left) && !self.gives(through, left));
            }
        }
        Coverage { through, reach }
    }
}

impl Coverage {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.through_spec()))]
    pub fn through(self) -> u64 { self.through }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.reach_spec()))]
    pub fn reach(self) -> Reach { self.reach }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_page_is_whole_only_where_it_reaches_the_end_of_what_was_asked() {
        let page = |until, read, last| {
            let coverage = Interval::new(1, until, 12, read, false).unwrap().page(last);
            (coverage.through(), coverage.reach())
        };
        assert_eq!(page(Some(12), 12, None), (12, Reach::Whole));
        assert_eq!(page(Some(12), 3, None), (3, Reach::More), "a restore holds the page back");
        assert_eq!(page(None, 3, None), (3, Reach::More), "also without an end");
        assert_eq!(page(Some(12), 12, Some(4)), (4, Reach::More), "the limit ends the page");
        assert_eq!(page(Some(20), 12, None), (12, Reach::Ahead));
    }

    #[test]
    fn a_descending_page_is_refused_where_its_newest_part_is_held_back() {
        assert!(Interval::new(1, Some(12), 12, 3, true).is_none());
        let whole = Interval::new(3, Some(12), 12, 12, true).unwrap();
        assert_eq!(whole.page(None), Coverage { through: 3, reach: Reach::Whole });
        assert_eq!(whole.page(Some(11)), Coverage { through: 11, reach: Reach::More });
    }
}
