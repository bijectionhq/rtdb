//! Which databases a feed still reads after a gap. The databases of a pool stand in a ring, in the order of their ids.
//!
//! A gap can hide a commit of any database, so the feed then reads the head of each. A second gap during that reading makes
//! the ring begin again where it stands, and it goes on past the end to the same place. So every database is read after the
//! last gap, and gaps that keep coming do not hold the ring at its first databases.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a ring ends.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Until {
    /// At the last database.
    End,
    /// At this database, once the ring has passed the last one and begun again.
    Wrap(u128),
    /// At this database.
    At(u128),
}

/// The databases whose heads are still to be read: those after `after`, up to `until`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Ring {
    pub after: Option<u128>,
    pub until: Until,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn framed(until: Until) -> (u8, Option<u128>) {
    match until {
        Until::End => (1u8, None),
        Until::Wrap(end) => (2u8, Some(end)),
        Until::At(end) => (3u8, Some(end)),
    }
}

pub(crate) open spec fn past(after: Option<u128>, db: u128) -> bool {
    match after { None => true, Some(low) => low < db }
}

/// Whether the ring still has to read `db`.
pub(crate) open spec fn owes(ring: Ring, db: u128) -> bool {
    match ring.until {
        Until::End => past(ring.after, db),
        Until::Wrap(end) => past(ring.after, db) || db <= end,
        Until::At(end) => past(ring.after, db) && db <= end,
    }
}

pub(crate) open spec fn still_owes(ring: Option<Ring>, db: u128) -> bool {
    match ring { None => false, Some(ring) => owes(ring, db) }
}

/// Whether a page of the databases after `ring.after` holds `db`, if it exists: the page ends at `last`, or at the last
/// database of the pool.
pub(crate) open spec fn paged(ring: Ring, last: Option<u128>, db: u128) -> bool {
    past(ring.after, db) && match last { None => true, Some(high) => db <= high }
}
}

/// How a stored ring states where it ends: a tag, and the database that the tag names if it names one. Tag 0 is no ring.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == framed(until)))]
pub(crate) fn until_frame(until: Until) -> (u8, Option<u128>) {
    match until {
        Until::End => (1, None),
        Until::Wrap(end) => (2, Some(end)),
        Until::At(end) => (3, Some(end)),
    }
}

/// Whether the tag of a stored ring names a database. `None` for a tag that no writer writes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|until: Until| (#[trigger] framed(until)).0 == tag ==> out == Some(framed(until).1 is Some),
    out is None <==> tag == 0 || tag > 3,
))]
pub(crate) fn names_end(tag: u8) -> Option<bool> {
    match tag {
        1 => Some(false),
        2 | 3 => Some(true),
        _ => None,
    }
}

/// Reads back what [`until_frame`] wrote, and nothing else.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(until) ==> framed(until) == (tag, end),
    out is None ==> forall|until: Until| #[trigger] framed(until) != (tag, end),
))]
pub(crate) fn until_of(tag: u8, end: Option<u128>) -> Option<Until> {
    match (tag, end) {
        (1, None) => Some(Until::End),
        (2, Some(end)) => Some(Until::Wrap(end)),
        (3, Some(end)) => Some(Until::At(end)),
        _ => None,
    }
}

/// The last database of a page that others follow, and the inner `None` for the page that ends the pool. The outer `None` is a
/// page without databases that says others follow: a reader could never pass it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if !more { Some(None::<u128>) } else if last is Some { Some(last) } else { None::<Option<u128>> },
))]
pub(crate) fn page_end(more: bool, last: Option<u128>) -> Option<Option<u128>> {
    match (more, last) {
        (false, _) => Some(None),
        (true, Some(last)) => Some(Some(last)),
        (true, None) => None,
    }
}

/// The ring that a gap makes necessary. It owes every database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures forall|db: u128| owes(out, db)))]
pub(crate) fn owe(ring: Option<Ring>) -> Ring {
    match ring {
        Some(Ring { after: Some(at), until: _ }) => Ring { after: Some(at), until: Until::Wrap(at) },
        Some(Ring { after: None, until: _ }) | None => Ring { after: None, until: Until::End },
    }
}

/// Whether the ring reads `db`, which stands on a page after `ring.after`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures past(ring.after, db) ==> out == (owes(ring, db)
    && (ring.until is Wrap ==> past(ring.after, db)))))]
pub(crate) fn takes(ring: Ring, db: u128) -> bool {
    match ring.until {
        Until::End | Until::Wrap(_) => true,
        Until::At(end) => db <= end,
    }
}

/// What the ring owes after a page. `next` is the last database of a page that others follow, and `None` for the page that
/// ends the pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|db: u128| #![auto] owes(ring, db) && !paged(ring, next, db) ==> still_owes(out, db),
))]
pub(crate) fn taken(ring: Ring, next: Option<u128>) -> Option<Ring> {
    match (ring.until, next) {
        (Until::End, None) => None,
        (Until::Wrap(end), None) => Some(Ring { after: None, until: Until::At(end) }),
        (Until::At(_), None) => None,
        (Until::At(end), Some(last)) => {
            if last >= end { None } else { Some(Ring { after: Some(last), until: ring.until }) }
        }
        (Until::End | Until::Wrap(_), Some(last)) => Some(Ring { after: Some(last), until: ring.until }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Reads the pool `1..=pool` in pages of two until the ring owes nothing.
    fn read(mut ring: Option<Ring>, pool: u128) -> Vec<u128> {
        let mut read = Vec::new();
        while let Some(at) = ring {
            let mut after = (1..=pool).filter(|db| at.after.is_none_or(|low| low < *db));
            let page: Vec<u128> = after.by_ref().take(2).collect();
            let more = after.next().is_some();
            read.extend(page.iter().copied().filter(|db| takes(at, *db)));
            ring = taken(at, page.last().copied().filter(|_| more));
        }
        read
    }

    #[test]
    fn a_stored_end_reads_back_and_no_other_frame_does() {
        for until in [Until::End, Until::Wrap(4), Until::At(u128::MAX)] {
            let (tag, end) = until_frame(until);
            assert_eq!(names_end(tag), Some(end.is_some()));
            assert_eq!(until_of(tag, end), Some(until));
        }
        assert_eq!([names_end(0), names_end(4)], [None; 2]);
        assert_eq!([until_of(1, Some(7)), until_of(2, None), until_of(4, None)], [None; 3]);
    }

    #[test]
    fn a_page_without_databases_is_followed_by_none() {
        assert_eq!(page_end(true, None), None);
        assert_eq!(page_end(false, Some(7)), Some(None));
        assert_eq!(page_end(true, Some(7)), Some(Some(7)));
    }

    #[test]
    fn a_ring_reads_every_database_once() {
        assert_eq!(read(Some(owe(None)), 5), vec![1, 2, 3, 4, 5]);
        assert_eq!(read(Some(owe(None)), 0), Vec::<u128>::new());
    }

    #[test]
    fn a_second_gap_reads_every_database_from_where_the_ring_stands() {
        let standing = Ring { after: Some(2), until: Until::End };
        assert_eq!(read(Some(owe(Some(standing))), 5), vec![3, 4, 5, 1, 2]);
        let wrapped = Ring { after: Some(1), until: Until::At(4) };
        assert_eq!(read(Some(owe(Some(wrapped))), 5), vec![2, 3, 4, 5, 1]);
        assert_eq!(read(Some(owe(Some(Ring { after: Some(5), until: Until::Wrap(3) }))), 5), vec![1, 2, 3, 4, 5]);
    }
}
