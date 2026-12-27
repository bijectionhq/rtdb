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
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Until {
    /// At the last database.
    End,
    /// At this database, once the ring has passed the last one and begun again.
    Wrap(u128),
    /// At this database.
    At(u128),
}

/// The databases whose heads are still to be read: those after `after`, up to `until`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Ring {
    pub after: Option<u128>,
    pub until: Until,
}

#[cfg(verus_keep_ghost)]
verus! {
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
