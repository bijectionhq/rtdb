#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::{JoinLeft, Keyset, RankedCursor, LeftFault, LeftPage, LeftRank, Nearness, NearestFault};

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Message<T> { Left(LeftFault), Per, Fixed(T) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match fault {
        NearestFault::Left(issue) => Message::Left(issue),
        NearestFault::Per => Message::Per,
        NearestFault::Radius => Message::Fixed(radius),
        NearestFault::Section => Message::Fixed(section),
        NearestFault::Membership => Message::Fixed(membership),
        NearestFault::Cursor => Message::Fixed(cursor),
    },
))]
pub(super) fn nearest_message<T>(fault: NearestFault, radius: T, section: T, membership: T, cursor: T) -> Message<T> {
    match fault {
        NearestFault::Left(issue) => Message::Left(issue),
        NearestFault::Per => Message::Per,
        NearestFault::Radius => Message::Fixed(radius),
        NearestFault::Section => Message::Fixed(section),
        NearestFault::Membership => Message::Fixed(membership),
        NearestFault::Cursor => Message::Fixed(cursor),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if embedded { LeftPage::EmbeddedCursor } else { LeftPage::Ranked(limit) },
))]
pub(super) fn row_page(limit: u32, embedded: bool) -> LeftPage {
    if !embedded { LeftPage::Ranked(limit) } else { LeftPage::EmbeddedCursor }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match near {
        None => LeftRank::ImplicitVector,
        Some(Nearness::Exact) => LeftRank::ExactVector,
        Some(Nearness::Approximate { .. }) => LeftRank::ApproximateVector,
    },
))]
pub(super) fn vector_rank(near: Option<Nearness>) -> LeftRank {
    match near {
        Some(Nearness::Exact) => LeftRank::ExactVector,
        Some(Nearness::Approximate { .. }) => LeftRank::ApproximateVector,
        None => LeftRank::ImplicitVector,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if embedded { Err(()) } else { match pos {
        None => Ok(None),
        Some(JoinLeft::Rows(value)) => Ok(Some(value)),
        Some(JoinLeft::Ranked(_)) => Err(()),
    } },
))]
pub(super) fn resume_rows(embedded: bool, pos: Option<&JoinLeft>) -> Result<Option<&Keyset>, ()> {
    match (embedded, pos) {
        (false, None) => Ok(None),
        (false, Some(JoinLeft::Rows(value))) => Ok(Some(value)),
        (true, _) | (false, Some(JoinLeft::Ranked(_))) => Err(()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if embedded { Err(()) } else { match pos {
        None => Ok(None),
        Some(JoinLeft::Ranked(value)) => Ok(Some(value)),
        Some(JoinLeft::Rows(_)) => Err(()),
    } },
))]
pub(super) fn resume_ranked(embedded: bool, pos: Option<&JoinLeft>) -> Result<Option<&RankedCursor>, ()> {
    match (embedded, pos) {
        (false, None) => Ok(None),
        (false, Some(JoinLeft::Ranked(value))) => Ok(Some(value)),
        (true, _) | (false, Some(JoinLeft::Rows(_))) => Err(()),
    }
}
