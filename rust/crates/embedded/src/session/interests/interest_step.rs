//! Decisions for one shared feed over an embedded snapshot.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Next<T> {
    Reply(T),
    Read,
    Wait,
}

pub(super) enum Contribution<T, E> {
    Ready(T),
    Wait,
    Drop { id: u64, anomaly: E },
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: feed_delivery = RTDB.Read.FeedPage.Assembly.pageDue
pub(super) open spec fn page_due(queued: bool, count: usize) -> bool {
    !queued && count > 0
}

}

/// An acknowledgement precedes every page, even after the last selection has left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Read <==> page_due(queued is Some, count),
    out is Wait <==> (queued is None && count == 0),
    queued matches Some(reply) ==> out == Next::Reply(reply),
))]
pub(super) fn next_notice<T>(queued: Option<T>, count: usize) -> Next<T> {
    match queued {
        Some(reply) => Next::Reply(reply),
        None if count == 0 => Next::Wait,
        None => Next::Read,
    }
}

/// A failed selection leaves the stream alone. A quiet cursor holds back the whole page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Drop <==> read is Err,
    out is Wait <==> read == Ok(None),
    read matches Err(error) ==> out == (Contribution::Drop { id, anomaly: error }),
    read matches Ok(Some(feed)) ==> out == Contribution::Ready(feed),
))]
pub(super) fn contribution<T, E>(id: u64, read: Result<Option<T>, E>) -> Contribution<T, E> {
    match read {
        Ok(Some(feed)) => Contribution::Ready(feed),
        Ok(None) => Contribution::Wait,
        Err(anomaly) => Contribution::Drop { id, anomaly },
    }
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: feed_delivery = RTDB.Read.FeedPage.Assembly.coveredCommit
pub(super) open spec fn covered_commit(commit: u64, through: u64) -> bool {
    commit <= through
}

}

/// Both the per-selection scan and the final merge include the last complete commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> covered_commit(version, through)))]
pub(super) fn includes(version: u64, through: u64) -> bool {
    version <= through
}
