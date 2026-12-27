//! What shows that the applied prefix is current, and what an answer from it may say.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a database without a writer asks before it answers from its prefix.
pub(super) enum Witness<S> {
    /// Its writer. The append is the check.
    Writer,
    /// The register, which must still settle the database at the prefix.
    Settled,
    /// The seat, whose segment the register must still name.
    Segment(S),
}

/// What the head of a parked database lets a held answer do.
pub(super) enum Delivery { Leaves, Split, Gone }

/// How an answer that was judged without an append goes out.
pub(super) enum Judged {
    /// Its row is not acknowledged on this history.
    Unknown,
    /// From the acknowledged row.
    Recorded,
    /// At the version that it was judged at.
    Waiting,
}

/// Whether the prefix has an epoch above the one that its writer appends under.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (writer is Some && writer->Some_0 < applied),
))]
pub(super) fn is_deposed(applied: u64, writer: Option<u64>) -> bool {
    match writer {
        Some(epoch) => applied > epoch,
        None => false,
    }
}

/// Whether only the end of the log can show that the prefix is whole: no writer serves here, and the seat gives no word.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (serves || told)))]
pub(super) fn asks_log_end(serves: bool, told: bool) -> bool {
    !serves && !told
}

/// Whether a delivery follows the log. A settled prefix without a seat has none to follow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!seated && ready && !recovering)))]
pub(super) fn follows_log(seated: bool, ready: bool, recovering: bool) -> bool {
    seated || !ready || recovering
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Writer <==> writes,
        out is Settled <==> !writes && seat is None,
        out matches Witness::Segment(shown) ==> seat == Some(shown),
))]
pub(super) fn witness_of<S>(writes: bool, seat: Option<S>) -> Witness<S> {
    if writes { return Witness::Writer; }
    match seat {
        Some(seat) => Witness::Segment(seat),
        None => Witness::Settled,
    }
}

/// `split` is absent while the database has not ended, and says of an end whether a split caused it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Leaves <==> split is None,
        out is Split <==> split == Some(true),
))]
pub(super) fn delivery(split: Option<bool>) -> Delivery {
    match split {
        None => Delivery::Leaves,
        Some(true) => Delivery::Split,
        Some(false) => Delivery::Gone,
    }
}

/// `acknowledged` is absent for an answer that no row records, and says of a recorded one whether this history holds its row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unknown <==> acknowledged == Some(false),
        out is Recorded <==> acknowledged == Some(true),
))]
pub(super) fn judged(acknowledged: Option<bool>) -> Judged {
    match acknowledged {
        Some(false) => Judged::Unknown,
        Some(true) => Judged::Recorded,
        None => Judged::Waiting,
    }
}

/// Whether requests wait for a replay: only behind a writer that serves.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> serves == Some(true)))]
pub(super) fn is_foreground(serves: Option<bool>) -> bool {
    match serves {
        Some(serves) => serves,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ready && !seated),
))]
pub(super) fn settled_root(seated: bool, ready: bool) -> bool {
    !seated && ready
}
