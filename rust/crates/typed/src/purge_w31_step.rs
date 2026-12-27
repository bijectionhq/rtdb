//! When the lines of a purge report stand, and which times they may state.
//!
//! `verification/verus/w31_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The time that a line counts with. An owed line has none, whatever it states.
pub(super) open spec fn counted(pending: bool, settled: Option<i64>) -> Option<i64> {
    if pending { None } else { settled }
}

/// A line that states no time is owed, and one that states a time had it by `observed`.
pub(super) open spec fn dated(pending: bool, settled: Option<i64>, observed: i64) -> bool {
    match settled { Some(at) => at <= observed, None => pending }
}

}

/// Whether a line of a report observed at `observed` has a time that it can have.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> dated(pending, settled, observed)))]
pub(super) fn line_dated(pending: bool, settled: Option<i64>, observed: i64) -> bool {
    match settled {
        Some(at) => at <= observed,
        None => pending,
    }
}

/// The time that a line brings to its record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == counted(pending, settled),
    pending ==> out is None,
))]
pub(super) fn counted_time(pending: bool, settled: Option<i64>) -> Option<i64> {
    if pending { None } else { settled }
}

/// When the live files stopped holding the rows. Without a durable log they go with the image that `published` dates.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if durable { settled } else { published }))]
pub(super) fn physical_time(durable: bool, published: Option<i64>, settled: Option<i64>) -> Option<i64> {
    if durable { settled } else { published }
}

/// Whether what holds the frames of a log is told of a database of the report, and of a time before the report.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> listed && (since matches Some(at) ==> at <= observed),
))]
pub(super) fn hold_stands(listed: bool, since: Option<i64>, observed: i64) -> bool {
    match since {
        Some(at) => listed && at <= observed,
        None => listed,
    }
}

/// Whether a report without a durable settlement names nothing that only a durable log can have.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> regions > 0 || holds > 0))]
pub(super) fn local_settled(regions: usize, holds: usize) -> bool {
    regions == 0 && holds == 0
}
