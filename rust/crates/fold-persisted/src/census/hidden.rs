//! Which stored rows an earlier table of the name left behind. The Verus area is `settled_values`.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::time::{EventHeader, EventOp, EventPosition};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::counted::predates_generation;
#[cfg(verus_keep_ghost)]
use super::counted::stale;

#[cfg(verus_keep_ghost)]
verus! {
/// The version of the commit that wrote an event, where the event names one.
pub open spec fn commit_of(position: Option<EventPosition>) -> Option<u64> {
    match position {
        Some(position) if position.transaction.0 >= 0 => Some(position.transaction.0 as u64),
        _ => None,
    }
}
}

/// The version of the commit that wrote an event at `position`. A row of the reader's own open transaction has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == commit_of(position)))]
pub fn commit_version(position: Option<EventPosition>) -> Option<u64> {
    match position {
        Some(position) => if position.transaction.0 >= 0 { Some(position.transaction.0 as u64) } else { None },
        None => None,
    }
}

/// Whether `event` is a row of an earlier table of the name, where a read shows the rows from version `shown_from` on.
/// The event of each put holds the position of its commit, so no payload is opened. A redaction without a position is kept,
/// because it hides the older versions of its key. A deletion or an erase shows no row and is kept too.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match event.op {
    EventOp::Put => stale(shown_from, commit_of(event.position)),
    EventOp::Redacted => commit_of(event.position) is Some && stale(shown_from, commit_of(event.position)),
    EventOp::Delete | EventOp::Erase => false,
}))]
pub fn hidden_by_drop(event: EventHeader, shown_from: u64) -> bool {
    let written = commit_version(event.position);
    match event.op {
        EventOp::Put => predates_generation(shown_from, written),
        EventOp::Redacted => written.is_some() && predates_generation(shown_from, written),
        EventOp::Delete | EventOp::Erase => false,
    }
}
