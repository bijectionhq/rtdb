//! A time selects only among versions that no restore undid.

use crate::basis::RestoreLink;
use crate::coord::Version;
use crate::time_span::{chained, surviving_span, undid, TimeSearch};
use crate::timestamp::Timestamp;
use vstd::prelude::*;

verus! {

/// TIME-SPAN-1: a version that a search by time can select passes the check of an exact read against every restore of its line.
/// So a read as of an instant is refused for its time, with the restore named, and never for the version that it selected.
fn a_selected_version_was_never_undone(
    head: Version, asked: Timestamp, restores: &[RestoreLink], search: TimeSearch, version: u64, which: usize,
) -> (undone: bool)
    requires chained(restores@), which < restores@.len(), restores@[which as int].marker.0 <= head.0,
    ensures !undone,
{
    match surviving_span(head, asked, restores, search) {
        Ok(span) => {
            if version < span.first.0 || span.last.0 < version { return false; }
            assert(!undid(restores@[which as int], head, version));
            restores[which].span().contains(version)
        },
        Err(_) => false,
    }
}

}
