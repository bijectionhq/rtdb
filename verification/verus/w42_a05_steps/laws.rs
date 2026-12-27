//! The admitted image budget and the final keeper check agree at every boundary.

use crate::checkpoint_w42_step::{answerable, available, fits, published};
use vstd::prelude::*;

verus! {

proof fn preflight_agrees_with_publication(limit: usize, envelope: usize, host: usize, image: usize)
    ensures
        fits(image as int, available(limit, envelope, host))
            == fits(envelope as int + host as int + image as int, limit as int),
{
}

proof fn the_last_byte_fits(limit: usize, envelope: usize, host: usize, room: usize)
    requires room as int == available(limit, envelope, host),
    ensures
        fits(envelope as int + host as int + room as int, limit as int),
        !fits(envelope as int + host as int + room as int + 1, limit as int),
{
}

/// Advancing the suffix after the keeper commit invalidates the read-back.
proof fn a_changed_end_cannot_confirm_the_same_publication(observed: Option<u64>, end: u64, later: u64)
    requires published(observed, end), later > end,
    ensures !published(observed, later),
{
}

/// Stopping the writer and replacing its epoch independently revoke a queued answer.
proof fn revocation_survives_either_change(stopped: bool, same_epoch: bool)
    ensures
        !answerable(true, same_epoch),
        !answerable(stopped, false),
{
}

}
