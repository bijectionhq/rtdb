//! Who asks for a recovery image, which cut a holder ships, and when a pass over the Cell has failed.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a serving node can ship its held databases.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (no_cell || no_coordinator || no_period),
))]
pub(super) fn holder_configured(no_cell: bool, no_coordinator: bool, no_period: bool) -> bool {
    !no_cell && !no_coordinator && !no_period
}

/// Whether the designated node can run its cadence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (no_cell || no_period),
))]
pub(super) fn shipper_configured(no_cell: bool, no_period: bool) -> bool {
    !no_cell && !no_period
}

/// Whether the witness answered with the barrier that was reserved.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_cell && answered == reserved),
))]
pub(super) fn is_reserved(same_cell: bool, answered: u64, reserved: u64) -> bool {
    same_cell && answered == reserved
}

/// Whether a peer may ask for a shipment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (member && same_cell && same_pool),
))]
pub(super) fn may_ask(member: bool, same_cell: bool, same_pool: bool) -> bool {
    member && same_cell && same_pool
}

/// Whether a shipment names a cut that its barrier froze for a holder. A parked database has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (asked_here && frozen_here && barrier == asked && listed && !parked),
))]
pub(super) fn is_frozen(asked_here: bool, frozen_here: bool, barrier: u64, asked: u64, listed: bool, parked: bool) -> bool {
    asked_here && frozen_here && barrier == asked && listed && !parked
}

/// Whether an image ends at the cut of its barrier: the epoch of the writer, the position and its recorded time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> image == cut,
))]
pub(super) fn reaches_cut(image: (u64, u64, i64), cut: (u64, u64, i64)) -> bool {
    image.0 == cut.0 && image.1 == cut.1 && image.2 == cut.2
}

/// Whether every part of an image is of the barrier's database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bucket && base && !foreign_suffix),
))]
pub(super) fn is_of_database(bucket: bool, base: bool, foreign_suffix: bool) -> bool {
    bucket && base && !foreign_suffix
}

/// Whether a database without an image had none after the pass before either. That pass published no point and told it, or its
/// point named the database without a cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (remembered || (named && !had_image)),
))]
pub(super) fn missed_again(remembered: bool, named: bool, had_image: bool) -> bool {
    remembered || (named && !had_image)
}

/// Whether a pass fails: something was refused, and nothing was confirmed. A Cell without a database does not fail.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (confirmed == 0 && refused),
))]
pub(super) fn pass_failed(confirmed: usize, refused: bool) -> bool {
    refused && confirmed == 0
}
