//! Composition of scan admission with label lookup and of pin settlement with wire classification.

use crate::adapter_read_w42_step::{accessible, lookup};
use crate::storage_w42_step::{Cause, Class, Outcome, outcome};
use vstd::prelude::*;

verus! {

/// A row scan that checks a label without fetching a row has both place access and the exact stored key.
proof fn index_only_rows_have_both_checks<C>(
    overlays: bool, places: bool, split: bool, column: C, stored: bool, indexed: bool,
)
    requires
        accessible(overlays, true, places, split),
        !lookup(column, stored, indexed).0,
    ensures
        places && !overlays && !split,
        stored && indexed && lookup(column, stored, indexed).1 == Some(column),
{
}

/// The more specific pin reason has the same failure class as the unavailable service it describes.
fn pin_settlement_preserves_the_failure(may_have_applied: bool) {
    let unsettled = crate::status_step::pin_untaken(true, may_have_applied);
    let reason = if unsettled { Cause::PinFloorUntaken } else { Cause::Unavailable };
    assert(unsettled == may_have_applied);
    assert(outcome(reason) == outcome(Cause::Unavailable) && outcome(reason) == Outcome::Transient);
}

/// A stated refusal survives either wire carrier, even though their defaults differ.
proof fn the_sender_selects_the_same_class(told: Class)
    ensures
        outcome(Cause::Busy(Some(told))) == Outcome::Refused(told),
        outcome(Cause::InvalidRequest(Some(told))) == Outcome::Refused(told),
{
}

}
