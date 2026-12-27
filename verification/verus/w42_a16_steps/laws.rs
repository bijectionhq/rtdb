//! Composition of scan admission with label lookup and of handler settlement with refusal classification.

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

fn a_typed_refusal_settles_only_an_ordinary_mutation() {
    let order = crate::status_step::handler_unsettled(true, true, true);
    let change = crate::status_step::handler_unsettled(false, true, true);
    let unknown = crate::status_step::handler_unsettled(false, true, false);
    assert(order && !change && unknown);
}

/// A stated refusal survives either wire carrier, even though their defaults differ.
proof fn the_sender_selects_the_same_class(told: Class)
    ensures
        outcome(Cause::Busy(Some(told))) == Outcome::Refused(told),
        outcome(Cause::InvalidRequest(Some(told))) == Outcome::Refused(told),
{
}

}
