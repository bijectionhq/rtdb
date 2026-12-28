//! A page patch removes what an erase names, and nothing else.

use super::slot_step::slot_for;
use crate::mask_step::{Slot, reads};
use rtdb_storage_encoding::time::EventOp;
use vstd::prelude::*;

verus! {

/// PAGE-SLOTS-1: a version that no erase names is not touched.
fn a_version_that_no_erase_names_stays(op: EventOp, evidence: bool) -> (out: Option<Slot>)
    ensures out is None,
{
    slot_for(op, None, evidence)
}

/// PAGE-SLOTS-2: where the patch leaves a named version as it is, a read of the file shows the same as one that applies the erase.
fn a_version_that_is_left_reads_as_the_erase_says(op: EventOp, named: Option<Slot>, evidence: bool, Ghost(closed): Ghost<bool>) -> (out: Option<Slot>)
    ensures reads(op, out, closed) == reads(op, named, closed),
{
    slot_for(op, named, evidence)
}

/// PAGE-SLOTS-3: a named version that stores evidence becomes a slot, which has none.
fn evidence_does_not_outlast_the_erase(op: EventOp, named: Slot) -> (out: Option<Slot>)
    requires !(op is Erase),
    ensures out == Some(named),
{
    slot_for(op, Some(named), true)
}

}
