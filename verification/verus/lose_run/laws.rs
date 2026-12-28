//! The End of a lost database, the legal holds that it leaves, and what a call may do with an answer that it did not get.

use crate::drain_step::HoldRecord;
use vstd::prelude::*;

verus! {

/// One legal hold of a lost database, from the End of the log to the slot that the hold has left.
ghost struct Left {
    /// The head ended lost.
    ended: bool,
    /// The collection pass is due.
    due: bool,
    /// The record of lost holds exists. Until then the hold counts as told.
    opened: bool,
    /// The masking mark of the lost database is closed.
    closed: bool,
    /// The hold is in the fence slot of its family.
    in_slot: bool,
    /// What the record says of the hold.
    record: HoldRecord,
}

/// One stored step after the End was sent. Any run can take it: the passes, a gate that meets the hold, and the custodian.
ghost enum Step {
    End,
    Arm,
    /// The record is written, create-only.
    Open { told: bool },
    /// The mark closes, which needs the record.
    Close,
    /// The hold is put on the record.
    HandOver,
    /// The hold leaves the slot, where the shipped rule lets it.
    Free,
    /// A delayed writer of the lost database puts the hold into the slot again.
    Late,
    Decide,
}

}
