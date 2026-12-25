//! An erase reaches a restored database twice: each read hides the value, and the erase's job removes its bytes.
//!
//! A restore makes a new root out of the root under the parked head. No writer runs meanwhile, so the new root knows of no
//! erase that the old one did not know. An erase that is accepted later, in the database or in an ancestor, is therefore still
//! owed after the restore: its review holds, and it wakes the database, whose writer resolves the erase.

use crate::{frame_bound, mask_step::{EventMask, Slot, reaching}, time::EventOp};
use vstd::prelude::*;

verus! {

/// What a root says of one erase.
pub struct Root {
    pub version: u64,
    /// The erase lies in the history that the database shares with its issuer.
    pub shared: bool,
    /// The version with which the database first recorded a mask of this erase or of a later one.
    pub mask: Option<u64>,
}

pub open spec fn within(at: Option<u64>, version: u64) -> bool { at matches Some(at) ==> at <= version }

/// `shown` is what a restore made of `under`. Its record is no mask, and compaction of the masks keeps the last one.
pub open spec fn restored(under: Root, shown: Root) -> bool {
    &&& under.version < shown.version
    &&& shown.shared == under.shared
    &&& shown.mask is Some <==> under.mask is Some
    &&& within(under.mask, under.version) && within(shown.mask, under.version)
}

/// LAW: a restored root answers for an erase exactly if the root under it did. A restore neither ends the wait for an erase
/// nor begins it again. `resolution` is the database's own record of it, which only a writer appends.
pub fn a_restored_root_answers_as_the_root_under_it(
    under: Root, shown: Root, position: u64, by_unit: bool, resolution: Option<u64>,
) -> (out: (Option<u64>, Option<u64>))
    requires
        restored(under, shown),
        under.shared ==> position <= under.version,
        within(resolution, under.version),
    ensures
        out.0 is Some <==> out.1 is Some,
{
    let before = frame_bound::ordered(under.shared, position, under.mask, by_unit, resolution);
    let after = frame_bound::ordered(shown.shared, position, shown.mask, by_unit, resolution);
    (frame_bound::reflected(under.version, before), frame_bound::reflected(shown.version, after))
}

/// LAW: an erase of an ancestor that the root under a restore did not know is owed by the restored root, whatever its
/// version. So its review can't end before a writer of this database has resolved it and published a root past it.
pub fn an_erase_accepted_since_is_owed(
    under: Root, shown: Root, position: u64, by_unit: bool, resolution: Option<u64>,
) -> (out: Option<u64>)
    requires
        restored(under, shown),
        !under.shared,
        under.mask is None,
    ensures
        out is None,
{
    let ordered = frame_bound::ordered(shown.shared, position, shown.mask, by_unit, resolution);
    frame_bound::reflected(shown.version, ordered)
}

/// LAW: until then no read shows the value, whatever cut the database was restored to. The read's own reading of the ledger
/// has all that was `accepted` when the read began, and `slot` is what that reading leaves of the version.
pub fn no_erased_value_comes_back(
    op: EventOp, slot: Option<Slot>, closed: bool, erase: Ghost<u64>, accepted: Ghost<u64>, now: Ghost<Option<u64>>,
) -> (out: EventMask)
    requires
        erase@ <= accepted@,
        reaching(now@, Some(accepted@)),
        reaching(now@, Some(erase@)) ==> slot is Some,
    ensures
        out.leaves(op) != Some(EventOp::Put),
{
    EventMask::of(op, slot, closed)
}

}
