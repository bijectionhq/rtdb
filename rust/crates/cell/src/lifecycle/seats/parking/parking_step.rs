//! Whether a writer may still park for what it was asked, and what the record takes of its end.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an idle park ends beside the tenure of its writer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Transient {
    No,
    /// The writer woke for an erase alone. The database stays suspended at its new end.
    Erase,
    /// The writer restored the database, which ends the suspension.
    Restored,
}

/// `transient` says that the writer was admitted under a suspension, and `restored` that its log holds a restore above the cut of
/// that suspension.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is No <==> !(idle && transient),
    out is Restored <==> idle && transient && restored,
))]
pub(super) fn transient_end(idle: bool, transient: bool, restored: bool) -> Transient {
    match (idle && transient, restored) {
        (false, _) => Transient::No,
        (true, true) => Transient::Restored,
        (true, false) => Transient::Erase,
    }
}

/// Whether the receipt of a packet that ends at `end` is that of a log that is parked at `through`. Position zero has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (through > 0 && end == through)))]
pub(in crate::lifecycle::seats) fn is_of_end(end: u64, through: u64) -> bool {
    through > 0 && end == through
}

/// Whether a parked database needs a pass that comes back: it is suspended, or stays so after an erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !suspends && !erases))]
pub(super) fn arms_pass(suspends: bool, erases: bool) -> bool {
    suspends || erases
}

/// No observation of the serving writer gives no authority to park.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held == Some(true)))]
pub(super) fn park_tenure_step(held: Option<bool>) -> bool {
    matches!(held, Some(true))
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct SeatChanged;

/// A matching suspension confirms the revision that was read back, even after a lost reply.
/// A different standing permits another compare only under the original seat.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    confirmed ==> out == Ok(Some(revision)),
    !confirmed && same_seat ==> out == Ok(None),
    !confirmed && !same_seat ==> out == Err(SeatChanged),
))]
pub(super) fn suspension_readback_step(confirmed: bool, same_seat: bool, revision: u64) -> Result<Option<u64>, SeatChanged> {
    if confirmed { Ok(Some(revision)) } else if same_seat { Ok(None) } else { Err(SeatChanged) }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ParkWork { Pass, Maintenance, Idle }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Pass <==> suspended,
    out is Maintenance <==> !suspended && owed,
    out is Idle <==> !suspended && !owed,
))]
pub(super) fn park_work(suspended: bool, owed: bool) -> ParkWork {
    if suspended { ParkWork::Pass } else if owed { ParkWork::Maintenance } else { ParkWork::Idle }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum OpeningEvidence { Closed, Line, Receipt }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Closed <==> ended,
    out is Line <==> !ended && through == 0,
    out is Receipt <==> !ended && through > 0,
))]
pub(super) fn opening_evidence(ended: bool, through: u64) -> OpeningEvidence {
    if ended { OpeningEvidence::Closed } else if through == 0 { OpeningEvidence::Line } else { OpeningEvidence::Receipt }
}

#[cfg(test)]
mod suspension_tests {
    use super::*;

    #[test]
    fn only_a_named_tenure_can_park() {
        assert!(park_tenure_step(Some(true)));
        assert!(!park_tenure_step(Some(false)));
        assert!(!park_tenure_step(None));
    }

    #[test]
    fn readback_confirms_before_considering_a_retry() {
        assert!(matches!(suspension_readback_step(true, false, 8), Ok(Some(8))));
        assert!(matches!(suspension_readback_step(false, true, 8), Ok(None)));
        assert!(suspension_readback_step(false, false, 8).is_err());
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> !here || seen != expected || !same,
))]
pub(super) fn selected_here(here: bool, seen: u64, expected: u64, same: bool) -> bool {
    here && seen == expected && same
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_db && expected == seen,
))]
pub(super) fn suspension_selected(seen: u64, expected: u64, same_db: bool) -> bool {
    seen == expected && same_db
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> occupied || !same_end,
))]
pub(super) fn end_recorded(occupied: bool, same_end: bool) -> bool {
    !occupied && same_end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> !same_writer || (!idle && !same_order),
))]
pub(super) fn retry_end(same_writer: bool, idle: bool, same_order: bool) -> bool {
    same_writer && (idle || same_order)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if epoch == 0 { 0int } else { epoch as int - 1 },
))]
pub(super) fn retired_before(epoch: u64) -> u64 {
    epoch.saturating_sub(1)
}

/// An edit which already stood supplies no new write acknowledgement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match written { Some(outcome) => outcome, None => conflict },
))]
pub(super) fn vacate_result<C>(written: Option<C>, conflict: C) -> C {
    match written {
        None => conflict,
        Some(outcome) => outcome,
    }
}
