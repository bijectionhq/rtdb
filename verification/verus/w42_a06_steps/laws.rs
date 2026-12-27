//! How planner visibility constrains replay and which scans back a carried terminal record.

use crate::{
    authority_cut_w42_step::{Scans, evidence},
    read_w42_step::{clear_fields, filtered, finishes_early, opens_sections},
    reader_reach::{ScopeReach, may_see},
    witness_step::{Disposed, Family, disposal_permitted},
};
use vstd::prelude::*;

verus! {

/// Only a scope with no readable fields can finish a recorded page without consulting its spans.
proof fn replay_respects_admission(reach: ScopeReach)
    ensures
        finishes_early(true, reach) <==> !clear_fields(reach),
        finishes_early(true, reach) ==> filtered(reach),
        !finishes_early(false, reach),
{
}

/// A replay that reaches a section can see a labelled row, and a row filter is needed exactly
/// when an unlabelled row can still be hidden from that reader.
proof fn replay_with_sections(reach: ScopeReach, spans: usize)
    requires
        !finishes_early(true, reach),
        opens_sections(spans),
    ensures
        spans > 0,
        may_see(reach, true),
        filtered(reach) <==> reach is Labelled,
{
}

/// A record that can only be carried forward must be scanned either at the terminal principal
/// register or, for a fold of revocations, at the routed birth.
proof fn carried_terminals_use_their_own_scans<T>(family: Family, scans: Scans<T>)
    requires
        disposal_permitted(Disposed::CarriedOn, family, true),
        !disposal_permitted(Disposed::Retired, family, true),
        scans.revocations != scans.born,
    ensures
        family is Revocations || family is RevocationFolds,
        evidence(family, scans) == scans.revocations <==> family is Revocations,
        evidence(family, scans) == scans.born <==> family is RevocationFolds,
{
}

}
