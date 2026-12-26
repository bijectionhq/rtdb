//! Composition and boundary cases for the production decisions.

use crate::{aggregate_step, lineage_step, observation_step, phase_step, row_groups_step, shipped_step, transition_step};
use crate::observation_step::Visit;
use crate::phase_step::{Act, Phase};
use vstd::prelude::*;

verus! {

proof fn settling_twice_holds_the_same_bytes(decoded: usize, held: usize)
    ensures
        row_groups_step::retained(decoded, row_groups_step::retained(decoded, held))
            == row_groups_step::retained(decoded, held),
        row_groups_step::retained(decoded, held) <= held,
{
}

proof fn the_valid_window_does_not_depend_on_system_time(a: i64, b: i64, lower: i64, upper: i64)
    ensures row_groups_step::times(a, lower, upper).1 == row_groups_step::times(b, lower, upper).1,
{
}

proof fn staging_costs_can_be_grouped(a: u64, b: u64, c: u64)
    ensures ({
        let max = u64::MAX as int;
        aggregate_step::capped(aggregate_step::capped(a + b, max) + c, max)
            == aggregate_step::capped(a + aggregate_step::capped(b + c, max), max)
    }),
{
}

proof fn failed_and_refused_pages_both_release_the_charge()
    ensures aggregate_step::rollback(None), aggregate_step::rollback(Some(false)), !aggregate_step::rollback(Some(true)),
{
}

proof fn either_kind_of_birth_can_publish(keep: bool)
    ensures
        phase_step::after(Phase::Vacant, transition_step::birth(keep)) == Some(Phase::BirthReserved),
        phase_step::after(Phase::BirthReserved, Act::PublishBirth) == Some(Phase::Routed),
        phase_step::enters(transition_step::birth(keep)) == !keep,
{
}

proof fn withdrawal_must_match_the_admission_phase(admitted: bool)
    ensures
        phase_step::after(if admitted { Phase::MoveAdmitted } else { Phase::MoveAsked },
            transition_step::withdrawn(!admitted)) == None,
        phase_step::after(if admitted { Phase::MoveAdmitted } else { Phase::MoveAsked },
            transition_step::withdrawn(admitted)) == Some(Phase::Routed),
{
}

proof fn only_directory_moves_finish_at_the_source_return_phase(directory: bool)
    ensures (phase_step::after(Phase::MoveAdmitted, transition_step::finished(directory))
        == phase_step::after(Phase::MoveAdmitted, transition_step::withdrawn(true))) <==> directory,
{
}

proof fn widening_a_file_preserves_a_restore_hit(lo: u64, first: u64, through: u64, hi: u64, cap: u64, marker: u64)
    requires lo <= first, through <= hi, lineage_step::overlaps(first, through, cap, marker),
    ensures lineage_step::overlaps(lo, hi, cap, marker),
{
}

proof fn eviction_preserves_restore_evidence(compact: usize, recent: usize, spans: usize, inherited: bool)
    requires compact < usize::MAX, recent > 0,
    ensures lineage_step::evidence(compact, recent, spans, inherited)
        == lineage_step::evidence((compact + 1) as usize, (recent - 1) as usize, spans, inherited),
{
}

proof fn a_later_version_covers_the_same_erase(erase: Option<u64>, old_version: u64, new_version: u64)
    requires old_version <= new_version, shipped_step::covered(erase, old_version),
    ensures shipped_step::covered(erase, new_version),
{
}

proof fn both_regions_identify_one_database(a: u128, b: u128, first: u128, partner: u128, escrow: u128)
    requires shipped_step::bound(a, first, partner, escrow), shipped_step::bound(b, partner, first, escrow),
    ensures a == b,
{
}

proof fn validity_is_visited_before_any_child(children: usize)
    ensures
        observation_step::tail(true, children) == Visit::Validity,
        observation_step::tail(false, children) == observation_step::child_start(children),
        observation_step::tail(true, children) != observation_step::child_start(children),
{
}

proof fn scan_and_aggregate_accounting_saturate_at_the_same_boundary(a: u64, b: u64)
    ensures observation_step::charged(a, b) == aggregate_step::capped(a + b, u64::MAX as int),
{
}

}
