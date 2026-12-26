//! Composition laws for the six production step modules.

use crate::{columns_step, fence_floors_step, owed_erase_step, patch_step, reclamation_step, state_step};
use vstd::prelude::*;

verus! {

proof fn the_final_page_has_room_for_one_gap()
    ensures
        patch_step::fits(patch_step::capacity(None)) == Some(1usize),
        !patch_step::done(false, 1),
        patch_step::done(false, 0),
{
}

proof fn a_page_that_fits_can_hold_three_spans_per_row(rows: usize, slots: usize)
    requires patch_step::fits(patch_step::capacity(Some(rows))) == Some(slots),
    ensures slots as int == 3 * rows as int,
{
}

proof fn each_restored_section_comes_from_one_source(survives: bool)
    ensures state_step::selected(survives, true) != state_step::selected(survives, false),
{
}

proof fn a_live_undeclared_table_with_rows_cannot_take_a_first_visibility(dropped: Option<bool>)
    ensures
        state_step::declared(Some(None), dropped) == None,
        !state_step::first_visibility(Some(true)),
{
}

proof fn an_early_retry_preserves_the_drain(result: Option<bool>, prior: bool)
    requires reclamation_step::retry(result, prior),
    ensures reclamation_step::draining(result, prior),
{
}

proof fn the_best_lower_bound_never_decreases(held: i64, lower: i64, covers: bool)
    ensures reclamation_step::chosen(Some(held), lower, reclamation_step::eligible(Some(held), lower, covers))
        == Some(if covers && lower > held { lower } else { held }),
{
}

proof fn written_enrollment_agrees_with_the_issuer(named: bool, claimed: bool)
    ensures
        fence_floors_step::flags(named, claimed).0 == Some(named),
        fence_floors_step::agrees(named, named),
        fence_floors_step::flags(named, claimed).1 == Some(claimed),
{
}

proof fn a_valid_change_version_survives_another_read(at: Option<u64>)
    ensures fence_floors_step::positive(fence_floors_step::positive(at)) == fence_floors_step::positive(at),
{
}

proof fn empty_family_coverage_depends_only_on_the_end(end: u64, observed: u64, flags: usize)
    ensures owed_erase_step::hint(owed_erase_step::possible(end, observed, 0, flags), 0) == Some(end == observed),
{
}

proof fn an_inherited_incident_cannot_be_keyed_by_the_reader(reader: u128, ancestor: u128)
    requires owed_erase_step::inherited(reader, ancestor),
    ensures !owed_erase_step::same_key(reader, ancestor),
{
}

proof fn a_join_witness_restores_an_unrequested_first_column(first: u32)
    ensures
        columns_step::selected(first, false) == None,
        columns_step::witness(true, Some(first)) == columns_step::selected(first, true),
{
}

proof fn dropping_a_column_prevents_schema_reuse(kept: usize, original: usize, nulls: bool)
    requires kept < original,
    ensures !columns_step::unchanged(columns_step::same_width(kept, original), nulls),
{
}

}
