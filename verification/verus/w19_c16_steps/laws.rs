//! Composition of the production decisions at their boundary cases.

use vstd::prelude::*;
use crate::{derive_step, movement_step, offset_step, owed_erase_step, physical_step, runtime_step};

verus! {

fn a_seal_binds_both_readers(recorded: u64, archived: u64, last: u64, same: bool, evidence: u64) {
    let live_limit = runtime_step::boundary_limit(recorded, Some(last));
    let archive_limit = runtime_step::boundary_limit(archived, Some(last));
    let boundary = runtime_step::in_database(same, evidence);
    assert(live_limit == last && archive_limit == live_limit);
    assert(boundary is Some <==> same);
    assert(boundary matches Some(value) ==> value == evidence);
}

proof fn refinement_advances_or_has_reached_the_cap(needed: usize)
    ensures
        offset_step::refined(offset_step::initial(needed)) is None <==> needed >= 65536,
        offset_step::refined(offset_step::initial(needed)) matches Some(next) ==>
            offset_step::initial(needed) < next <= 65536,
{
}

proof fn subdivision_stops_at_the_depth_bound(depth: u32)
    requires depth == 29,
    ensures offset_step::subdivided(true, depth) matches Some(next) ==>
        offset_step::subdivided(true, next) is None,
{
}

proof fn replay_uses_no_computed_bound_or_predicate(
    stored: bool, plain: bool, predicates: usize, valid: bool, system: bool,
)
    requires
        physical_step::can_reopen(stored, plain, predicates),
        physical_step::repeatable(valid, system),
    ensures stored, plain, predicates == 0, valid, system,
{
}

proof fn first_lost_after_a_durable_mark_is_unpublished(at: u64)
    requires at < u64::MAX,
    ensures owed_erase_step::above(owed_erase_step::suffix_start(Some(at)), owed_erase_step::floor(Some(at))),
{
}

proof fn an_empty_hold_record_still_requires_a_slot_check(born: bool, standing: bool)
    requires owed_erase_step::waits_on_slot(born, standing),
    ensures owed_erase_step::action(Some(false)) is CheckSlot, born, standing,
{
}

proof fn folded_expiry_takes_priority_over_sliced_storage(specialized: bool)
    ensures
        derive_step::policy(true, derive_step::sliced(specialized, true)) is Present,
        derive_step::policy(false, derive_step::sliced(specialized, true)) is Slices,
{
}

proof fn two_routers_for_the_same_generation_agree(one: u64, other: u64, generation: u64)
    requires
        derive_step::scope_matches(true, true, one, generation),
        derive_step::scope_matches(true, true, other, generation),
    ensures one == other,
{
}

proof fn a_child_without_overrides_inherits_the_chosen_window<W>(parent: W, requested: Option<W>)
    ensures runtime_step::window_for(None, runtime_step::window_for(requested, parent))
        == runtime_step::window_for(requested, parent),
{
}

proof fn followed_reader_wins_even_with_an_installed_base<R>(reader: R, base: R, prior: Option<R>)
    ensures runtime_step::reader_for(Some(reader), runtime_step::reader_for(prior, base)) == reader,
{
}

proof fn only_the_immediate_successor_is_exact(cut: u64, observed: u64)
    ensures movement_step::exact(movement_step::following(cut), observed) <==> observed == cut + 1,
{
}

proof fn a_later_annex_can_retain_selection_without_exactness(cut: u64, observed: u64)
    requires observed > cut + 1,
    ensures
        movement_step::review(movement_step::Settlement::Landed) is Control,
        movement_step::selected_by(Some(true)),
        !movement_step::exact(movement_step::following(cut), observed),
{
}

}
