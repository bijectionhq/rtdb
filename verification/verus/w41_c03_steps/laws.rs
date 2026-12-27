//! Composition laws for reservation refusals, the files of a simulated disk, the shape of an append, the extensions of an
//! attachment, the upkeep of a registered writer, the spans of a track and the user settings that a client states.

use crate::{
    append_w41_step, registered_w41_step, reservation_w41_step, settings_w41_step, simplify_w41_step, simulation_w41_step,
    tenancy_w41_step,
};
use vstd::prelude::*;

verus! {

/// A writer that goes on because of an erase both maintains its image and collects its history.
proof fn an_outstanding_erase_asks_for_both(stopped: bool, capacity: bool, since: u64, limit: u64)
    ensures registered_w41_step::maintains(stopped, true, since, limit) <==> registered_w41_step::collects(stopped, capacity, true),
{
}

/// More decisions never make maintenance that is due less so.
proof fn maintenance_stays_due(stopped: bool, outstanding: bool, since: u64, later: u64, limit: u64)
    requires registered_w41_step::maintains(stopped, outstanding, since, limit), since <= later,
    ensures registered_w41_step::maintains(stopped, outstanding, later, limit),
{
}

/// A file that is foreign stays so under each one of its names, so a creation clears nothing that another kind made.
proof fn a_file_of_ours_is_never_foreign(images: bool, creating: bool, image: bool)
    ensures
        !simulation_w41_step::foreign(true, creating, image),
        !simulation_w41_step::foreign(images, true, image),
        !simulation_w41_step::foreign(images, creating, true),
{
}

/// A successor refuses the reservations of its predecessor, and calls no position undone.
fn a_succession_undoes_no_position(cut: u64, position: u64) -> (out: bool)
    ensures !out,
{
    let (marker, cap) = reservation_w41_step::ended_span(cut);
    proof { assert(!reservation_w41_step::undoes(marker, cap, position)); }
    cap < position && position < marker
}

/// Two mutations in a row have two places, so a refusal names one of them.
fn a_place_names_one_mutation(index: u32) -> (out: bool)
    requires index < u32::MAX,
    ensures out,
{
    index < append_w41_step::following(index)
}

/// Both sides of a split are shorter than the span, so the spans of a track come to an end.
fn a_split_leaves_shorter_spans(first: usize, winner: usize, last: usize) -> (out: bool)
    requires first < winner < last,
    ensures out,
{
    match simplify_w41_step::turn(false, first, winner, last) {
        simplify_w41_step::Turn::Level { .. } => false,
        simplify_w41_step::Turn::Split { at } => at - first < last - first && last - at < last - first,
    }
}

/// The ends of a span keep the significance that they had.
fn a_levelled_span_keeps_its_ends(first: usize, winner: usize, last: usize) -> (out: bool)
    requires first < winner < last,
    ensures out,
{
    match simplify_w41_step::turn(true, first, winner, last) {
        simplify_w41_step::Turn::Level { from, to } => first < from && to <= last,
        simplify_w41_step::Turn::Split { .. } => false,
    }
}

/// A typed name that comes twice is refused as typed, whatever came before it.
fn a_typed_name_is_told_first(given: bool) -> (out: bool)
    ensures out,
{
    match settings_w41_step::standing(true, given) {
        settings_w41_step::Standing::Typed => true,
        settings_w41_step::Standing::Twice | settings_w41_step::Standing::Fresh => false,
    }
}

/// An attachment without a statement of its own answers what an attachment that states nothing would.
fn no_statement_is_the_empty_one(nothing: &u64) -> (out: bool)
    ensures out,
{
    *tenancy_w41_step::stated_or_nothing(None, nothing) == *tenancy_w41_step::stated_or_nothing(Some(nothing), nothing)
}

}
