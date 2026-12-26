//! What the steps of the six production callers give together.

use crate::{equality_step, footprint_step, visibility_step};
use vstd::prelude::*;

verus! {



/// A cut that misses no floor misses none that is lower, and neither does a later cut.
proof fn a_held_floor_stays_held<F>(position: u64, later: u64, least: u64, lower: u64, at: F)
    requires
        visibility_step::missed(position, Some((least, at))) is None,
        position <= later,
        lower <= least,
    ensures
        visibility_step::missed(later, Some((least, at))) is None,
        visibility_step::missed(position, Some((lower, at))) is None,
{
}

/// A dropped declaration shows no image, whatever label column it named.
proof fn a_dropped_table_shows_no_image<V>(label: Option<V>)
    ensures visibility_step::image_label(visibility_step::rule(None, Some((true, label)))) is None,
{
}

/// The label that judges an event is the one that judges the image of its row, where an image is shown at all.
proof fn events_and_images_have_one_label<V>(builtin: Option<V>, definition: Option<(bool, Option<V>)>)
    ensures ({
        let rule = visibility_step::rule(builtin, definition);
        visibility_step::image_label(rule) is Some
            ==> visibility_step::image_label(rule) == Some(visibility_step::label_of(rule))
    }),
{
}

/// A sum that does not fit has the read evaluated again, also where a later one fits.
proof fn a_lost_sum_is_never_forgotten(met: bool, drifted: bool, so_far: bool, later: Option<i128>)
    ensures
        footprint_step::stale(met, drifted, footprint_step::all_fit(footprint_step::all_fit(so_far, None), later)),
{
}



/// Even a known equivalence class cannot discharge a nullable column's self-comparison.
fn implied_columns_are_distinct(same: bool, a: Option<usize>, b: Option<usize>) -> (out: bool)
    ensures out <==> !same && a is Some && a == b,
{
    equality_step::implies(same, equality_step::same_class(a, b))
}

/// Classes are an equivalence between the columns that have one.
proof fn classes_are_an_equivalence(a: Option<usize>, b: Option<usize>, c: Option<usize>)
    requires equality_step::shares(a, b), equality_step::shares(b, c),
    ensures equality_step::shares(b, a), equality_step::shares(a, c), equality_step::shares(a, a),
{
}

/// Both sides of an equation are positions that the schema gave.
proof fn an_equation_names_both_columns(one: Option<usize>, other: Option<usize>)
    ensures
        equality_step::joined(one, other) matches Some(pair) ==> one == Some(pair.0) && other == Some(pair.1),
        equality_step::joined(one, other) is None <==> one is None || other is None,
{
}

}
