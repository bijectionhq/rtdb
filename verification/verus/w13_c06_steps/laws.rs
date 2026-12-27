//! Composition laws for the decisions used by the typed callers.

use crate::{binding_step, decimal128_step, maintained_step, projection_step, ranked_seed_step, text_step, tuple_step};
use vstd::prelude::*;

verus! {

proof fn newly_counted_rows_visit_peers(counts: bool, pairs: bool, present: bool)
    requires maintained_step::seed_matches_rule(counts, present),
    ensures maintained_step::visit_peers_rule(pairs, present),
        !maintained_step::seed_matches_rule(counts, true),
{
}

proof fn selected_routes_have_bounded_scope(every: bool, filtered: bool, all_times: bool)
    requires binding_step::route_shape_rule(true, every, filtered, all_times),
    ensures binding_step::scan_admitted_rule(true, every),
        !binding_step::scan_admitted_rule(false, every),
        !filtered && all_times,
{
}

proof fn retained_float_is_covered(integer: bool, key: bool)
    ensures projection_step::covered_column_rule(false, projection_step::retain_measure_rule(integer, true, key))
        <==> !key,
{
}

proof fn partner_coverage_needs_the_entire_left(complete: bool, truncated: bool, partner: bool)
    ensures ranked_seed_step::partner_covered_rule(partner, complete, truncated)
        <==> (partner && ranked_seed_step::left_covered_rule(complete, truncated)),
{
}

proof fn admitted_cast_has_room_for_its_scale(precision: u8, scale: u8, bound: u8)
    requires tuple_step::cast_target_rule(precision, scale, bound),
    ensures decimal128_step::precision_valid_rule(precision, bound),
        decimal128_step::decimal_fits_rule(scale, bound, true),
        maintained_step::scale_fits_rule(scale, precision, bound),
{
}

proof fn expansion_preserves_scoring(documents: i128, literal: bool, pattern: bool)
    ensures text_step::score_term_rule(documents, text_step::scoring_union_rule(literal, pattern))
        <==> (text_step::score_term_rule(documents, literal) || text_step::score_term_rule(documents, pattern)),
{
}

proof fn document_coverage_needs_a_footprint(documents: usize, prior: bool, current: bool)
    requires documents > 0, prior || current,
    ensures !text_step::key_only_rule(0, 0, documents, text_step::extend_coverage_rule(prior, current)),
{
}

}
