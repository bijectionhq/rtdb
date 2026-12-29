//! Composition laws for the decisions used by the typed callers.

use crate::{covered_step, projection_step, text_step};
use vstd::prelude::*;

verus! {

proof fn retained_float_is_covered(integer: bool, key: bool)
    ensures covered_step::covered_column_rule(false, projection_step::retain_measure_rule(integer, true, key))
        <==> !key,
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
