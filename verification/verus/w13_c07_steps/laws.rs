//! Consequences shared by the contracts on the shipped decision steps.

use crate::aggregate_step;
use crate::join_filters_step;
use crate::analysis_step;
use crate::catalog_relation_step;
use crate::logical_step;
use crate::temporal_text_step;
use vstd::prelude::*;

verus! {

proof fn last_group_fits_output(index: usize)
    requires aggregate_step::valid_index(index),
    ensures
        aggregate_step::selection(index, 1) == Some((index + 1) as usize),
        aggregate_step::selection(index, 1) matches Some(total) ==> total > index,
{
}

proof fn probe_limit_allows_empty_evidence(rows: Option<u64>, cap: u64)
    requires 0 < cap <= usize::MAX as u64,
    ensures
        1 <= join_filters_step::limit_for(rows, cap) <= cap,
        join_filters_step::eligible(false, 0),
        !join_filters_step::eligible(false, join_filters_step::limit_for(rows, cap) as usize),
{
}

proof fn admitted_evidence_stays_visible(previous: u64, admitted: u64)
    requires analysis_step::tracks(admitted),
    ensures
        analysis_step::tracks(analysis_step::capped_count(previous as int + admitted as int)),
        analysis_step::capped_count(previous as int + admitted as int) >= admitted,
{
}

proof fn null_observation_widens_once(declared: bool, nulls: usize)
    ensures
        catalog_relation_step::widen(catalog_relation_step::nullable(declared, nulls), declared)
            <==> (!declared && nulls > 0),
        !catalog_relation_step::widen(true, catalog_relation_step::nullable(declared, 1)),
{
}

proof fn null_cannot_be_a_run_or_a_union_value()
    ensures
        !logical_step::can_encode(false, true),
        !logical_step::multiple(1),
        logical_step::multiple(2),
{
}

proof fn seconds_end_the_clock(stage: u8, digits: usize)
    requires stage < 3, temporal_text_step::fraction_allowed(digits, true),
    ensures
        temporal_text_step::advances(stage, 3),
        !temporal_text_step::advances(3, stage),
        digits <= 9,
        !temporal_text_step::fraction_allowed(digits, false),
{
}

proof fn noncanonical_candidates_cannot_trigger_header_observation(count: usize)
    requires join_filters_step::eligible(false, count),
    ensures !analysis_step::tracks(count as u64),
{
}

} // verus!
