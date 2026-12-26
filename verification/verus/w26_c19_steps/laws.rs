//! Composition across withdrawal, packing, export, read and refusal decisions.

use crate::{
    cloudwatch_step as cloud, errors_step as errors, key_home_step as home,
    reads_step as reads, seat_step as seat, values_funded_step as floats,
};
use vstd::prelude::*;

verus! {

proof fn only_an_unsent_fence_keeps_jobs(reply: Option<seat::Fence>)
    ensures seat::stopping(seat::move_jobs(reply)) <==> reply != Some(seat::Fence::NotSent),
{
}

fn a_variable_null_leaves_the_offset_unchanged(count: usize) {
    let padding = floats::list_slots(None, None);
    let end = floats::summed(count, padding);
    assert(end == Some(count));
}

fn fixed_null_padding_matches_an_explicit_row(count: usize, width: usize) {
    let hidden = floats::list_slots(None, Some(width));
    let present = floats::list_slots(Some(width), None);
    let padded_end = floats::summed(count, hidden);
    let explicit_end = floats::summed(count, present);
    assert(padded_end == explicit_end);
    assert(padded_end is Some <==> count + width <= usize::MAX);
}

proof fn an_admitted_batch_has_a_representable_size(used: usize, point: usize)
    requires cloud::admitted(used, point) is Some,
    ensures cloud::bounded(used + point) == cloud::admitted(used, point),
{
}

proof fn batch_grouping_preserves_the_first_failure<T>(a: Option<T>, b: Option<T>, c: Option<T>)
    ensures cloud::first(cloud::first(a, b), c) == cloud::first(a, cloud::first(b, c)),
{
}

proof fn secondary_registration_order(repairs: int, failures: int, silence: int)
    ensures home::bucket_pair(
        home::named(home::Series::Total(home::Counter::Failures), repairs, failures, silence),
        home::named(home::Series::Silence, repairs, failures, silence),
    ) == seq![failures, silence],
{
}

proof fn a_page_limit_does_not_change_scan_funding(scan: usize, ceiling: u64)
    ensures reads::bounded(scan, Some(ceiling)).scan == reads::bounded(scan, None).scan,
{
}

proof fn either_refusal_reports_the_requested_ceiling(scan: usize, limit: u64, needed: u64)
    ensures
        errors::decoded(Some(Some(errors::ceiling(errors::Page::Ceiling(limit)))))
            == reads::bounded(scan, Some(limit)).page,
        errors::decoded(Some(Some(errors::ceiling(errors::Page::FirstRow { limit, needed }))))
            == reads::bounded(scan, Some(limit)).page,
        errors::disclosed(errors::Page::Ceiling(limit)) is None,
        errors::disclosed(errors::Page::FirstRow { limit, needed }) == Some(needed),
{
}

}
