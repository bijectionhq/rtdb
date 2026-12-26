//! Composition laws for the production decisions.

use crate::{author_step, counts, node_step, pending_step, selector_step, tla_step};
use vstd::prelude::*;

verus! {

/// Skipping the id scan on a unit violation preserves the refusal for the entire put.
fn checking_units_before_ids_preserves_the_reason(unit: bool, binary: bool) {
    let answer = author_step::untyped_put(unit, !unit && binary);
    assert(answer == author_step::UntypedPut::Clear <==> !unit && !binary);
    assert(answer == author_step::UntypedPut::Unit <==> unit);
    assert(answer == author_step::UntypedPut::BinaryId <==> !unit && binary);
}

/// Reading the length recorded in a posting cannot move it to another bucket.
fn rounding_twice_keeps_the_bucket(grid: &[u32], tokens: usize) -> (out: (u32, u32))
    requires counts::ordered_grid(grid@),
    ensures out.0 == out.1, out.0 <= tokens,
{
    let stored = counts::floor_length(grid, tokens);
    let read = counts::floor_length(grid, stored as usize);
    if stored > 0 {
        proof {
            let i = choose|i: int| 0 <= i < grid@.len() && grid@[i] == stored;
            assert(grid@[i] <= read);
        }
    }
    (stored, read)
}

fn only_a_present_term_with_weight_contributes(term: usize, frequency: u32, bits: u64) -> (out: Option<(usize, u64)>)
    ensures
        out is None <==> frequency == 0 || bits == 0 || bits == 0x8000_0000_0000_0000u64,
        out is Some ==> out == Some((term, bits)),
{
    let Some(index) = counts::term_index(term, frequency) else { return None; };
    let Some(weight) = counts::nonzero_weight(bits) else { return None; };
    Some((index, weight))
}

proof fn the_length_test_never_decides_equal_for_distinct_names(a: Seq<u8>, b: Seq<u8>)
    requires
        a.len() <= usize::MAX, b.len() <= usize::MAX,
        node_step::length_answer(a.len() as usize, b.len() as usize) == Some(true),
    ensures a == b,
{
    assert(a =~= b);
}

proof fn a_new_number_fits_the_reachable_set(count: usize, limit: usize)
    requires tla_step::available(count, limit),
    ensures
        count < usize::MAX,
        tla_step::admitted((count + 1) as usize, limit),
{
}

/// Either order refuses a sum outside the row count domain, including overflow at the first page.
fn assembly_capacity_is_independent_of_page_order(events: usize, one: usize, two: usize) {
    let forward = match pending_step::total(events, one) {
        Some(n) => pending_step::total(n, two),
        None => None,
    };
    let reverse = match pending_step::total(events, two) {
        Some(n) => pending_step::total(n, one),
        None => None,
    };
    assert(forward == reverse);
    assert(forward is Some <==> events + one + two <= usize::MAX);
    if let Some(rows) = forward {
        assert(rows == events + one + two);
    }
}

proof fn exactly_one_batch_path_applies(count: usize, only_batches: bool)
    ensures
        !(pending_step::can_join(count, only_batches) && pending_step::can_reuse(count, only_batches)),
        (pending_step::can_join(count, only_batches) || pending_step::can_reuse(count, only_batches))
            <==> (only_batches && count > 0),
{
}

proof fn a_refusal_cannot_stage_a_batch(count: usize, only_batches: bool)
    requires author_step::allowed(false, count),
    ensures !pending_step::can_join(count, only_batches), !pending_step::can_reuse(count, only_batches),
{
}

proof fn a_client_can_stage_every_effect_count<C, E>(clearance: C, effects: usize)
    ensures author_step::allowed(author_step::witnessed(author_step::Writer::<C, E>::Client(clearance)), effects),
{
}

proof fn a_valid_family_ends_at_its_full_length(name: Seq<u8>, end: int, limit: usize)
    requires selector_step::prefix(name, end), selector_step::valid_family(name, limit),
    ensures
        end == name.len(),
        node_step::length_answer(end as usize, name.len() as usize) != Some(false),
{
    if end < name.len() { assert(name.contains(0u8)); }
}

}
