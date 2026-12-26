//! Composition at the cursor boundary, using the same selectors as the page adapters.

use crate::batch_shape::{estimate_distinct, spill_distinct, unnest_run, UnnestRun};
use crate::batches_step::{child_span, set_progress, set_selection, stream_distinct, SetState};
use crate::{batch_shape, batches_step, cross_step, funding, record_step};
use vstd::prelude::*;

verus! {

/// Both consumers require one field per column. A zero-width record still carries its entire row count.
fn record_shape(columns: usize, fields: usize, rows: usize, schema: usize) {
    let same_width = record_step::one_field_each(columns, fields);
    let result_width = funding::width_matches(columns, fields);
    assert(same_width == result_width);
    let opening = record_step::opening_charge(schema);
    assert(opening is Some <==> schema + 8192 <= usize::MAX);
    assert(opening matches Some(bytes) ==> bytes == schema + 8192);
    let length = record_step::row_count(rows);
    assert(length == Some(rows));
}

/// A borrowed gather must retain exactly its scratch. Switching to ownership pays for the array instead.
fn gathered_cost(vector: u64, scratch: u64, field: usize, array: usize, owner: u64) {
    let (held, storage) = record_step::gathered(vector, scratch);
    let borrowed = record_step::borrowed_charge(field, storage);
    assert(held == vector && borrowed == Some((field, Some(scratch))));
    let owned = record_step::owned_charge::<u64>(field, array);
    assert(owned is None <==> field + array > usize::MAX);
    assert(owned matches Some(pair) ==> pair.0 == field + array && pair.1 is None);
    let relaid = funding::relayout(Some((held, owner)));
    let admitted = funding::admission(relaid);
    assert(admitted == (Some(vector), Some(owner), false));
}

/// A fresh right page replays from zero. A missing page or a failed expansion cannot advance the cursor.
fn replay_product(pages: &[u64], at: usize, current: bool, right: Option<u64>, result: Result<u64, u64>) {
    let (advance, left) = batch_shape::cross_pair(pages, at, current);
    let pair = cross_step::pair(left, right);
    let ghost index = if !current || at == pages@.len() { 0int } else { at as int };
    assert(advance <==> !current || at == pages@.len());
    assert(pair is Some <==> index < pages@.len() && right is Some);
    if let Some((page, other, next)) = pair {
        assert(*page == pages@[index] && Some(other) == right);
        let output = cross_step::delivered(result, next);
        assert(output matches Ok(done) ==> done.1 == index + 1 && result == Ok(done.0));
        assert(output matches Err(error) ==> result == Err(error));
    }
}

/// Empty pages do not witness a failure. A nonempty page exposes it on either side.
fn product_witness(rows: usize, error: u64) {
    let seen = batches_step::nonempty(rows);
    let left = cross_step::left_failure(Some(seen));
    let right = cross_step::right_failure(seen, error);
    assert(left is ReadMore <==> rows == 0);
    assert(left is Propagate <==> right == Err(error));
    assert(right is Ok <==> rows == 0);
    let exhausted = cross_step::left_failure(None);
    assert(exhausted is Empty);
}

/// Product cardinality guards both expansions and the right page supplies both strides.
fn product_stride(left: usize, right: usize) {
    if let Some(rows) = batch_shape::product_rows(left, right) {
        let plan = cross_step::product_layout(batches_step::nonempty(rows), right);
        assert(plan is None <==> left * right == 0);
        assert(plan matches Some(pair) ==> pair == (
            cross_step::Expansion::Each(right), cross_step::Expansion::Page(right),
        ));
    } else {
        assert(left * right > i32::MAX || left * right > usize::MAX);
    }
}

/// Empty ranges can still pad a parent at the child limit. A populated range cannot.
fn packed_child(owner: u64, start: usize, end: usize, outer: bool, count: usize) {
    let child = child_span(owner, start, end);
    let run = unnest_run(child, outer, count);
    if end <= start {
        assert(run == if outer { Some(UnnestRun::Pad) } else { Some(UnnestRun::Skip) });
    } else if count == usize::MAX {
        assert(run is None);
    } else {
        assert(run == Some(UnnestRun::Append(
            (count + 1) as usize, (owner, start, (end - start) as usize),
        )));
    }
}

/// A selection refusal survives unless a spill was already forced or the refusal is for memory.
fn streaming_refusal(
    seen: usize, rows: usize, cost: usize, limit: usize, memory: bool, error: u64,
) {
    if let Some(estimate) = estimate_distinct(seen, rows) {
        let forced = estimate && spill_distinct(seen, cost, limit);
        let select = || -> (answer: Result<u64, (bool, u64)>)
            ensures answer == Err::<u64, (bool, u64)>((memory, error))
        { Err((memory, error)) };
        let result = stream_distinct(forced, select);
        assert forall|cause: u64|
            #[trigger] call_ensures(select, (), Err::<u64, (bool, u64)>((true, cause))) implies memory by {}
        assert(rows > 0);
        assert((result is Err) <==> (!memory && ((seen == 0 && rows < 128)
            || limit == usize::MAX || cost + seen * 192 <= limit)));
        assert(result matches Err(refusal) ==> refusal == error);
        assert(result matches Ok(page) ==> page is None);
    } else {
        assert(rows == 0);
    }
}

/// The returned page identifies the probe that made it and retains the very same run.
fn selected_run(all: bool, run: u64, remaining: Option<u64>) {
    let every = |id: u64, consume: bool| -> (page: (u64, bool, bool))
        ensures page == (id, true, consume)
    { (id, true, consume) };
    let first = |id: u64, consume: bool| -> (page: (u64, bool, bool))
        ensures page == (id, false, consume)
    { (id, false, consume) };
    let page = set_selection(all, run, every, first);
    let (active, output) = set_progress::<(), _, _, _>(run, remaining, Some(page));
    assert(output == Some((run, all, all)));
    assert(active == SetState::Run { run, remaining });
}

}
