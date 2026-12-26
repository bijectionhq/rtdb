//! Composition of the production steps at the boundaries between readers and writers.

use crate::{bloom_step, cow_page_step, entity_history_step, footprint, page_directory_step, rows_step, statistics_step};
use vstd::prelude::*;

verus! {

/// Neither presence shortcut may substitute a declared layout for the stored one.
fn presence_after_relayout(flat: bool, list: bool, annotated: bool, parent: bool, ends: Option<u8>) {
    let quick = statistics_step::validity_suffices(flat, list, false, annotated);
    let counted = statistics_step::count_by(false, parent, ends);
    assert(!quick && counted is Cells);
}

/// An unselected run contributes no cells, even when its single physical value is present.
fn contribution_of_a_run(prior: usize, selected: usize, present: bool)
    requires prior as int + selected as int <= usize::MAX as int,
{
    let seen = statistics_step::selected_run(selected);
    let counted = if seen && present { statistics_step::add_present(prior, selected) } else { prior };
    assert(counted == prior <==> selected == 0 || !present);
    assert(present ==> counted as int == prior as int + selected as int);
}

fn physical_run_lookups_are_in_bounds(start: usize, end: usize, length: usize) {
    if let Some((count, marks)) = footprint::span(start, end, length) {
        match footprint::run_rows(start, end) {
            None => { assert(count == 0 && marks == 0); },
            Some((first, last)) => {
                assert(first <= last && last < length);
                assert(count == last - first + 1 && marks > 0);
            },
        }
    }
}

proof fn every_published_page_has_a_map(page: usize, maps: usize, pages: usize)
    requires
        page_directory_step::covers(maps, pages),
        page_directory_step::in_directory(page, pages),
    ensures page_directory_step::in_directory(page, maps),
{
}

proof fn admitted_history_has_complete_headers(nulls: usize, fenced: bool)
    requires entity_history_step::valid_range(nulls, fenced),
    ensures entity_history_step::complete_header(nulls), fenced,
{
}

proof fn only_branches_can_parent_pages(child: u8, parent: u8)
    requires cow_page_step::below(child, parent),
    ensures !cow_page_step::leaf(parent), child < parent,
{
}

proof fn reuse_preserves_header_count(headers: usize, rows: usize, layout: bool)
    requires rows_step::reusable(rows_step::same_count(headers, rows), layout),
    ensures headers == rows, layout,
{
}

fn consumed_probe(length: usize, marked: bool) {
    let offset = bloom_step::probe_offset(length, 0);
    let complete = bloom_step::bitmap_complete(offset as u64, length as u64);
    let result = bloom_step::probe_result(length - offset, marked);
    assert(complete && result == Some(marked));
}

fn selected_row_round_trip(row: usize, offset: usize)
    requires offset <= row,
{
    let relative = statistics_step::relative_row(row, offset);
    let original = statistics_step::absolute_row(offset, relative);
    assert(original == row);
}

fn range_partition_progress(first: usize, rows: usize, width: usize)
    requires first < rows, width > 0,
{
    let end = entity_history_step::range_end(first, width, rows);
    let fits = entity_history_step::range_fits(first, end - first, rows);
    let next = entity_history_step::written_length(first, end - first);
    assert(first < next && next <= rows && fits);
}

fn page_height_round_trip(parent: u8)
    requires parent > 0,
{
    let child = cow_page_step::child_height(parent);
    let valid = cow_page_step::child_of(child, parent);
    proof { only_branches_can_parent_pages(child, parent); }
    let limit = cow_page_step::row_limit(parent, 2048, 64);
    assert(valid && limit == 64);
}

fn header_reuse_needs_exact_rows(headers: usize, rows: usize, layout: bool) {
    let aligned = rows_step::headers_match(headers, rows);
    let reuse = rows_step::reuse_headers(aligned, layout);
    if reuse {
        proof { reuse_preserves_header_count(headers, rows, layout); }
        assert(headers == rows && layout);
    }
}

fn clipped_frame_fits_buffer(remaining: u64, capacity: usize)
    requires remaining > 0, capacity > 0,
{
    let chunk = page_directory_step::frame_chunk(remaining, capacity);
    let fits = entity_history_step::range_fits(0, chunk, capacity);
    assert(fits && 0 < chunk && chunk <= remaining);
}

}
