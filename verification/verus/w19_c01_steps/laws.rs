//! Composition laws for the decisions used by the five production callers.

use crate::{codec_step, cut_step};
use vstd::prelude::*;

verus! {

fn pruning_frontiers_follow_a_tail(before_tail: usize, after_tail: usize)
    requires after_tail <= before_tail,
{
    let tail = codec_step::has_tail(before_tail);
    let frontiers = codec_step::has_tail(after_tail);
    assert(frontiers ==> tail);
}

fn an_entry_without_pages_is_never_read(maximum: usize) {
    let refused = codec_step::paged_fault(0, maximum);
    assert(refused);
}

fn placement_section_round_trip(count: usize, bytes: usize)
    requires count == 0 <==> bytes == 0,
{
    let wrote = codec_step::is_counted(count);
    let read = codec_step::has_tail(bytes);
    assert(wrote == read);
}

fn only_a_published_receipt_settles_an_erase(lookup: Result<Option<u64>, u64>, error: u64) {
    let reply = crate::export_step::receipt_status(lookup);
    assert((reply == Ok(true)) <==> (lookup matches Ok(Some(_))));
    assert((reply == Ok(false)) <==> lookup == Ok(None));
    assert((reply == Err(error)) <==> lookup == Err(error));
}

fn a_retired_cut_never_exports_an_empty_checkpoint(store: Option<u64>, slots: bool, version: u64, floor: u64) {
    let read = crate::export_step::deadlines_from(store, slots, version, floor);
    assert(version < floor ==> read is Retired);
    assert(read is Empty ==> version >= floor && !slots && store is None);
    assert(version == floor && slots && store is None ==> read is Unreadable);
    assert(version == floor && store is Some ==> read == crate::export_step::Deadlines::Read(store->0));
}

/// The inclusive read covers every suffix position and always includes the epoch witness.
fn an_export_reads_every_record_above_its_root(root: u64, cut: u64, at: u64) {
    let first = crate::export_step::scan_from(root, cut);
    let part = crate::image_cut::contribution(root, at, cut);
    assert(first <= cut);
    assert((first <= at && at <= cut) <==> (at == cut || (root < at && at <= cut)));
    assert(at <= cut && part.suffix ==> first <= at);
    assert(part.epoch ==> first <= at && at <= cut);
    assert(root >= cut ==> first == cut);
}

/// One exported history can certify only one position, time and writer, including when its suffix is empty.
fn a_history_ends_at_one_cut(
    base: (u64, i64), last: Option<(u64, i64)>, epoch: Option<u64>,
    cut: u64, time: i64, writer: u64, other: u64, later: i64, replacement: u64,
) {
    let reached = crate::export_step::reaches(base, last);
    let one = crate::image_cut::certify(reached.0, reached.1, epoch, cut, time, writer);
    let two = crate::image_cut::certify(reached.0, reached.1, epoch, other, later, replacement);
    assert((one is Exact && two is Exact) ==> (cut == other && time == later && writer == replacement));
    assert(one is Exact && last is None ==> (cut, time) == base);
    assert(one is Exact && last is Some ==> last == Some((cut, time)));
    assert(epoch is None ==> (one is Gap && two is Gap));
}

/// The inclusive replay always sees the tenure record, including at the greatest root position.
/// A record below the cut cannot supply that tenure even if its epoch matches the request.
fn the_barrier_gets_its_epoch_only_at_the_cut(root: u64, cut: u64, record: u64, epoch: u64, time: i64)
    requires root <= cut, record <= cut,
{
    let start = crate::export_step::scan_from(root, cut);
    assert(start <= cut);
    assert(root == cut ==> start == cut);
    let part = crate::image_cut::contribution(root, record, cut);
    let tenure = crate::export_step::tenure_of(None, part.epoch, epoch);
    let result = crate::image_cut::certify(cut, time, tenure, cut, time, epoch);
    assert((result is Exact) <==> (record == cut));
    assert(record == root ==> !part.suffix);
    assert(start <= record && root < cut ==> part.suffix);
}

/// No nonempty stream-local table can masquerade as an ordinary file, even at the exact cut.
fn an_exact_cut_has_one_position_and_no_local_file(frozen: Option<u64>, through: u64, other: u64, rows: u32) {
    let accepted = cut_step::at_cut(frozen, through);
    let alternative = cut_step::at_cut(frozen, other);
    let local = cut_step::source(rows, true, through);
    let keyed = cut_step::source(rows, false, through);
    assert(accepted && alternative ==> through == other);
    assert(!(local is Keyed));
    assert(rows > 0 ==> local is Reserved && keyed == cut_step::Source::Keyed(through));
}

/// A nonempty leaf never bypasses the reservation, even when the estimate saturates.
fn a_nonempty_leaf_reserves_before_weighing(rows: usize) {
    let budget = cut_step::leaf_budget(rows);
    assert(rows > 0 ==> (budget matches Some(bytes) && bytes >= 1024));
}

/// While one cut is in flight, as much again can stay unpublished as the cut took.
proof fn a_cut_leaves_room_for_another(unpublished: u64)
    requires unpublished >= 2,
    ensures 0 < cut_step::half(unpublished), 2 * cut_step::half(unpublished) <= unpublished,
{
}

/// An index that owes a cut still owes it when it has grown or aged.
proof fn a_cut_that_is_due_stays_due(live: u64, more: u64, bytes: u64, aged: bool, older: bool)
    requires cut_step::due(live, bytes, aged), live <= more, aged ==> older,
    ensures cut_step::due(more, bytes, older),
{
}

/// A cut that lies before no file of a table lies before none at a later position either.
proof fn a_later_cut_precedes_no_more_files(holds_rows: bool, flushed: Option<u64>, through: u64, later: u64)
    requires !cut_step::behind(holds_rows, flushed, through), through <= later,
    ensures !cut_step::behind(holds_rows, flushed, later),
{
}
}
