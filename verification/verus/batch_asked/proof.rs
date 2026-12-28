#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/logical/time_unit.rs"]
mod time_unit;
pub mod logical { pub use crate::time_unit::TimeUnit; }

#[path = "../../../rust/crates/fold-persisted/src/persisted/batch_times/asked.rs"]
mod asked;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_demand/search.rs"]
mod search;

use vstd::prelude::*;

verus! {

/// The last position at or below the requested number remains in a strictly shorter interval.
/// On a monotone projection the probe meets the bound exactly when it is at or left of that position.
fn the_last_matching_cut_survives(low: u64, high: u64, last: u64, requested: u64, seen: u64)
    requires low <= last <= high,
{
    match search::probe(low, high) {
        None => assert(last == low),
        Some(middle) => {
            let (left, right) = search::narrow(low, high, middle, seen, requested);
            assert((seen <= requested <==> middle <= last) ==> left <= last <= right);
            assert(right - left < high - low);
        }
    }
}

/// A restored-away number cannot be served even when the last probe has a usable cap.
fn a_gap_is_never_a_restore_cap(seen: u64, requested: u64, cap: u64) {
    let answer = search::resolve(seen, requested, Some(cap));
    assert(seen != requested ==> answer is Gap);
    assert(seen == requested ==> answer == search::Resolution::Cap(cap));
}

/// M59. A stored header and time field recover the original lookup at its own cut.
fn stored_batch_is_confirmed(at: u64, time: i64, other: i64)
    requires at <= i64::MAX,
{
    match asked::event_fields(at, time) {
        Some((position, ticks, unit)) => {
            let found = asked::asked(false, position, time, Some(time), Some(position));
            let held = asked::recorded_time(ticks, unit);
            let confirmed = asked::confirms(held, other);
            assert(found == Some(at));
            assert(confirmed <==> other == time);
        }
        None => assert(false),
    }
}

/// M59. A decoded predecessor confirms the original microsecond only on the exact row.
fn only_the_stored_batch_confirms(found: &[u8; 16], target: &[u8; 16], at: u64, time: i64, requested: i64)
    requires at <= i64::MAX,
{
    if let Some((_, ticks, unit)) = asked::event_fields(at, time) {
        let held = asked::recorded_time(ticks, unit);
        let evidence = if asked::exact_row(found, target) {
            asked::Evidence::Row(held)
        } else {
            asked::Evidence::Missing
        };
        let confirmed = asked::after_files(evidence, requested);
        assert(confirmed <==> found@ == target@ && requested == time);
    } else {
        assert(false);
    }
}

/// A pre-restore row no longer answers the lookup, even for a restore through zero.
fn a_restore_requires_a_new_predecessor<T>(row: T, through: u64) {
    let restored = asked::cached_answer(Some(Some(row)), Some(through));
    let absent = asked::cached_answer::<T>(Some(None), None);
    assert(restored is None);
    assert(absent == Some(None));
}

/// Only a durable stream without private writes can supply a shared cached answer.
fn a_staged_view_reads_its_own_stream(overlays: bool, staged: bool, at: i64, time: i64, through: u64) {
    let shared = asked::shared_basis(overlays, staged, Some(time), Some((at, time)), through);
    assert(shared <==> !overlays && !staged && at <= through);
}

}

fn main() {}
