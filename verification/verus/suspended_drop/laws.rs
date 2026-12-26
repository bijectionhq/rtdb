// What a suspended writer drops: only records that were read as erasure, and records at or below the fence.
use crate::read_frontier::{assess_scan, drop_limit, needs_scan, park, read_after, release, Park, Release, Scan, SuspendedReading};
use vstd::prelude::*;

verus! {

/// Every record above the fence that the log still holds, through `limit`, is erasure.
spec fn settled(erasure: spec_fn(u64) -> bool, fence: u64, log_floor: u64, limit: u64) -> bool {
    forall|at: u64| fence < at && log_floor <= at && at <= limit ==> #[trigger] erasure(at)
}

/// One turn of a suspended writer. It reads its rolled segments through `through` from where the last reading ended, and
/// `found` is how far that reading saw nothing but erasure. Whatever the log answered, every record that it may drop after
/// that, and that the log still holds, is erasure or lies at or below the fence.
fn a_suspended_writer_drops_only_what_it_read_as_erasure(
    erasure: Ghost<spec_fn(u64) -> bool>, fence: u64, log_floor: u64, read: u64, through: u64, found: Option<u64>,
) -> (limit: u64)
    requires
        settled(erasure@, fence, log_floor, read),
        found matches Some(seen) ==> forall|at: u64|
            read < at && log_floor <= at && fence < at && at <= seen && at <= through ==> #[trigger] erasure@(at),
    ensures
        settled(erasure@, fence, log_floor, limit),
        limit >= read,
{
    let before = drop_limit(read, log_floor);
    let from = read_after(before, fence);
    if !needs_scan(before, through) { return before; }
    let reading = if !needs_scan(from, through) {
        SuspendedReading::Erasure
    } else {
        let scan = match found { Some(seen) => Scan::Through(seen), None => Scan::Unavailable };
        assess_scan(scan, through, through)
    };
    match release(Some(reading), read, through) {
        Release::Advance(frontier) => drop_limit(frontier, log_floor),
        Release::Page | Release::Idle => before,
    }
}

/// A reading starts right after what was read or the fence, so it leaves no record out.
fn a_reading_leaves_no_gap(erasure: Ghost<spec_fn(u64) -> bool>, fence: u64, log_floor: u64, read: u64) -> (from: u64)
    requires settled(erasure@, fence, log_floor, read),
    ensures settled(erasure@, fence, log_floor, from), from >= fence,
{
    read_after(drop_limit(read, log_floor), fence)
}

/// An erasure-only rescan of a shorter tail cannot retract a previous release.
fn a_short_scan_preserves_the_longer_release(read: u64, through: u64, shorter: u64)
    requires shorter <= through,
{
    let first = crate::read_frontier::released(read, through);
    let again = release(Some(SuspendedReading::Erasure), first, shorter);
    assert(again == Release::Advance(first));
}

/// A tail without evidence must stay available for retry on both paths.
fn an_unread_tail_blocks_both_park_and_release(read: u64, through: u64) -> (out: (Park, Release))
    ensures out.0 == Park::Retain, out.1 == Release::Page,
{
    (park(Some(SuspendedReading::Unread)), release(Some(SuspendedReading::Unread), read, through))
}

/// The parked cut records the exact breach while the log keeps the underlying evidence.
fn a_breach_survives_in_both_seal_and_log(position: u64, read: u64, through: u64) -> (out: (Park, Release))
    ensures out.0 == Park::Seal(Some(position)), out.1 == Release::Page,
{
    let seal = park(Some(assess_scan(Scan::Breach(Some(position)), through, through)));
    let segments = release(Some(assess_scan(Scan::Breach(Some(position)), through, through)), read, through);
    (seal, segments)
}

fn a_breach_without_a_position_seals_the_cut(end: u64, read: u64, through: u64) -> (out: (Park, Release))
    ensures out.0 == Park::Seal(Some(through)), out.1 == Release::Page,
{
    let seal = park(Some(assess_scan(Scan::Breach(None), end, through)));
    let segments = release(Some(assess_scan(Scan::Breach(None), end, through)), read, through);
    (seal, segments)
}

}
