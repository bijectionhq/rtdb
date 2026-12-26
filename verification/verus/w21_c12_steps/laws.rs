//! Composition of the production steps at the boundaries between calls.

use vstd::prelude::*;

verus! {


proof fn adjacent_buckets_do_not_share_a_cut(start: i64, width: u64, next: i64, time: i64, end: Option<i64>)
    requires source_step::bound(start, width) == Some(next), source_step::covers(next, end, time),
    ensures !source_step::covers(start, source_step::bound(start, width), time),
{
}

proof fn every_representable_window_includes_its_start(start: i64, width: u64)
    requires 0 < width <= i64::MAX, start + width <= i64::MAX,
    ensures source_step::covers(start, source_step::bound(start, width), start),
{
}

proof fn keyring_layout_reads_back(objects: u8, pages: u8, expected_objects: u8, expected_pages: u8)
    ensures format_step::accepts(format_step::layout(objects, pages), expected_objects, expected_pages)
        <==> (objects == expected_objects && pages == expected_pages),
{
}

proof fn keyring_header_reads_back(n: u32)
    ensures format_step::version(format_step::header(n).0, format_step::header(n).1,
        format_step::header(n).2, format_step::header(n).3) == n,
{
    assert(((((n >> 24u32) as u8 as u32) << 24u32)
        | (((n >> 16u32) as u8 as u32) << 16u32)
        | (((n >> 8u32) as u8 as u32) << 8u32)
        | (n as u8 as u32)) == n) by (bit_vector);
}

proof fn a_matching_unit_never_revives_a_drop(generation: u64, earlier: bool, later: bool)
    ensures erasure_step::seen(erasure_step::seen(earlier, true), later),
        erasure_step::generation_at(Some((generation, true))) == None,
{
}

proof fn replay_fills_only_a_missing_copy(db: u128, child: u128, dependency: Option<u64>, recorded: bool)
    requires db != child,
    ensures restoration_step::order_flags(db, Some(child), dependency) == Some((dependency is Some, true)),
        restoration_step::fill(recorded, true) == !recorded,
        !restoration_step::fill(recorded || restoration_step::fill(recorded, true), true),
{
}



}
