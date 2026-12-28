//! Storage roots, late erases, persisted edits and claim footprints.

use crate::{claim_step, edits_step, late_erase_step, layout_step};
use vstd::prelude::*;

verus! {

proof fn the_directory_distinguishes_partitions(a: u32, b: u32, count: u32)
    requires
        layout_step::valid_partition(a, count),
        layout_step::valid_partition(b, count),
        layout_step::directory(a, count) == layout_step::directory(b, count),
    ensures a == b,
{
}

proof fn a_foreign_publication_is_never_kept(owner: u128, db: u128, at: u64, next: u64, ge: bool)
    requires owner != db,
    ensures late_erase_step::owned(owner, db, if late_erase_step::newer(at, next, ge) { next } else { at }) is None,
{
}

proof fn publication_selection_never_goes_back(at: u64, next: u64, ge: bool)
    ensures
        (if late_erase_step::newer(at, next, ge) { next } else { at }) >= at,
        (if late_erase_step::newer(at, next, ge) { next } else { at }) >= next,
{
}

proof fn persisted_clock_round_trips(first: i64, second: i64)
    ensures
        edits_step::read_clock::<()>(
            Ok(edits_step::clock(first, second).0), Ok(edits_step::clock(first, second).1),
        ) == Ok((first, second)),
{
}

proof fn the_first_missing_time_wins(first: u32, second: u32)
    ensures edits_step::read_clock(Err(first), Err(second)) == Err(first),
{
}

proof fn a_full_claim_can_only_extend_a_known_table(candidate: Option<(u64, bool)>, count: usize, entry: u64)
    requires count >= 32, claim_step::admitted(candidate, count) == Some(entry),
    ensures candidate == Some((entry, true)),
{
}

proof fn an_invalid_region_cannot_survive_as_detail(whole: bool, detail: u64)
    ensures claim_step::selected(detail, !claim_step::broad(whole, true)) is None,
{
}

}
