// A cell that limits what the loss of its region costs admits a user write only within that distance of the newest
// certified cut (RTDB `Writer.RegionExposure`).
use crate::uncovered::admits_uncovered;
use vstd::prelude::*;

verus! {

/// UNCOVERED-1: the version an admitted write takes lies within the limit above the covered version.
fn an_admitted_version_is_within_the_limit(head: u64, ahead: u64, covered: u64, limit: u64) {
    let admitted = admits_uncovered(head, ahead, covered, limit);
    assert(admitted ==> head + ahead + 1 <= covered + limit);
}

/// UNCOVERED-2: an older observation of the coverage admits nothing that a newer one refuses.
fn an_old_observation_only_refuses_more(head: u64, ahead: u64, seen: u64, covered: u64, limit: u64)
    requires
        seen <= covered,
{
    let old = admits_uncovered(head, ahead, seen, limit);
    let new = admits_uncovered(head, ahead, covered, limit);
    assert(old ==> new);
}

/// UNCOVERED-3: a database whose head is covered admits a write under every limit.
fn a_covered_head_admits(head: u64, limit: u64)
    requires
        0 < limit,
{
    let admitted = admits_uncovered(head, 0, head, limit);
    assert(admitted);
}

/// UNCOVERED-4: admission is a prefix even when the covered cut plus
/// the loss budget exceeds the word limit.
fn wave_prefix(head: u64, earlier: u64, ahead: u64, covered: u64, limit: u64)
    requires earlier <= ahead,
{
    let later = admits_uncovered(head, ahead, covered, limit);
    let first = admits_uncovered(head, earlier, covered, limit);
    assert(later == (head + ahead <= u64::MAX && head + ahead + 1 <= covered + limit));
    assert(later ==> first);
}

} // verus!
