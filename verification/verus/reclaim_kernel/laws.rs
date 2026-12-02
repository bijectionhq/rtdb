use crate::production::{
    admit, below_history_floor, classify_fault, clip_first, feed_hold_due, grantable, installed,
    interval_live, may_install, recovery_suffix, source_trim_bound, uncovered_beside,
};
use vstd::prelude::*;

verus! {

fn reachable_names_cannot_be_granted(born: bool, closed: bool)
{
    let accepted = grantable(born, true, closed);
    assert(!accepted);
}

fn uninstalled_epoch_cannot_admit(current: u64, requested: u64)
    requires current != requested,
{
    let accepted = installed(Some(current), requested);
    assert(!accepted);
}

fn epoch_cannot_regress(current: u64, requested: u64)
    requires requested < current,
{
    let accepted = may_install(Some(current), requested);
    assert(!accepted);
}

fn retirement_cut_is_excluded(born: u64, retired: u64)
    requires born < retired,
{
    let active = interval_live(born, Some(retired), retired, retired);
    assert(!active);
}

// LEAN RTDB.Reclaim.uncovered_beside_partitions
fn uncovered_frontier_partitions_the_range(
    first: u128, last: u128, covered_first: u128, covered_last: u128, point: u128,
)
    requires covered_first <= covered_last, covered_first <= last, first <= covered_last,
{
    let (gap_last, next) = uncovered_beside(first, last, covered_first, covered_last);
    let in_gap = match gap_last {
        Some(end) => first <= point && point <= end,
        None => false,
    };
    let in_suffix = match next {
        Some(begin) => begin <= point && point <= last,
        None => false,
    };
    assert((in_gap || in_suffix)
        <==> (first <= point && point <= last && (point < covered_first || covered_last < point)));
    assert(!(in_gap && in_suffix));
}

fn admission_protects_both_proposals(
    cut: u64, published: u64, published_exact: bool, pending: u64, pending_exact: bool,
)
{
    let allowed = admit(cut, published, published_exact, Some(pending), pending_exact);
    assert(allowed ==> published <= cut || published_exact);
    assert(allowed ==> pending <= cut || pending_exact);
}

fn missing_covered_name_is_fault()
{
    let fault = classify_fault(true, true);
    assert(fault);
}

fn clip_excludes_all_older_cuts(old: u64, rotation: u64)
{
    let first = clip_first(old, rotation);
    assert(first >= rotation && first >= old);
}

fn a_feed_hold_expires_at_its_deadline(deadline: i64)
{
    let due = feed_hold_due(deadline, deadline);
    assert(due);
}

fn a_cap_below_the_floor_refuses_at_the_floor_cut(floor: u64, cap: i64, floor_time: i64)
    requires cap < floor_time,
{
    let refused = below_history_floor(floor, floor, Some(cap), floor_time);
    assert(refused);
}

fn the_first_source_coordinate_has_no_prior_trim(resolved: u128)
{
    let chosen = source_trim_bound(resolved, Some(0));
    assert(chosen.is_none());
}

fn source_trim_keeps_the_first_required_coordinate(resolved: u128, first: u128)
{
    if let Some(chosen) = source_trim_bound(resolved, Some(first)) {
        assert(chosen < first && chosen <= resolved);
    }
}

fn the_last_replica_position_has_no_suffix_anchor(suffix: Option<u64>)
{
    let covered = recovery_suffix(u64::MAX, suffix);
    assert(!covered);
}

}
