use crate::production::{
    admit, below_history_floor, classify_fault, clip_first, feed_hold_due, grantable, installed,
    interval_live, may_install,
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

}
