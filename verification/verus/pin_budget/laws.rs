use crate::production::slot_admits;
use vstd::prelude::*;

verus! {

// LAW Budget.slots_admit_one: one slot fits exactly while the held count is below the limit.
pub fn one_slot_fits_exactly_below_the_limit(held: u64, limit: u64) {
    let out = slot_admits(held, limit);
    assert(out <==> held < limit);
}

// LAW Budget.admit_antitone (slots): holding more never admits more.
pub fn holding_more_never_admits_more(held: u64, more: u64, limit: u64)
    requires held <= more,
{
    let fewer = slot_admits(held, limit);
    let larger = slot_admits(more, limit);
    assert(larger ==> fewer);
}

// LAW Budget.slots_admit_one at the limit: a full class refuses, and a slot given back admits again.
pub fn a_full_class_refuses_and_a_freed_slot_admits(limit: u64)
    requires limit > 0,
{
    let full = slot_admits(limit, limit);
    let freed = slot_admits(limit - 1, limit);
    assert(!full && freed);
}

}
