use crate::decision::{accounted, natural, reaches};
use crate::ledger::{Listing, MaskingMark, before_a_cut};
use crate::record::{Retirement, frontier_of, gone_of};
use vstd::prelude::*;

verus! {

fn the_first_erase_is_entry_one(position: u64) {
    let number = MaskingMark::default().number_of(position);
    assert(number == Some(1u64));
}

/// A mark that is put back at the newest entry counts every entry that the ledger lists and every one it retired. With a
/// smaller count a reader would refuse the whole ledger, and with a larger one it would not see that an entry is lost.
fn a_mark_put_back_counts_every_entry(ledger: Listing)
    requires
        ledger.positions@.len() > 0,
        forall|i: int, j: int| 0 <= i < j < ledger.positions@.len() ==> (#[trigger] ledger.positions@[i]) < (#[trigger] ledger.positions@[j]),
        !reaches(natural(frontier_of(ledger.retired)), ledger.positions@.last() as nat),
        gone_of(ledger.retired) + ledger.positions@.len() <= u64::MAX,
{
    if let Some(newest) = ledger.newest() {
        let number = ledger.number_of(newest);
        proof {
            let last = ledger.positions@.len() - 1;
            assert(ledger.positions@[last] == newest);
            before_a_cut(ledger.positions@, newest, last);
        }
        assert(number == gone_of(ledger.retired) + ledger.positions@.len());
    }
}

/// Where no remembered erase is reported as lost, the ledger lists or retired each of them.
fn no_lost_erase_is_passed_over(ledger: &Listing, remembered: &[u64])
{
    let lost = ledger.unaccounted(remembered);
    if lost.is_none() {
        assert(forall|i: int| 0 <= i < remembered@.len()
            ==> accounted(ledger.positions@, frontier_of(ledger.retired), #[trigger] remembered@[i]));
    }
}

/// A mark that was taken over a retired prefix never names an entry at or below it as the next one.
fn a_retired_entry_is_not_entered_again(mark: MaskingMark, retired: Retirement, at: u64)
    requires at < retired.through,
{
    let number = mark.over(Some(retired)).number_of(at);
    assert(number is None);
}

}
