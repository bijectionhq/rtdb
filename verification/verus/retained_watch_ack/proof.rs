#[path = "../../../rust/crates/writer/src/acknowledged.rs"]
mod acknowledged;

use acknowledged::{Cut, admits_entry, belongs_to, bind};
use vstd::prelude::*;

verus! {

fn an_acknowledged_group_preserves_the_original_batch_only() {
    let tail = [93u8; 32];
    let rejected = bind(Cut { log_number: 7, epoch: 5, through: 11 }, 10,
        vec![81u64, 82], vec![200u64, 212], tail);
    assert(rejected.is_none());
    let short = bind(Cut { log_number: 7, epoch: 5, through: 11 }, 11,
        vec![81u64, 82], vec![212u64], tail);
    assert(short.is_none());
    let valid = bind(Cut { log_number: 7, epoch: 5, through: 11 }, 11,
        vec![81u64, 82], vec![200u64, 212], tail);
    assert(valid.is_some());
    if let Some(accepted) = valid {
        let (cut, writes, charges, digest) = accepted.into_parts();
        let owner = belongs_to(&cut, 7, 5);
        let other_log = belongs_to(&cut, 8, 5);
        let other_writer = belongs_to(&cut, 7, 6);
        assert(owner && !other_log && !other_writer);
        assert(cut.through == 11);
        assert(writes@ =~= seq![81u64, 82]);
        assert(charges@ =~= seq![200u64, 212]);
        assert(digest@ == tail@);
    }
}

fn input_entries_use_one_writer_epoch_and_contiguous_positions() {
    let next = admits_entry(10, 1, 11, 5, 5);
    let gap = admits_entry(10, 1, 12, 5, 5);
    let foreign = admits_entry(10, 1, 11, 5, 4);
    let exhausted = admits_entry(u64::MAX, 1, 0, 5, 5);
    assert(next && !gap && !foreign && !exhausted);
}

}
