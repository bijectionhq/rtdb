use crate::replay_order::{admits_entry, following};
use vstd::prelude::*;

verus! {

fn admitted_step_is_one_successor(head: u64, position: u64, epoch: u64, entry_epoch: u64) {
    if let Some(next) = following(head) {
        if admits_entry(next, position, epoch, entry_epoch) {
            assert(position as int == head as int + 1);
            assert(epoch <= entry_epoch);
        }
    }
}

}
