#[path = "../../../rust/crates/db/src/journal/replay_order.rs"]
mod replay_order;
#[path = "../../../rust/crates/tx/src/transact/checkpoint_input.rs"]
mod checkpoint_input;

use replay_order::{admits_checkpoint, admits_entry, following};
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

fn admitted_checkpoint_supplies_exact_base(head: u64, through: u64, announced: u64, restore: bool) {
    if let Some(next) = following(head) {
        if admits_checkpoint(head, next, through, announced, restore) {
            assert(through == head);
            assert(if restore { announced as int == through as int + 1 } else { announced > through });
        }
    }
}

fn eof_is_required(bytes_remaining: usize) {
    if checkpoint_input::consumed(bytes_remaining) {
        assert(bytes_remaining == 0);
    }
}

fn deferred_checkpoint_replays_both_sides_of_its_announcement() {
    let checkpoint_admitted = admits_checkpoint(40, 41, 40, 42, false);
    assert(checkpoint_admitted);
    let before_announcement = admits_entry(41, 41, 8, 8);
    assert(before_announcement);
    let at_announcement = admits_entry(42, 42, 8, 9);
    assert(at_announcement);
    let after_announcement = admits_entry(43, 43, 9, 9);
    assert(after_announcement);
    let rejected_gap = !admits_entry(41, 42, 8, 9);
    assert(rejected_gap);
    let rejected_previous_writer = !admits_entry(43, 43, 9, 8);
    assert(rejected_previous_writer);
    let rejected_older_checkpoint = !admits_checkpoint(40, 41, 39, 42, false);
    assert(rejected_older_checkpoint);
    let rejected_deferred_restore = !admits_checkpoint(40, 41, 40, 42, true);
    assert(rejected_deferred_restore);
}

}

fn main() {}
