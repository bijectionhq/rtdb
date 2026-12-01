#[path = "../../../rust/crates/db/src/multi/replay_protection/decision.rs"]
mod replay;
#[path = "../../../rust/crates/storage/src/read_drain_decision.rs"]
mod drain;

use drain::{provider_drain_completed, release_read_registration};
use replay::{RetainedCut, admits_publication, blocks_trim};
use vstd::prelude::*;

verus! {

// For the same provider registration and fence. The provider must implement
// ordered registration, fence inspection and the subsequent complete census.
fn a_registered_read_without_terminal_io_prevents_disposal(
    registered: u64,
    admitted: u64,
    fenced: u64,
    census: u64,
    terminal: Option<u64>,
    removed: Option<u64>,
) -> (disposes: bool)
    requires
        registered <= admitted < fenced <= census,
        removed matches Some(at) ==> (terminal matches Some(done) && admitted <= done <= at),
    ensures
        (terminal matches Some(done) ==> census < done) ==> !disposes,
        (removed matches Some(at) && at <= census) ==> disposes,
{
    let live = registered <= census && match removed {
        Some(at) => census < at,
        None => true,
    };
    provider_drain_completed(true, live)
}

fn the_exact_replay_can_read_then_release() {
    let admitted = RetainedCut { head: 29, floor: 23, checkpoint: Some(26) };
    let read = RetainedCut { head: 29, floor: 23, checkpoint: Some(26) };
    let published = admits_publication(Some(admitted), read);
    let blocked = blocks_trim(23, Some(40), 23, 39);
    let no_longer_held = blocks_trim(23, Some(40), 23, 40);
    assert(published && blocked && !no_longer_held);

    let before_release = a_registered_read_without_terminal_io_prevents_disposal(1, 2, 4, 5, Some(6), Some(7));
    let after_release = a_registered_read_without_terminal_io_prevents_disposal(1, 2, 4, 8, Some(6), Some(7));
    let ambiguous_io = release_read_registration(false, false);
    let completed_io = release_read_registration(true, false);
    assert(!before_release && after_release && !ambiguous_io && completed_io);
}

fn lost_or_foreign_retained_custody_cannot_publish() {
    let absent = admits_publication(None, RetainedCut { head: 29, floor: 23, checkpoint: Some(26) });
    let moved_floor = admits_publication(
        Some(RetainedCut { head: 29, floor: 23, checkpoint: Some(26) }),
        RetainedCut { head: 29, floor: 24, checkpoint: Some(26) },
    );
    let replaced_checkpoint = admits_publication(
        Some(RetainedCut { head: 29, floor: 23, checkpoint: Some(26) }),
        RetainedCut { head: 29, floor: 23, checkpoint: Some(27) },
    );
    let lost_checkpoint = admits_publication(
        Some(RetainedCut { head: 29, floor: 23, checkpoint: None }),
        RetainedCut { head: 29, floor: 23, checkpoint: None },
    );
    assert(!absent && !moved_floor && !replaced_checkpoint && !lost_checkpoint);
}

}

fn main() {}
