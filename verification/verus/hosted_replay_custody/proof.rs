#[path = "../../../rust/crates/db/src/multi/replay_protection/decision.rs"]
mod replay;

use replay::{RetainedCut, admits_publication, blocks_trim};
use vstd::prelude::*;

verus! {

fn exact_replay_holds_the_trim_boundary_until_expiry() {
    let admitted = RetainedCut { head: 29, floor: 23, checkpoint: Some(26) };
    let read = RetainedCut { head: 29, floor: 23, checkpoint: Some(26) };
    let published = admits_publication(Some(admitted), read);
    let blocked = blocks_trim(23, Some(40), 23, 39);
    let no_longer_held = blocks_trim(23, Some(40), 23, 40);
    assert(published && blocked && !no_longer_held);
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
