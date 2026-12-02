#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold/src/changes.rs"]
mod changes;
mod kernel_laws;

#[path = "../../../rust/crates/db/src/replay/change_history.rs"]
mod change_history;
#[path = "../../../rust/crates/node/src/serving/store_watch_window.rs"]
mod store_watch_window;

use change_history::ChangeHistoryCoverage;
use store_watch_window::{Cursor, cursor};
use vstd::prelude::*;

verus! {

fn declares_coverage_only_for_the_intersection(retained: u64, indexed: u64, after: u64) {
    let coverage = ChangeHistoryCoverage { retained_after: retained, indexed_after: indexed };
    let floor = coverage.after_floor();
    assert((floor <= after) == (retained <= after && indexed <= after));
}

fn retained_but_skipped_cursor_requires_replay(retained: u64, indexed: u64, after: u64)
    requires retained <= after < indexed,
{
    let coverage = ChangeHistoryCoverage { retained_after: retained, indexed_after: indexed };
    let replay = coverage.needs_replay(after);
    assert(replay);
    let floor = coverage.after_floor();
    assert(after < floor);
    let complete = ChangeHistoryCoverage { retained_after: retained, indexed_after: retained };
    let new_floor = complete.after_floor();
    assert(new_floor <= after);
}

fn replay_cannot_recover_expired_history(retained: u64, indexed: u64, after: u64)
    requires after < retained,
{
    let coverage = ChangeHistoryCoverage { retained_after: retained, indexed_after: indexed };
    let replay = coverage.needs_replay(after);
    let floor = coverage.after_floor();
    assert(!replay && after < floor);
}

fn indexed_boundary_is_inclusive(retained: u64, indexed: u64)
    requires retained <= indexed,
{
    let coverage = ChangeHistoryCoverage { retained_after: retained, indexed_after: indexed };
    let replay = coverage.needs_replay(indexed);
    let floor = coverage.after_floor();
    assert(!replay && floor == indexed);
}

fn admitted_watch_cannot_miss_a_touch_in_the_skipped_prefix(
    retained: u64, indexed: u64, after: u64, through: u64, skipped_touch: u64,
)
    requires skipped_touch <= indexed,
{
    let coverage = ChangeHistoryCoverage { retained_after: retained, indexed_after: indexed };
    let floor = coverage.after_floor();
    let admission = cursor(true, after, floor, through);
    assert(matches!(admission, Cursor::Retained) ==> skipped_touch <= after);
}

}
