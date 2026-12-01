#[path = "../../../rust/crates/db/src/multi/retirement/decision.rs"]
mod readback;
#[path = "../../../rust/crates/server/src/multi/activation/retirement/decision.rs"]
mod authority;
#[path = "../../../rust/crates/multi/src/application/disposal/decision.rs"]
mod providers;

use authority::{admits_retirement_readback, matches_retirement_epoch};
use providers::confirms_terminal;
use readback::reader_holds_clear;
use vstd::prelude::*;

verus! {

fn may_purge_after_readback(
    scheduled: u64,
    retired: u64,
    stream: u128,
    key_incarnation: u128,
    terminal: u64,
    sealed_cut_matches_readback: bool,
    live_journal_hold: bool,
    live_store_hold: bool,
    observed: Option<(u64, bool)>,
) -> (purges: bool)
    ensures purges == (
        scheduled == retired && stream == key_incarnation && sealed_cut_matches_readback
        && !live_journal_hold && !live_store_hold
        && (observed matches Some((head, same_signed_cut)) ==> head == terminal && same_signed_cut)
    ),
{
    reader_holds_clear(live_journal_hold, live_store_hold)
        && admits_retirement_readback(scheduled, retired, sealed_cut_matches_readback, key_incarnation, stream)
        && confirms_terminal(terminal, observed)
}

fn exact_retirement_can_settle_and_resume_after_deletion() {
    let terminal = may_purge_after_readback(6, 6, 12, 12, 20, true, false, false, Some((20, true)));
    let deleted = may_purge_after_readback(6, 6, 12, 12, 20, true, false, false, None);
    assert(terminal && deleted);

    let stale_plan = matches_retirement_epoch(5, 6);
    let stale_head = confirms_terminal(20, Some((21, true)));
    let wrong_history = confirms_terminal(20, Some((20, false)));
    assert(!stale_plan && !stale_head && !wrong_history);
}

fn an_unread_or_held_cut_cannot_authorize_a_plan() {
    let wrong_incarnation = may_purge_after_readback(6, 6, 12, 13, 20, true, false, false, Some((20, true)));
    let wrong_seal = may_purge_after_readback(6, 6, 12, 12, 20, false, false, false, Some((20, true)));
    let journal_held = may_purge_after_readback(6, 6, 12, 12, 20, true, true, false, Some((20, true)));
    let store_held = may_purge_after_readback(6, 6, 12, 12, 20, true, false, true, Some((20, true)));
    assert(!wrong_incarnation && !wrong_seal && !journal_held && !store_held);
}

}

fn main() {}
