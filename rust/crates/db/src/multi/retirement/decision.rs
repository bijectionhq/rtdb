#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!live_journal_hold && !live_store_hold)))]
pub(super) fn reader_holds_clear(live_journal_hold: bool, live_store_hold: bool) -> bool {
    !live_journal_hold && !live_store_hold
}
