//! Pure verified decision steps and state machines for `typed::judge::bounds`.
//!
//! Covers block-row identity validation, erase/expiry charging gates, seed-generation
//! filtering, debit authority checks, exact-reclaim close prechecks, credit-netting
//! transitions, lease retention, reclamation eligibility, and timeline full-denial detection.
//!
//! `verification/verus/w10_qqt_steps` mounts this file and `rust/crates/query` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Action to take on an owner's credit entry after netting a bound delta.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CreditUpdateAction {
    Unchanged,
    RemoveCredit,
    SetCredit(u64),
}

/// Precheck outcome for `Reclaims::close` before reading stored bound rows.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClosePrecheck {
    AlreadyClosed,
    FreshUnclosable,
    NeedsRead,
}

/// Later writes in a bounds plan must see earlier row writes in the same batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out,
))]
pub fn plan_tracks_rows() -> bool {
    true
}

/// Whether a stored block row matches the expected bound id and owner id.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bound_matches && owner_matches),
))]
pub fn block_row_identity_matches(bound_matches: bool, owner_matches: bool) -> bool {
    bound_matches && owner_matches
}

/// Whether an erased row's unread columns keep a declared total charged (`!keeps_erased && untold`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!keeps_erased && untold),
))]
pub fn stays_charged_applies(keeps_erased: bool, untold: bool) -> bool {
    !keeps_erased && untold
}

/// Whether an erase over an expiring table leaves expired-fold totals uncounted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!lacks_empty && def_expires && ended),
))]
pub fn goes_uncounted_applicable(lacks_empty: bool, def_expires: bool, ended: bool) -> bool {
    !lacks_empty && def_expires && ended
}

/// Whether a write changes a bound total (erases leave totals that keep erased rows unchanged).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(is_erase && keeps_erased),
))]
pub fn write_affects_total(is_erase: bool, keeps_erased: bool) -> bool {
    !(is_erase && keeps_erased)
}

/// Whether a staged seed belongs to an earlier batch and already counts rows in this commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_seed && seed_gen != batch_position),
))]
pub fn seed_from_earlier_batch(has_seed: bool, seed_gen: u64, batch_position: u64) -> bool {
    has_seed && seed_gen != batch_position
}

/// Precheck for `Reclaims::close`: timed or already-reclaimed groups are closed; fresh groups cannot close.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (is_timed || already_reclaimed) ==> (out is AlreadyClosed),
        (!(is_timed || already_reclaimed) && is_fresh) ==> (out is FreshUnclosable),
        (!(is_timed || already_reclaimed) && !is_fresh) ==> (out is NeedsRead),
))]
pub fn close_precheck(is_timed: bool, already_reclaimed: bool, is_fresh: bool) -> ClosePrecheck {
    if is_timed || already_reclaimed {
        ClosePrecheck::AlreadyClosed
    } else if is_fresh {
        ClosePrecheck::FreshUnclosable
    } else {
        ClosePrecheck::NeedsRead
    }
}

/// Whether a pending exact reclaim seeds a bound's initial `Held` rows during settlement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!state_fresh && has_reclaim),
))]
pub fn reclaims_should_seed(state_fresh: bool, has_reclaim: bool) -> bool {
    !state_fresh && has_reclaim
}

/// Whether a live lease prevents deleting an emptied bound account.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!for_good && any_live_headroom),
))]
pub fn account_lease_active(for_good: bool, any_live_headroom: bool) -> bool {
    !for_good && any_live_headroom
}

/// Decides how to update the parent row's credit map for `owner` after netting.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (remaining == previous) ==> (out is Unchanged),
        (remaining != previous && remaining == 0u64) ==> (out is RemoveCredit),
        (remaining != previous && remaining != 0u64) ==> (out == CreditUpdateAction::SetCredit(remaining)),
))]
pub fn credit_update_action(previous: u64, remaining: u64) -> CreditUpdateAction {
    if remaining == previous {
        CreditUpdateAction::Unchanged
    } else if remaining == 0 {
        CreditUpdateAction::RemoveCredit
    } else {
        CreditUpdateAction::SetCredit(remaining)
    }
}

/// Whether a write to a table is charged: where the table declares a bound, or where a stage of an earlier batch is seeding one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (declares_bound || earlier_stages > 0),
))]
pub fn counts_writes(declares_bound: bool, earlier_stages: usize) -> bool {
    declares_bound || earlier_stages != 0
}

/// Whether a stage is the one that seeds the named index at this generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_index && seed == Some(generation)),
))]
pub fn seeds_generation(same_index: bool, seed: Option<u64>, generation: u64) -> bool {
    match seed {
        Some(held) => same_index && held == generation,
        None => false,
    }
}

/// Whether two names are of one bound: an index name is unique only within its table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_table && same_index),
))]
pub fn is_same_bound(same_table: bool, same_index: bool) -> bool {
    same_table && same_index
}

/// Whether a total gives back what an erased row held: it does not keep erased rows, and the row tells its share.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!keeps_erased && !untold),
))]
pub fn erase_refunds(keeps_erased: bool, untold: bool) -> bool {
    !keeps_erased && !untold
}

/// What an operation raises a timeline by at most. One that raises it nowhere spends nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        highest matches Some(rise) ==> out == rise,
        highest is None ==> out == 0,
))]
pub fn charged_rise(highest: Option<i128>) -> i128 {
    match highest {
        Some(rise) => rise,
        None => 0,
    }
}

/// Whether a group plan belongs to `table` and names an index that is ending.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_table && in_ended),
))]
pub fn group_ended_in_table(same_table: bool, in_ended: bool) -> bool {
    same_table && in_ended
}

/// Whether a timeline crossing denial leaves zero remaining headroom (`full == true`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> headroom == 0u64,
))]
pub fn timeline_denial_is_full(headroom: u64) -> bool {
    headroom == 0
}
