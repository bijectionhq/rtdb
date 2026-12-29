//! Pure decision steps for keyring seals, claim ownership, entry budgets, and byte accumulation.
//!
//! Verus area `collection_steps`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a failed swap discard exclusively owns the object under its claimed keyring.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SwapDiscardCheck {
    Exclusive,
    Conflict,
}

/// Clamps an unsigned microsecond duration to `i64::MAX`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= 0i64,
    (raw <= i64::MAX as u128) ==> (out as u128 == raw),
    (raw > i64::MAX as u128) ==> (out == i64::MAX),
))]
pub fn saturating_micros(raw: u128) -> i64 {
    if raw <= i64::MAX as u128 {
        raw as i64
    } else {
        i64::MAX
    }
}

/// Checks and advances an in-memory reach-graph entry budget without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(total) => total as int == held as int + additional as int && total <= limit,
    None => held as int + additional as int > limit as int,
}))]
pub fn admit_entry_budget(held: usize, additional: usize, limit: usize) -> Option<usize> {
    if held <= limit && additional <= limit - held {
        Some(held + additional)
    } else {
        None
    }
}

/// Whether a claim is answered by the stored object's seal (either ringless, or matching the seal's ring).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!has_ring || seal_matches_ring),
))]
pub fn claim_matches_seal(has_ring: bool, seal_matches_ring: bool) -> bool {
    !has_ring || seal_matches_ring
}

/// Accumulates deleted and pending counts across passes without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 >= deleted,
    out.1 >= pending,
    (deleted as int + add_deleted as int <= usize::MAX as int) ==> (out.0 as int == deleted as int + add_deleted as int),
    (deleted as int + add_deleted as int > usize::MAX as int) ==> (out.0 == usize::MAX),
    (pending as int + add_pending as int <= usize::MAX as int) ==> (out.1 as int == pending as int + add_pending as int),
    (pending as int + add_pending as int > usize::MAX as int) ==> (out.1 == usize::MAX),
))]
pub fn add_collected_counts(
    deleted: usize,
    pending: usize,
    add_deleted: usize,
    add_pending: usize,
) -> (usize, usize) {
    let next_deleted = if add_deleted <= usize::MAX - deleted {
        deleted + add_deleted
    } else {
        usize::MAX
    };
    let next_pending = if add_pending <= usize::MAX - pending {
        pending + add_pending
    } else {
        usize::MAX
    };
    (next_deleted, next_pending)
}

/// Decides whether a swap upload claim set exclusively owns a candidate without conflicting with its stored seal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    SwapDiscardCheck::Exclusive => has_owners && all_owned && !seal_conflicts,
    SwapDiscardCheck::Conflict => !has_owners || !all_owned || seal_conflicts,
}))]
pub fn judge_swap_exclusive(
    has_owners: bool,
    all_owned: bool,
    seal_conflicts: bool,
) -> SwapDiscardCheck {
    if has_owners && all_owned && !seal_conflicts {
        SwapDiscardCheck::Exclusive
    } else {
        SwapDiscardCheck::Conflict
    }
}

/// Whether an erase-job claim carries a non-zero lease expiry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (expires != 0u64),
))]
pub fn is_leased_swap_expiry(expires: u64) -> bool {
    expires != 0
}

/// Whether a listed claim matches an owned swap-discard claim across all four identity fields.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_db && same_claimant && same_ring && same_object),
))]
pub fn swap_claim_matches_owned(
    same_db: bool,
    same_claimant: bool,
    same_ring: bool,
    same_object: bool,
) -> bool {
    same_db && same_claimant && same_ring && same_object
}

/// Whether a rooted unit object is missing its required stored seal while a ring-scoped claim protects it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (seal_absent && is_unit && has_ring_claim),
))]
pub fn missing_rooted_seal(seal_absent: bool, is_unit: bool, has_ring_claim: bool) -> bool {
    seal_absent && is_unit && has_ring_claim
}

/// Whether a rooted object contributes a `(key, seal)` pair to keyring cover before claim release.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (has_claims && has_seal),
))]
pub fn include_sealed_root(has_claims: bool, has_seal: bool) -> bool {
    has_claims && has_seal
}

/// Whether an object in a retirement walk must be probed for prior removal because its seal was absent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (is_unit && !in_seals && !in_claims && !unfollowed),
))]
pub fn lost_since_requires_probe(
    is_unit: bool,
    in_seals: bool,
    in_claims: bool,
    unfollowed: bool,
) -> bool {
    is_unit && !in_seals && !in_claims && !unfollowed
}

/// Whether probing another distinct candidate stays within the audit byte-probe cap.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (seen_len <= max_probes),
))]
pub fn probe_bytes_within_limit(seen_len: usize, max_probes: usize) -> bool {
    seen_len <= max_probes
}

/// Adds physical candidate bytes with overflow refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(sum) => sum as int == total as int + bytes as int && sum as int <= u64::MAX as int,
    None => total as int + bytes as int > u64::MAX as int,
}))]
pub fn accumulate_candidate_bytes(total: u64, bytes: u64) -> Option<u64> {
    if bytes <= u64::MAX - total {
        Some(total + bytes)
    } else {
        None
    }
}

/// Whether a non-empty scope set requires writing a witnessed retirement lease.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !scopes_empty,
))]
pub fn needs_lease_write(scopes_empty: bool) -> bool {
    !scopes_empty
}

/// Whether a root's cached name set exceeded the in-memory cap and must fall back to streaming match.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (len > max_names),
))]
pub fn catalog_name_budget_exceeded(len: usize, max_names: usize) -> bool {
    len > max_names
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum InventoryAction {
    Missing,
    Judge,
    WithdrawNamed,
    Keep,
}

/// A recorded puncture needs the ring's names even when another upload is undecided.
/// Beside another claim only named late objects can be withdrawn.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Missing) <==> (recorded && !named),
    (out is Judge) <==> ((!recorded || named) && !other_claims),
    (out is WithdrawNamed) <==> (other_claims && named && late > 0),
    (out is Keep) <==> ((!recorded || named) && other_claims && (!named || late == 0)),
))]
pub fn inventory_step(named: bool, recorded: bool, other_claims: bool, late: usize) -> InventoryAction {
    if lost_inventory(named, recorded) {
        InventoryAction::Missing
    } else if !other_claims {
        InventoryAction::Judge
    } else if withdraw_beside_claims(named, late) {
        InventoryAction::WithdrawNamed
    } else {
        InventoryAction::Keep
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (recorded && !named)))]
fn lost_inventory(named: bool, recorded: bool) -> bool {
    !named && recorded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (named && late > 0)))]
fn withdraw_beside_claims(named: bool, late: usize) -> bool {
    named && late != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (absent && opens)))]
pub fn probe_lost_name(absent: bool, opens: bool) -> bool {
    absent && opens
}

#[cfg(test)]
mod tests {
    use super::{InventoryAction::*, inventory_step};

    #[test]
    fn missing_names_take_precedence_over_competing_claims() {
        assert_eq!(inventory_step(false, true, true, 1), Missing);
        assert_eq!(inventory_step(false, true, false, 0), Missing);
        assert_eq!(inventory_step(false, false, false, 1), Judge);
        assert_eq!(inventory_step(false, false, true, 1), Keep);
        assert_eq!(inventory_step(true, true, true, 0), Keep);
        assert_eq!(inventory_step(true, true, true, 1), WithdrawNamed);
        assert_eq!(inventory_step(true, true, false, 1), Judge);
    }
}
