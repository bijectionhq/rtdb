//! Pure verified decision steps for `fence.rs`.
//!
//! Covers fence lineage-name syntax, seal receipt replacement, enrollment-change
//! gating, register emptiness, confirmation deduplication, and issuer-floor change
//! detection.
//!
//! `verification/verus/w7_typed_mem_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Checks whether an incoming entry receipt `at` supersedes an existing seal receipt `sealed_at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> at > sealed_at,
))]
pub fn seal_receipt_advances(at: u64, sealed_at: u64) -> bool {
    at > sealed_at
}

/// Checks whether storing an enrollment mutates the ledger entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(keeps && current_active == next_active),
))]
pub fn enrollment_update_needed(keeps: bool, current_active: bool, next_active: bool) -> bool {
    !(keeps && current_active == next_active)
}

/// Checks whether a fence register is empty (no ledgers and no authorities).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ledgers_empty && authorities_empty),
))]
pub fn register_is_empty(ledgers_empty: bool, authorities_empty: bool) -> bool {
    ledgers_empty && authorities_empty
}

/// Checks whether confirming a lineage changes the confirmation register.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !already_confirms,
))]
pub fn confirm_changes_register(already_confirms: bool) -> bool {
    !already_confirms
}

/// Checks whether recording an observed issuer authority updates the stored authority.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !same_as_current,
))]
pub fn issuer_record_changes(same_as_current: bool) -> bool {
    !same_as_current
}
