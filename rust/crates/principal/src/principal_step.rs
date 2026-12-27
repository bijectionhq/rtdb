//! Pure verified decision steps of a principal: what it reserves of the memory budget, and whether its right counts for a
//! whole database.
//!
//! `verification/verus/auth_db_engine_steps` and `verification/verus/login_rules` mount this file and
//! `rust/crates/principal` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Checked total byte reservation for a principal: fails closed on addressable-memory overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) <==> heap as int + self_size as int <= usize::MAX as int,
        out matches Some(total) ==> total as int == heap as int + self_size as int,
))]
pub fn principal_allocation_bytes(heap: usize, self_size: usize) -> Option<usize> {
    if heap <= usize::MAX - self_size {
        Some(heap + self_size)
    } else {
        None
    }
}

/// Saturating heap byte estimate for a configured principal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= account_bytes,
        out >= policy_bytes,
        out >= entry_bytes,
        (account_bytes as int + policy_bytes as int + entry_bytes as int <= usize::MAX as int)
            ==> out as int == account_bytes as int + policy_bytes as int + entry_bytes as int,
        (account_bytes as int + policy_bytes as int + entry_bytes as int > usize::MAX as int)
            ==> out == usize::MAX,
))]
pub fn configured_heap_bytes(account_bytes: usize, policy_bytes: usize, entry_bytes: usize) -> usize {
    let ab = if account_bytes <= usize::MAX - policy_bytes {
        account_bytes + policy_bytes
    } else {
        usize::MAX
    };
    if ab <= usize::MAX - entry_bytes {
        ab + entry_bytes
    } else {
        usize::MAX
    }
}

/// Saturating heap byte estimate for a capability principal (includes fixed 256-byte overhead).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 256,
        out >= bearer_bytes,
        out >= coverage_bytes,
        out >= chain_len,
        (bearer_bytes as int + coverage_bytes as int + chain_len as int + 256 <= usize::MAX as int)
            ==> out as int == bearer_bytes as int + coverage_bytes as int + chain_len as int + 256,
        (bearer_bytes as int + coverage_bytes as int + chain_len as int + 256 > usize::MAX as int)
            ==> out == usize::MAX,
))]
pub fn capability_heap_bytes(bearer_bytes: usize, coverage_bytes: usize, chain_len: usize) -> usize {
    let s1 = if bearer_bytes <= usize::MAX - coverage_bytes {
        bearer_bytes + coverage_bytes
    } else {
        usize::MAX
    };
    let s2 = if s1 <= usize::MAX - chain_len {
        s1 + chain_len
    } else {
        usize::MAX
    };
    if s2 <= usize::MAX - 256 {
        s2 + 256
    } else {
        usize::MAX
    }
}

/// Saturating memory charge for one key range entry (`start_len + end_len + 48`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 48,
        out >= start_len,
        out >= end_len,
        (start_len as int + end_len as int + 48 <= usize::MAX as int)
            ==> out as int == start_len as int + end_len as int + 48,
        (start_len as int + end_len as int + 48 > usize::MAX as int)
            ==> out == usize::MAX,
))]
pub fn key_range_memory_bytes(start_len: usize, end_len: usize) -> usize {
    let s = if start_len <= usize::MAX - end_len {
        start_len + end_len
    } else {
        usize::MAX
    };
    if s <= usize::MAX - 48 {
        s + 48
    } else {
        usize::MAX
    }
}

/// Saturating memory charge for one label entry (`capacity + 32`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 32,
        out >= capacity,
        (capacity as int + 32 <= usize::MAX as int)
            ==> out as int == capacity as int + 32,
        (capacity as int + 32 > usize::MAX as int)
            ==> out == usize::MAX,
))]
pub fn label_entry_memory_bytes(capacity: usize) -> usize {
    if capacity <= usize::MAX - 32 {
        capacity + 32
    } else {
        usize::MAX
    }
}

/// Whether a right counts for an operation on a whole database: the actor is known, holds it, and sees every label.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (known && holds && all_labels)))]
pub fn over_whole_database(known: bool, holds: bool, all_labels: bool) -> bool {
    known && holds && all_labels
}
