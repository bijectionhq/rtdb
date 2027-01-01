//! Pure verified decision steps of a principal: what it reserves of the memory budget, and whether its right counts for a
//! whole database.
//!
//! `verification/verus/auth_db_engine_steps` and `verification/verus/login_rules` mount this file and
//! `rust/crates/trust` verifies it in place.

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

/// Saturating heap byte estimate for a role principal (includes fixed 256-byte overhead).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 256,
        out >= bearer_bytes,
        out >= coverage_bytes,
        out >= token_len,
        (bearer_bytes as int + coverage_bytes as int + token_len as int + 256 <= usize::MAX as int)
            ==> out as int == bearer_bytes as int + coverage_bytes as int + token_len as int + 256,
        (bearer_bytes as int + coverage_bytes as int + token_len as int + 256 > usize::MAX as int)
            ==> out == usize::MAX,
))]
pub fn role_heap_bytes(bearer_bytes: usize, coverage_bytes: usize, token_len: usize) -> usize {
    let s1 = if bearer_bytes <= usize::MAX - coverage_bytes {
        bearer_bytes + coverage_bytes
    } else {
        usize::MAX
    };
    let s2 = if s1 <= usize::MAX - token_len {
        s1 + token_len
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

/// Whether a right counts for an operation on a whole database: the actor is known, holds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (known && holds)))]
pub fn over_whole_database(known: bool, holds: bool) -> bool {
    known && holds
}

/// How a configured account came to be this one.
#[derive(Clone, Copy)]
pub enum AccountProof {
    /// By its name alone, which a login rule trusts.
    Named,
    /// By a credential.
    Proved,
    /// By being in the process of the application that owns the database.
    EmbeddedOwner,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AccountProof {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> self is Proved || self is EmbeddedOwner,
    ))]
    pub(super) fn identifies_member(self) -> bool {
        !matches!(self, Self::Named)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> self is Proved))]
    pub(super) fn proves_account(self) -> bool {
        matches!(self, Self::Proved)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> length > 0))]
pub(super) fn has_subject(length: usize) -> bool {
    length != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> length > 0 && !contains_nul))]
pub(super) fn local_name(length: usize, contains_nul: bool) -> bool {
    has_subject(length) && !contains_nul
}

/// A key-only bearer owns no account allocation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        sizes == None ==> out == 0,
        sizes matches Some((identity, entry)) ==> out as int ==
            if identity as int + entry as int <= usize::MAX as int {
                identity as int + entry as int
            } else { usize::MAX as int },
))]
pub fn bearer_heap_bytes(sizes: Option<(usize, usize)>) -> usize {
    match sizes {
        Some((identity, entry)) => configured_heap_bytes(identity, 0, entry),
        None => 0,
    }
}
