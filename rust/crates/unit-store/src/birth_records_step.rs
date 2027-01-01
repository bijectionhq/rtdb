//! Birth and recovery commission decisions for a fork family.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn local_birth(database: u128, parent: u128) -> bool {
    parent == database
}

pub open spec fn leased(database: u128, founder: u128) -> bool {
    !(database == founder)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (local_birth(database, parent)),
))]
pub(crate) fn starts_family(database: u128, parent: u128) -> bool {
    database == parent
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (imported && !recorded),
))]
pub(crate) fn needs_region_record(imported: bool, recorded: bool) -> bool {
    imported && !recorded
}

/// Only a confirmed absence of replacement history permits creation at this home.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Ok(Some(founder)) <==> replaced == Ok(None),
        out == Ok(None) <==> (replaced matches Ok(Some(_))),
        replaced matches Err(error) ==> out == Err(error),
))]
pub(crate) fn lineage_to_create<F, R, E>(founder: F, replaced: Result<Option<R>, E>) -> Result<Option<F>, E> {
    match replaced {
        Ok(None) => Ok(Some(founder)),
        Ok(Some(_)) => Ok(None),
        Err(error) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (leased(database, founder)),
))]
pub(crate) fn foreign_candidate(database: u128, founder: u128) -> bool {
    database != founder
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (existing matches Some(id) && id != founder),
))]
pub(crate) fn birth_conflicts(existing: Option<u128>, founder: u128) -> bool {
    match existing {
        Some(id) => id != founder,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if root { Some(founder) } else { None }),
))]
pub(crate) fn root_founder(root: bool, founder: u128) -> Option<u128> {
    if root { Some(founder) } else { None }
}

#[allow(dead_code, reason = "Verus w13_c01_steps target; birth_origin::origin checks database == founder.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (database != root),
))]
pub(crate) fn imported_root(database: u128, root: u128) -> bool {
    database != root
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match length {
        None => out == Some(0u8),
        Some(n) => if n == 0 { out is None } else { out == Some(1u8) },
    },
))]
pub(crate) fn recovery_format(length: Option<usize>) -> Option<u8> {
    match length {
        None => Some(0),
        Some(0) => None,
        Some(_) => Some(1),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (leased(database, founder)),
))]
pub(crate) fn release_lease(database: u128, founder: u128) -> bool {
    founder != database
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (stored@ == mounted@),
))]
pub(crate) fn commission_matches(stored: &[u8], mounted: &[u8]) -> bool {
    if stored.len() != mounted.len() {
        return false;
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= stored@.len(),
            stored@.len() == mounted@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] stored@[i] == mounted@[i],
        decreases stored@.len() - at,
    ))]
    while at < stored.len() {
        if stored[at] != mounted[at] {
            return false;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(stored@ =~= mounted@); }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_loss && same_cell),
))]
pub(crate) fn names_loss(same_loss: bool, same_cell: bool) -> bool {
    same_loss && same_cell
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_losses == Some(true),
))]
pub(crate) fn accept_import(same_losses: Option<bool>) -> bool {
    match same_losses {
        Some(same) => same,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> root_birth_exists == Some(false),
))]
pub(crate) fn commission_needed(root_birth_exists: Option<bool>) -> bool {
    match root_birth_exists {
        Some(exists) => !exists,
        None => false,
    }
}
