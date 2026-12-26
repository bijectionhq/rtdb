//! Handle allocation, release and reverse lookup for a declared loss.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn successor(id: u64) -> u64 {
    if id == u64::MAX { 0 } else { (id + 1) as u64 }
}

// lean-link: keeper_round = RTDB.Log.KeeperRound.asker
pub open spec fn can_ask_spec(cell: bool, domain: bool, pool: bool, local: u128, requested: u128) -> bool {
    cell && domain && pool && local == requested
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires id < u64::MAX,
    ensures out == id + 1,
))]
pub(crate) fn increment(id: u64) -> u64 {
    id + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == successor(id),
))]
pub(crate) fn next_binding(id: u64) -> u64 {
    if id == u64::MAX { 0 } else { increment(id) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bound != released,
))]
pub(crate) fn keep_binding(bound: u64, released: u64) -> bool {
    bound != released
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (domain && pool),
))]
pub(crate) fn same_pool(domain: bool, pool: bool) -> bool {
    domain && pool
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (cell && domain && pool),
))]
pub(crate) fn same_scope(cell: bool, domain: bool, pool: bool) -> bool {
    cell && same_pool(domain, pool)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> local == requested,
))]
pub(crate) fn same_database(local: u128, requested: u128) -> bool {
    local == requested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == can_ask_spec(cell, domain, pool, local, requested),
))]
pub(crate) fn can_ask(cell: bool, domain: bool, pool: bool, local: u128, requested: u128) -> bool {
    same_scope(cell, domain, pool) && same_database(local, requested)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if end == 0 { None } else { Some((end - 1) as usize) },
))]
pub(crate) fn previous_binding(end: usize) -> Option<usize> {
    if end == 0 { None } else { Some(end - 1) }
}
