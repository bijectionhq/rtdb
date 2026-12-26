//! Checks on the ledger effects of a refused typed write.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn settled(spent: u64, grant: u64) -> bool { grant > 0 && spent == grant }

pub open spec fn removable(grant: Option<u64>) -> bool { grant == Some(0u64) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_key && same_bound),
))]
pub(crate) fn parent_key(same_key: bool, same_bound: bool) -> bool {
    same_key && same_bound
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (exact && conserved == Some(true)),
))]
pub(crate) fn balanced(exact: bool, conserved: Option<bool>) -> bool {
    exact && matches!(conserved, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (owner <= u32::MAX as u64),
))]
pub(crate) fn legal_owner(owner: u64) -> bool {
    owner <= u32::MAX as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (block_table && bound_matches && owner == Some(expected)),
))]
pub(crate) fn block_key(block_table: bool, bound_matches: bool, owner: Option<u64>, expected: u64) -> bool {
    block_table && bound_matches && match owner { Some(id) => id == expected, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (headroom == 0 && lease == i64::MIN),
))]
pub(crate) fn closed(headroom: u64, lease: i64) -> bool {
    headroom == 0 && lease == i64::MIN
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (settled(spent, grant)),
))]
pub(crate) fn fully_spent(spent: u64, grant: u64) -> bool {
    spent == grant && grant != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (always && !expires && units == 0),
))]
pub(crate) fn permanent(always: bool, expires: bool, units: usize) -> bool {
    always && !expires && units == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (block_table && units == 0),
))]
pub(crate) fn delete_block(block_table: bool, units: usize) -> bool {
    block_table && units == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (removable(grant)),
))]
pub(crate) fn zero_grant(grant: Option<u64>) -> bool {
    matches!(grant, Some(0))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count != 0),
))]
pub(crate) fn has_effects(count: usize) -> bool {
    count != 0
}
