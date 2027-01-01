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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (requested && !present),
))]
pub(super) fn needs_index(requested: bool, present: bool) -> bool {
    requested && !present
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (addressed && balanced && !duplicate),
))]
pub(super) fn admit_parent(addressed: bool, balanced: bool, duplicate: bool) -> bool {
    addressed && balanced && !duplicate
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if first { Some((id, owner, grant)) } else { None }),
))]
pub(super) fn first_block_change<T>(first: bool, id: T, owner: u64, grant: u64) -> Option<(T, u64, u64)> {
    if first { Some((id, owner, grant)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bare && zero),
))]
pub(super) fn removable_block(bare: bool, zero: bool) -> bool {
    bare && zero
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires current < 4,
    ensures out < 4, out == (current + 1) % 4,
))]
pub(super) fn next_slot(current: usize) -> usize {
    if current == 3 { 0 } else { current + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if placed { 4int } else { 3int },
))]
pub(super) fn posting_width(placed: bool) -> usize {
    if placed { 4 } else { 3 }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replacement_cycles_through_all_slots() {
        assert_eq!([0, 1, 2, 3].map(next_slot), [1, 2, 3, 0]);
        assert!(needs_index(true, false));
        assert!(!needs_index(false, false));
        assert!(!needs_index(true, true));
        assert_eq!(posting_width(true), 4);
        assert_eq!(posting_width(false), 3);
    }

    #[test]
    fn only_the_first_block_change_receives_the_grant() {
        assert_eq!(first_block_change(true, 1, 2, 0), Some((1, 2, 0)));
        assert_eq!(first_block_change(true, 1, 2, 3), Some((1, 2, 3)));
        assert_eq!(first_block_change(false, 1, 2, 3), None);
    }

    #[test]
    fn a_refusal_cannot_replace_a_parent_or_remove_a_live_grant() {
        assert!(admit_parent(true, true, false));
        assert!(!admit_parent(true, true, true));
        assert!(!admit_parent(true, false, false));
        assert!(!removable_block(true, false));
        assert!(!removable_block(false, true));
    }
}
