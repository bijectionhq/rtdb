//! The decisions that a bound's ledger makes over all owners: the first move of a judgement, what a reclaim still misses,
//! and which entries the `blocks` column may hold.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the judgement of a spend starts.
pub enum FirstMove<B> {
    /// The parent orders every charge of an exact bound.
    Settle(B),
    /// The credit belongs to the parent, whose row was not read.
    AskParent,
    /// The block spends from its own headroom first, with what was read of the parent.
    Spend(Option<B>),
}

#[cfg(verus_keep_ghost)]
verus! {
/// A reclaim lacks the block of a listed owner that is not the asker and was not read.
pub open spec fn missing(owner: u64, listed: u64, seen: bool) -> bool { listed != owner && !seen }

/// The entry may follow `last`: owners ascend, and a listed block holds something.
pub open spec fn follows(last: Option<u64>, owner: u64, granted: u64) -> bool {
    granted > 0 && match last { Some(last) => last < owner, None => true }
}

pub open spec fn column_len(owners: int) -> int { 1 + owners * 16 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches FirstMove::Settle(parent) ==> exact && bound == Some(parent),
        out is AskParent <==> (bound is None && credits_parent),
        out matches FirstMove::Spend(parent) ==> parent == bound && !(exact && bound is Some),
))]
pub fn first_move<B>(bound: Option<B>, exact: bool, credits_parent: bool) -> FirstMove<B> {
    match bound {
        Some(parent) => if exact { FirstMove::Settle(parent) } else { FirstMove::Spend(Some(parent)) },
        None => if credits_parent { FirstMove::AskParent } else { FirstMove::Spend(None) },
    }
}

/// The headroom of one more block. None where the sum leaves its range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(sum) ==> sum == held + headroom,
        out is None <==> held + headroom > u64::MAX,
))]
pub(super) fn summed(held: u64, headroom: u64) -> Option<u64> {
    if headroom > u64::MAX - held { None } else { Some(held + headroom) }
}

/// What a reclaim folded back in all, held at the highest number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if back + folded > u64::MAX { u64::MAX as int } else { back + folded },
))]
pub(super) fn reclaimed(back: u64, folded: u64) -> u64 {
    if folded > u64::MAX - back { u64::MAX } else { back + folded }
}

/// A reclaim folds every block but the asker's own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> missing(owner, listed, false)))]
pub(super) fn folds_back(owner: u64, listed: u64) -> bool {
    listed != owner
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> missing(owner, listed, seen)))]
pub(super) fn is_missing(owner: u64, listed: u64, seen: bool) -> bool {
    folds_back(owner, listed) && !seen
}

/// The bytes of the `blocks` column of `owners` owners: its version, then two numbers for each.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if column_len(owners as int) <= usize::MAX { column_len(owners as int) } else { usize::MAX as int },
))]
pub(super) fn column_bytes(owners: usize) -> usize {
    if owners <= (usize::MAX - 1) / 16 { 1 + owners * 16 } else { usize::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> follows(last, owner, granted)))]
pub(super) fn lists_next(last: Option<u64>, owner: u64, granted: u64) -> bool {
    granted > 0 && match last { Some(last) => last < owner, None => true }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn sums_and_column_lengths_are_those_of_the_machine_operators() {
        for one in [0, 1, u64::MAX - 1, u64::MAX] {
            for other in [0, 1, u64::MAX] {
                assert_eq!(summed(one, other), one.checked_add(other));
                assert_eq!(reclaimed(one, other), one.saturating_add(other));
            }
        }
        for owners in [0, 1, 1000, usize::MAX / 16, usize::MAX] {
            assert_eq!(column_bytes(owners), owners.checked_mul(16).and_then(|bytes| bytes.checked_add(1)).unwrap_or(usize::MAX));
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> version == Ok(expected),
))]
pub(super) fn block_version<E>(version: Result<u8, E>, expected: u8) -> Option<()> {
    match version {
        Ok(found) if found == expected => Some(()),
        Ok(_) | Err(_) => None,
    }
}
