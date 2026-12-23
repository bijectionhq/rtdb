//! How a batch moves the signed count of the holders of a unique tuple. The Verus area is `adapter_submit_judge`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn one(holds: bool) -> int { if holds { 1 } else { 0 } }

}

/// The holders after a key whose stored row held the tuple as `before` says holds it as `after` says. Nothing where the
/// count lacks the stored holder or has no room for the new one, so the count is no evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(next) => next as int == count as int - one(before) + one(after) && count as int >= one(before),
        None => (count as int) < one(before) || count as int - one(before) + one(after) > u64::MAX as int,
    },
))]
pub(super) fn counted(count: u64, before: bool, after: bool) -> Option<u64> {
    match (before, after) {
        (false, false) => Some(count),
        (false, true) => count.checked_add(1),
        (true, false) => count.checked_sub(1),
        (true, true) => if count == 0 { None } else { Some(count) },
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::counted;

    #[test]
    fn a_key_moves_the_count_by_what_it_held_and_holds() {
        assert_eq!(counted(1, true, false), Some(0));
        assert_eq!(counted(1, true, true), Some(1));
        assert_eq!(counted(1, false, true), Some(2));
        assert_eq!(counted(1, false, false), Some(1));
        assert_eq!((counted(0, true, true), counted(0, true, false), counted(u64::MAX, false, true)), (None, None, None));
    }
}
