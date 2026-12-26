//! Admission and peak allocation for join positions and probe runs.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub enum Push { Full, Grow, Append }

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: column_charge = RTDB.Read.ColumnCharge.joinCapacity
pub open spec fn next_capacity_spec(capacity: nat, limit: nat) -> nat {
    if limit < 16 || limit < capacity + capacity { limit }
    else if capacity < 8 { 16 } else { capacity + capacity }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Full <==> len == limit,
    out is Grow <==> len != limit && len == capacity,
    out is Append <==> len != limit && len != capacity,
))]
pub fn admission(len: usize, capacity: usize, limit: usize) -> Push {
    if len == limit { Push::Full }
    else if len == capacity { Push::Grow }
    else { Push::Append }
}

/// Double the allocation, with room for at least sixteen entries unless the limit is smaller.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == next_capacity_spec(capacity as nat, limit as nat),
    out == if limit < 16 || limit < 2 * capacity { limit as int }
        else if capacity < 8 { 16int } else { 2 * capacity },
    capacity < limit ==> capacity < out <= limit,
))]
pub fn next_capacity(capacity: usize, limit: usize) -> usize {
    let doubled = match capacity.checked_add(capacity) {
        Some(n) => n,
        None => return limit,
    };
    let requested = if doubled < 16 { 16 } else { doubled };
    if requested < limit { requested } else { limit }
}

/// The new reservation includes the vector overhead. The old allocation stays
/// charged separately until the vector has moved its entries.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((held, temporary)) ==>
        held == grown * item + 256 && temporary == capacity * item,
    out is None ==> grown * item + 256 > usize::MAX || capacity * item > usize::MAX,
))]
pub fn charges(capacity: usize, grown: usize, item: usize) -> Option<(usize, usize)> {
    let payload = match grown.checked_mul(item) {
        Some(n) => n,
        None => return None,
    };
    let held = match payload.checked_add(256) {
        Some(n) => n,
        None => return None,
    };
    match capacity.checked_mul(item) {
        Some(temporary) => Some((held, temporary)),
        None => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_limit_takes_precedence_over_spare_space_and_growth() {
        assert!(matches!(admission(3, 3, 3), Push::Full));
        assert!(matches!(admission(3, 8, 3), Push::Full));
        assert!(matches!(admission(3, 3, 4), Push::Grow));
        assert!(matches!(admission(3, 8, 4), Push::Append));
        assert_eq!(next_capacity(0, 3), 3);
        assert_eq!(next_capacity(0, 32), 16);
        assert_eq!(next_capacity(8, 32), 16);
        assert_eq!(next_capacity(9, 17), 17);
        assert_eq!(next_capacity(9, 32), 18);
        assert_eq!(next_capacity(usize::MAX / 2 + 1, usize::MAX - 1), usize::MAX - 1);
        assert_eq!(next_capacity(usize::MAX - 1, usize::MAX), usize::MAX);
    }

    #[test]
    fn growth_accounts_for_both_buffers_and_checks_each_boundary() {
        assert_eq!(charges(7, 16, 8), Some((384, 56)));
        assert_eq!(charges(1, usize::MAX - 256, 1), Some((usize::MAX, 1)));
        assert_eq!(charges(1, usize::MAX - 255, 1), None);
        assert_eq!(charges(1, usize::MAX, 2), None);
        assert_eq!(charges(usize::MAX, 1, 2), None);
    }
}
