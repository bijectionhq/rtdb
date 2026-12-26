//! Search work for REGEXP_REPLACE, measured in byte positions including the end of each suffix.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Allow 64 MiB of work plus 128 positions per input byte, capped at the machine limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == if 67108864 + 128 * (size as int) > usize::MAX as int {
            usize::MAX as int
        } else {
            67108864 + 128 * (size as int)
        },
))]
pub(crate) fn search_budget(size: usize) -> usize {
    (64 * 1024 * 1024usize).saturating_add(size.saturating_mul(128))
}

/// Every admitted search spends at least one position, even on an empty suffix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (start <= size && (size as int - start as int) < remaining as int),
        out matches Some(left) ==> (left < remaining
            && left as int + (size as int - start as int) + 1 == remaining as int),
))]
pub(crate) fn charge_search(remaining: usize, size: usize, start: usize) -> Option<usize> {
    if start > size {
        return None;
    }
    let suffix = size - start;
    if remaining <= suffix { None } else { Some(remaining - suffix - 1) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_end_position_costs_one_even_at_the_machine_limit() {
        assert_eq!(search_budget(usize::MAX), usize::MAX);
        assert_eq!(charge_search(usize::MAX, usize::MAX, 0), None);
        assert_eq!(charge_search(usize::MAX, usize::MAX, 1), Some(0));
        assert_eq!(charge_search(1, usize::MAX, usize::MAX), Some(0));
        assert_eq!(charge_search(0, 0, 0), None);
        assert_eq!(charge_search(1, 0, 1), None);
    }
}
