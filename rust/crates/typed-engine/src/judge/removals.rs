//! Commit-time expiry admission and sweep bounds.

#![allow(unexpected_cfgs)]

#[path = "removals_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod removals_step;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// When the row expired, where it did by `now`. A row that is live or never expires has no count to fold.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(deadline) => expires == Some(deadline) && deadline <= now,
    None => expires matches Some(end) ==> now < end,
}))]
pub(super) fn expired_at(expires: Option<i64>, now: i64) -> Option<i64> {
    match expires {
        Some(end) => if end <= now { Some(end) } else { None },
        None => None,
    }
}

/// Whether every entry of a sweep is due at the time of its commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (forall|i: int| 0 <= i < deadlines@.len() ==> #[trigger] deadlines@[i] <= now),
))]
pub(super) fn all_due(deadlines: &[i64], now: i64) -> bool {
    if let Some(answer) = removals_step::short_sweep(deadlines, now) { return answer; }
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= deadlines@.len(),
            forall|i: int| 0 <= i < next ==> #[trigger] deadlines@[i] <= now,
        decreases deadlines@.len() - next,
    ))]
    while removals_step::pending(next, deadlines.len()) {
        if deadlines[next] > now { return false; }
        next = removals_step::advance(next, deadlines.len());
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_expiry_is_due_from_its_instant_on() {
        assert_eq!((expired_at(Some(5), 5), expired_at(Some(6), 5), expired_at(None, 5)), (Some(5), None, None));
        assert!(all_due(&[5], 5) && !all_due(&[6], 5));
        assert!(all_due(&[4, 5], 5) && all_due(&[], 5) && !all_due(&[5, 6], 5));
    }
}
