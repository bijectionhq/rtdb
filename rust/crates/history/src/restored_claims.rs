//! Which claims on history outlive a restore: one rule for the pins and scoped holds of the hosted fold and for the pins of
//! the embedded store.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A pin taken from a feed or cursor position `after`, or else at `time`, claims nothing above a restore's cap.
pub open spec fn within(after: Option<u64>, time: Timestamp, position: u64, cap: Timestamp) -> bool {
    match after {
        Some(after) => after <= position,
        None => time.0 <= cap.0,
    }
}

}

/// Whether a pin outlives a restore to the batch at `position`, whose system time is `cap`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == within(after, time, position, cap)))]
pub fn pin_stays(after: Option<u64>, time: Timestamp, position: u64, cap: Timestamp) -> bool {
    match after {
        Some(after) => after <= position,
        None => time.0 <= cap.0,
    }
}

/// Whether a scoped hold outlives a restore to `position`. A `foreign` basis is a version of another line, which the restore
/// does not touch. A hold on this line outlives it as a cursor pin at its basis does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    foreign ==> out,
    !foreign ==> forall|time: Timestamp, cap: Timestamp| out == #[trigger] within(Some(basis), time, position, cap),
))]
pub fn hold_stays(foreign: bool, basis: u64, position: u64) -> bool { foreign || basis <= position }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_claim_at_the_cap_outlives_the_restore_and_one_above_it_does_not() {
        let cap = Timestamp(50);
        assert!(pin_stays(Some(5), Timestamp(90), 5, cap), "a cursor pin is judged by its position alone");
        assert!(!pin_stays(Some(6), Timestamp(10), 5, cap));
        assert!(pin_stays(None, cap, 5, cap));
        assert!(!pin_stays(None, Timestamp(51), 5, cap));
        assert!(hold_stays(false, 5, 5) && hold_stays(true, 6, 5) && !hold_stays(false, 6, 5));
    }
}
