//! What a pin concludes from the hold that it answers for and from the bounds that its caller gives.
//!
//! `verification/verus/w33_c03_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The cursor of a hold and the time that its admission is judged by. A feed brings both, and a pin at a time has no cursor.
pub open spec fn asked(feed: Option<(u64, i64)>, expires: i64) -> (Option<u64>, i64) {
    match feed {
        Some((cursor, until)) => (Some(cursor), until),
        None => (None, expires),
    }
}

}

/// Whether an acknowledgement answers for the pin that a name holds: the same enrollment, of a cursor, and not lapsed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> at == Some(enrollment) && cursor && holds))]
pub(crate) fn is_enrolled(at: Option<u64>, enrollment: u64, cursor: bool, holds: bool) -> bool {
    match at {
        Some(at) => at == enrollment && cursor && holds,
        None => false,
    }
}

/// Whether a cursor names a commit, which has a time. The cursor before the first commit has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> cursor != 0))]
pub(crate) fn names_commit(cursor: u64) -> bool {
    cursor > 0
}

/// A renewal may keep a later expiry than its feed asks for, so its admission is judged by what was asked.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == asked(feed, expires)))]
pub(crate) fn bounds_asked(feed: Option<(u64, i64)>, expires: i64) -> (Option<u64>, i64) {
    match feed {
        Some((cursor, until)) => (Some(cursor), until),
        None => (None, expires),
    }
}

/// Only an acknowledgement beyond the head gets the cut-past-head refusal before checking for an existing grant.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (acknowledging && newest < cursor)))]
pub(super) fn acknowledgement_past_head_step(acknowledging: bool, cursor: u64, newest: u64) -> bool {
    acknowledging && cursor > newest
}

/// Opening history for a new grant requires a retained position, including both endpoints.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (floor <= cursor && cursor <= newest)))]
pub(super) fn retained_cursor_step(cursor: u64, floor: u64, newest: u64) -> bool {
    !(cursor < floor || cursor > newest)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{acknowledgement_past_head_step, retained_cursor_step};

    #[test]
    fn only_acknowledgements_get_an_early_past_head_refusal() {
        assert!(!acknowledgement_past_head_step(false, 8, 7));
        assert!(!acknowledgement_past_head_step(true, 7, 7));
        assert!(acknowledgement_past_head_step(true, 8, 7));
    }

    #[test]
    fn retained_cursors_include_the_floor_and_head() {
        assert!(retained_cursor_step(0, 0, 0));
        assert!(!retained_cursor_step(2, 3, 5));
        assert!(retained_cursor_step(3, 3, 5));
        assert!(retained_cursor_step(5, 3, 5));
        assert!(!retained_cursor_step(6, 3, 5));
        assert!(!retained_cursor_step(4, 5, 3));
    }
}
