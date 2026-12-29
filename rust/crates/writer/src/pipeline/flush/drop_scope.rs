//! Whether a pass over the log has anything to give up.
//!
//! `verification/verus/drop_scope` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a pass has anything to do: the log can be given up through `end`, above what the row says, or an earlier pass left
/// something (`owed`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (owed || (end matches Some(end) && end > given_up))))]
pub(super) fn owes_retirement(owed: bool, end: Option<u64>, given_up: u64) -> bool {
    owed || match end { Some(end) => end > given_up, None => false }
}

#[cfg(test)]
mod tests {
    use super::owes_retirement;

    #[test]
    fn a_pass_runs_for_a_new_end_or_for_what_an_earlier_one_left() {
        assert!(!owes_retirement(false, None, 7));
        assert!(!owes_retirement(false, Some(7), 7));
        assert!(owes_retirement(false, Some(8), 7));
        assert!(owes_retirement(true, None, 7));
    }
}
