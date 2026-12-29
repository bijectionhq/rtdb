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

/// The root must consume the entire last packet.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> through == last))]
pub(super) fn ends_packet(last: u64, through: u64) -> bool { last == through }

/// The limit is inclusive and must be sampled after the suspended read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(limit < through)))]
pub(super) fn within_limit(through: u64, limit: u64) -> bool { through <= limit }

/// No retirement row or read limit is needed before the first record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if through > 0 { Some(through) } else { None },
))]
pub(super) fn parked_end(through: u64) -> Option<u64> {
    if through == 0 { None } else { Some(through) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (retained || unknown || unavailable)))]
pub(super) fn defer_parked(retained: bool, unknown: bool, unavailable: bool) -> bool {
    retained || unknown || unavailable
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retirement_needs_a_whole_packet_and_respects_the_released_limit() {
        assert!(!ends_packet(9, 8));
        assert!(ends_packet(9, 9));
        assert_eq!(parked_end(0), None);
        assert_eq!(parked_end(9), Some(9));
        assert!(within_limit(9, 9));
        assert!(!within_limit(9, 8));
    }

    #[test]
    fn a_pass_runs_for_a_new_end_or_for_what_an_earlier_one_left() {
        assert!(!owes_retirement(false, None, 7));
        assert!(!owes_retirement(false, Some(7), 7));
        assert!(owes_retirement(false, Some(8), 7));
        assert!(owes_retirement(true, None, 7));
    }
}
