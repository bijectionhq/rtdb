//! Which uncertified positions the log is asked for, and how far its retired prefix reaches into them.
//!
//! `verification/verus/w50_a01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the log is asked for the range that ends at `through`. Without `every`, only the range that ends the log is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (every || through == end)))]
pub(super) fn is_asked(every: bool, through: u64, end: u64) -> bool {
    every || through == end
}

/// Whether the records that end the log are known to open. `gone` says that the log retired some of the range through `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (opens || (through == end && !gone))))]
pub(super) fn tail_opens(opens: bool, through: u64, end: u64, gone: bool) -> bool {
    opens || (through == end && !gone)
}

/// The end of the retired prefix, if `at` lies in it. `root` is how far the durable root of the log reaches.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(last) ==> root == Some(last) && at <= last,
    out is None <==> (root is None || root->0 < at),
))]
pub(super) fn retired_prefix(root: Option<u64>, at: u64) -> Option<u64> {
    match root {
        Some(through) if at <= through => Some(through),
        _ => None,
    }
}

/// The last position of a range through `through` that a prefix through `retired` takes, and the first one left to read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 <= through,
    out.0 <= retired,
    out.0 == through || out.0 == retired,
    out.1 is None <==> through <= retired,
    out.1 matches Some(next) ==> next == retired + 1 && next <= through,
))]
pub(super) fn past_retired(through: u64, retired: u64) -> (u64, Option<u64>) {
    if retired < through { (retired, Some(retired + 1)) } else { (through, None) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_range_that_ends_the_log_is_always_asked() {
        assert!(is_asked(true, 3, 9));
        assert!(is_asked(false, 9, 9));
        assert!(!is_asked(false, 3, 9));
    }

    #[test]
    fn a_tail_opens_only_where_nothing_of_it_is_gone() {
        assert!(tail_opens(false, 9, 9, false));
        assert!(!tail_opens(false, 9, 9, true));
        assert!(!tail_opens(false, 3, 9, false));
        assert!(tail_opens(true, 3, 9, true));
    }

    #[test]
    fn a_position_above_the_root_is_not_retired() {
        assert_eq!(retired_prefix(None, 1), None);
        assert_eq!(retired_prefix(Some(4), 4), Some(4));
        assert_eq!(retired_prefix(Some(4), 5), None);
    }

    #[test]
    fn the_retired_prefix_and_the_rest_meet_without_a_gap() {
        assert_eq!(past_retired(9, 4), (4, Some(5)));
        assert_eq!(past_retired(9, 9), (9, None));
        assert_eq!(past_retired(9, u64::MAX), (9, None));
        assert_eq!(past_retired(u64::MAX, u64::MAX), (u64::MAX, None));
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match last {
        Some((first, through)) => if through == end { Some(first) } else { None },
        None => None,
    }),
))]
pub(super) fn tail_start(last: Option<(u64, u64)>, end: u64) -> Option<u64> {
    match last {
        Some((first, through)) if through == end => Some(first),
        Some(_) | None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match frame {
        Some((at, version)) => if at == next { Some(version) } else { None },
        None => None,
    }),
))]
pub(super) fn expected_version(frame: Option<(u64, u64)>, next: u64) -> Option<u64> {
    match frame {
        Some((at, version)) if at == next => Some(version),
        Some(_) | None => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn gaps_cannot_certify_the_tail_or_supply_a_version() {
    assert_eq!(tail_start(Some((3, 5)), 6), None);
    assert_eq!(tail_start(Some((3, 6)), 6), Some(3));
    assert_eq!(expected_version(Some((4, 9)), 3), None);
    assert_eq!(expected_version(Some((3, 9)), 3), Some(9));
}
