//! Whether the history floor has passed the time of a read.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a read at the system time `at` asks for versions that the files may no longer hold: they hold every version from
/// `floor` on. The least time is the floor of a history that lost nothing. A read whose data has no time cannot show that it
/// lies above any other floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    at matches Some(at) ==> out == (at < floor),
    at is None ==> out == (floor != i64::MIN),
))]
pub(super) fn has_passed(floor: i64, at: Option<i64>) -> bool {
    match at {
        Some(at) => at < floor,
        None => floor != i64::MIN,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_read_without_a_time_is_admitted_only_over_a_whole_history() {
        assert!(has_passed(5, Some(4)) && !has_passed(5, Some(5)) && !has_passed(5, Some(6)));
        assert!(!has_passed(i64::MIN, None) && !has_passed(i64::MIN, Some(i64::MIN)));
        assert!(has_passed(i64::MIN + 1, None));
    }
}
