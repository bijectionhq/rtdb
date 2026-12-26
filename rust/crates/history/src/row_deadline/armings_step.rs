//! Which removal of a row or table counts among several, and what a floor leaves of a row's armings.
//!
//! `verification/verus/w28_c18_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `one` was committed after `other`, each named by its time and then its version. It is the order of
/// `removal::after`, by which an arm is compared with the marker that these steps choose.
pub(crate) open spec fn later(one: (i64, Option<i64>), other: (i64, Option<i64>)) -> bool {
    one.0 > other.0 || (one.0 == other.0 && match (one.1, other.1) {
        (Some(a), Some(b)) => a > b,
        (Some(_), None) => true,
        (None, _) => false,
    })
}

pub(crate) open spec fn newest_of(held: Option<(i64, Option<i64>)>, at: (i64, Option<i64>)) -> (i64, Option<i64>) {
    match held {
        Some(held) => if later(at, held) { at } else { held },
        None => at,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> later(one, other)))]
pub(crate) fn is_later(one: (i64, Option<i64>), other: (i64, Option<i64>)) -> bool {
    one.0 > other.0 || (one.0 == other.0 && match (one.1, other.1) {
        (Some(a), Some(b)) => a > b,
        (Some(_), None) => true,
        (None, _) => false,
    })
}

/// The newest removal seen, once the one at `at` is seen as well.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == newest_of(held, at),
    !later(at, out),
    held matches Some(held) ==> !later(held, out),
))]
pub(crate) fn newest(held: Option<(i64, Option<i64>)>, at: (i64, Option<i64>)) -> (i64, Option<i64>) {
    match held {
        Some(held) => if is_later(at, held) { at } else { held },
        None => at,
    }
}

/// The place of a version on its line. An entry without a version, or below the line, stands at its start.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == match version {
    Some(version) => if version >= 0 { version as int } else { 0 },
    None => 0,
}))]
pub(crate) fn place(version: Option<i64>) -> u64 {
    match version {
        Some(version) => if version >= 0 { version as u64 } else { 0 },
        None => 0,
    }
}

/// Whether a row of which `slots` are left still stands among the armings.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> slots != 0))]
pub(crate) fn keeps_row(slots: usize) -> bool {
    slots > 0
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_newest_removal_is_the_largest_in_time_and_version() {
        let writes = [(1, None), (1, Some(-1)), (1, Some(4)), (2, None), (2, Some(0))];
        for held in writes {
            assert_eq!(newest(None, held), held);
            for at in writes { assert_eq!(newest(Some(held), at), held.max(at)); }
        }
    }

    #[test]
    fn only_a_version_on_the_line_has_a_place_past_its_start() {
        assert_eq!([None, Some(-1), Some(0), Some(7), Some(i64::MAX)].map(place), [0, 0, 0, 7, i64::MAX as u64]);
    }
}
