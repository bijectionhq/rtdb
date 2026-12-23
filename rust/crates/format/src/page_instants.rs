//! Whether the time bounds of a page enclose the times of its rows.
//!
//! A read passes over a page whose bounds exclude what it looks for, so a time outside its bounds is a row that vanishes.
//! The summary of a page stores the bounds as floating-point seconds, and a reader widens them again. Nothing here speaks of
//! floating point. The writer reads its bounds as a reader does and asks [`enclosed`] for the times of the page, and a page
//! that fails is not written. The Verus area `page_instants` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `time` lies within the bounds that are known.
pub open spec fn within(least: Option<Timestamp>, most: Option<Timestamp>, time: i64) -> bool {
    &&& match least { Some(least) => least.0 <= time, None => true }
    &&& match most { Some(most) => time <= most.0, None => true }
}

}

/// The least and the greatest of `times`, or none where there is no time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        None => times@.len() == 0,
        Some((least, most)) => {
            &&& forall|i: int| 0 <= i < times@.len() ==> least <= #[trigger] times@[i] <= most
            &&& exists|i: int| 0 <= i < times@.len() && #[trigger] times@[i] == least
            &&& exists|i: int| 0 <= i < times@.len() && #[trigger] times@[i] == most
        }
    },
))]
pub(crate) fn extremes(times: &[i64]) -> Option<(i64, i64)> {
    if times.is_empty() { return None; }
    let mut least = times[0];
    let mut most = times[0];
    let mut next = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= next <= times@.len(),
            forall|i: int| 0 <= i < next ==> least <= #[trigger] times@[i] <= most,
            exists|i: int| 0 <= i < next && #[trigger] times@[i] == least,
            exists|i: int| 0 <= i < next && #[trigger] times@[i] == most,
        decreases times@.len() - next,
    ))]
    while next < times.len() {
        let time = times[next];
        if time < least { least = time; }
        if most < time { most = time; }
        next += 1;
    }
    Some((least, most))
}

/// Whether every one of `times` lies within the bounds that are known.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == forall|i: int| 0 <= i < times@.len() ==> within(least, most, #[trigger] times@[i]),
))]
pub(crate) fn enclosed(least: Option<Timestamp>, most: Option<Timestamp>, times: &[i64]) -> bool {
    let Some((first, last)) = extremes(times) else { return true; };
    let above = match least { Some(least) => least.0 <= first, None => true };
    let below = match most { Some(most) => last <= most.0, None => true };
    above && below
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounds_enclose_a_page_only_where_they_hold_its_extremes() {
        let times = [3, -7, i64::MAX, 0];
        assert_eq!(extremes(&times), Some((-7, i64::MAX)));
        assert_eq!(extremes(&[]), None);
        let bound = |time| Some(Timestamp(time));
        assert!(enclosed(bound(-7), bound(i64::MAX), &times));
        assert!(enclosed(None, None, &times));
        assert!(enclosed(bound(1), bound(0), &[]));
        assert!(!enclosed(bound(-6), None, &times));
        assert!(!enclosed(None, bound(i64::MAX - 1), &times));
    }
}
