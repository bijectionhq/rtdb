//! Which enrollments a frame or a mask reaches, and whether it tells them anything.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One keyed observation at a place. A missing coordinate on an erase reaches every lane.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: keyed_wake
pub(super) enum Wake {
    One(u32),
    Every,
}

#[cfg(verus_keep_ghost)]
verus! {

/// An enrollment observes its own version and each later one.
// lean-link: keyed_wake = RTDB.Writer.KeyedWake.enrolled
pub open spec fn enrolled(enrolled_at: u64, at: u64) -> bool { enrolled_at <= at }

// lean-link: keyed_wake = RTDB.Writer.KeyedWake.addressed
pub(super) open spec fn addressed(hash: Option<u32>, erase: bool) -> Option<Wake> {
    match hash {
        Some(h) => Some(Wake::One(h)),
        None => if erase { Some(Wake::Every) } else { None },
    }
}

/// Absence of the set means all lanes. Otherwise return the set and the coordinate to add.
// lean-link: keyed_wake = RTDB.Writer.KeyedWake.combined
pub(super) open spec fn combined<H>(held: Option<H>, wake: Wake) -> Option<(H, u32)> {
    match wake {
        Wake::Every => None,
        Wake::One(h) => match held {
            None => None,
            Some(set) => Some((set, h)),
        },
    }
}

pub open spec fn reported<T>(empty: bool, value: T) -> Option<T> { if empty { None } else { Some(value) } }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> enrolled(enrolled_at, at)))]
pub(super) fn is_enrolled(enrolled_at: u64, at: u64) -> bool {
    enrolled_at <= at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == addressed(hash, erase)))]
pub(super) fn wake_for(hash: Option<u32>, erase: bool) -> Option<Wake> {
    match hash {
        Some(h) => Some(Wake::One(h)),
        None if erase => Some(Wake::Every),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == combined(held, wake)))]
pub(super) fn combine<H>(held: Option<H>, wake: Wake) -> Option<(H, u32)> {
    match (held, wake) {
        (Some(set), Wake::One(h)) => Some((set, h)),
        (None, Wake::One(_)) | (_, Wake::Every) => None,
    }
}

/// Whether an interest takes a place. `admitted` is the answer of its selector, and an interest without one takes them all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> admitted != Some(false)))]
pub(super) fn takes_place(admitted: Option<bool>) -> bool {
    match admitted { Some(admits) => admits, None => true }
}

/// Whether a mask takes nothing from this database: no row, no series, and no table that lost something without a name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (no_rows && no_series && no_unnamed)))]
pub(super) fn takes_nothing(no_rows: bool, no_series: bool, no_unnamed: bool) -> bool {
    no_rows && no_series && no_unnamed
}

/// The observations, where there are any.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reported(empty, value)))]
pub(super) fn observed<T>(empty: bool, value: T) -> Option<T> {
    if empty { None } else { Some(value) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unaddressed_erase_wakes_every_lane_in_either_order() {
        let all = wake_for(None, true).unwrap();
        assert_eq!(wake_for(None, false), None);
        for hash in [0, u32::MAX] {
            let one = wake_for(Some(hash), false).unwrap();
            assert_eq!(wake_for(Some(hash), true), Some(one));
            assert_eq!(combine(Some(7), one), Some((7, hash)));
            assert_eq!(combine(Some(7), all), None);
            assert_eq!(combine::<u8>(None, one), None);
        }
    }
}
