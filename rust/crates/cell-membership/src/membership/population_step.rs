//! What the record of a member says of it, and which version of the log a census stood under.
//!
//! `verification/verus/w25_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub(super) enum Standing {
    Current,
    Draining,
    Lapsed,
    Ended,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A statement that the member ended outweighs its lease, and a lapsed lease outweighs a drain.
pub(super) open spec fn stands(ended: bool, lapsed: bool, draining: bool) -> Standing {
    if ended { Standing::Ended } else if lapsed { Standing::Lapsed } else if draining { Standing::Draining } else { Standing::Current }
}

}

/// A lease is over at the instant that it names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> expires_at <= now))]
pub(super) fn is_lapsed(expires_at: i64, now: i64) -> bool {
    expires_at <= now
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stands(ended, expires_at <= now, draining)))]
pub(super) fn standing(ended: bool, expires_at: i64, now: i64, draining: bool) -> Standing {
    if ended {
        Standing::Ended
    } else if is_lapsed(expires_at, now) {
        Standing::Lapsed
    } else if draining {
        Standing::Draining
    } else {
        Standing::Current
    }
}

/// The version that stood both before and after a census, and 0 where the log moved or had none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    before is Some && before == after ==> out == before->0,
    before is None || before != after ==> out == 0,
))]
pub(super) fn stood_through(before: Option<u64>, after: Option<u64>) -> u64 {
    match (before, after) {
        (Some(first), Some(second)) => if first == second { first } else { 0 },
        _ => 0,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_census_names_a_version_only_where_the_log_stood_still() {
    assert_eq!((stood_through(Some(3), Some(3)), stood_through(Some(3), Some(4))), (3, 0));
    assert_eq!((stood_through(Some(3), None), stood_through(None, Some(3)), stood_through(None, None)), (0, 0, 0));
    assert_eq!(standing(true, 9, 5, true), Standing::Ended);
    assert_eq!(standing(false, 5, 5, true), Standing::Lapsed);
    assert_eq!(standing(false, 6, 5, true), Standing::Draining);
    assert_eq!(standing(false, 6, 5, false), Standing::Current);
}
