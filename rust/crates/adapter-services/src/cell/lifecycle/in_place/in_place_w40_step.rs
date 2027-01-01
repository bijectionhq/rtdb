//! Which head a restore in place goes on from, and what its refusal leaves open.
//!
//! `verification/verus/w40_c03_steps` mounts this file, and `rust/crates/adapter-server` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The position of a head, and its time where that is known.
pub(super) type Head = (u64, Option<i64>);

/// Whether the head that stopped is the one that the caller judged. A caller that names no time judged the position alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (stopped.0 == judged.0 && (judged.1 is None || stopped.1 == judged.1)),
))]
pub(super) fn is_judged(stopped: Head, judged: Head) -> bool {
    let same_time = match (judged.1, stopped.1) {
        (None, _) => true,
        (Some(asked), Some(stands)) => asked == stands,
        (Some(_), None) => false,
    };
    same_time && stopped.0 == judged.0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> one == other))]
pub(super) fn is_same(one: Head, other: Head) -> bool {
    let same_time = match (one.1, other.1) {
        (None, None) => true,
        (Some(first), Some(second)) => first == second,
        (Some(_), None) | (None, Some(_)) => false,
    };
    same_time && one.0 == other.0
}

/// The head under which the resume is ordered again. The refusal of the head that was `asked` for by that same head leads nowhere.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(next) ==> next != asked && stands == Some(next),
    out is None ==> stands is None || stands == Some(asked),
))]
pub(super) fn followed(asked: Head, stands: Option<Head>) -> Option<Head> {
    match stands {
        Some(next) => if is_same(next, asked) { None } else { Some(next) },
        None => None,
    }
}

/// Whether a refused restore can be told as settled. If the suspension stood until it was `resumed`, no attempt restored under it
/// and none can any more. A fork that was to keep the undone head can be born already.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (resumed && !keeps)))]
pub(super) fn is_settled(resumed: bool, keeps: bool) -> bool {
    resumed && !keeps
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match expected { None => true, Some(h) => stopped.0 == h.0 && (h.1 is None || stopped.1 == h.1) },
))]
pub(crate) fn restore_matches(stopped: Head, expected: Option<Head>) -> bool {
    match expected { None => true, Some(h) => is_judged(stopped, h) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> database && key,
))]
pub(crate) fn suspension_bound(database: bool, key: bool) -> bool {
    database && key
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match prefix { Some(value) => value, None => empty },
))]
pub(crate) fn retry_prefix<T>(prefix: Option<T>, empty: T) -> T {
    match prefix { Some(value) => value, None => empty }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn restore_binds_the_suspension_and_optional_time() {
    assert!(restore_matches((8, Some(12)), None));
    assert!(restore_matches((8, Some(12)), Some((8, None))));
    assert!(!restore_matches((8, Some(12)), Some((8, Some(13)))));
    assert!(!suspension_bound(true, false));
    assert!(!suspension_bound(false, true));
    assert_eq!(retry_prefix(Some(7), 0), 7);
}
