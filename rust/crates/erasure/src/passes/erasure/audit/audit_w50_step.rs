#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn read_sketch_spec(may_puncture: bool, seen: bool) -> bool {
    if seen { false } else { may_puncture }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> read_sketch_spec(may_puncture, seen)))]
pub(super) fn read_sketch(may_puncture: bool, seen: bool) -> bool {
    may_puncture && !seen
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (units > 0 && sections),
))]
pub(super) fn check_emptied(units: usize, sections: bool) -> bool {
    sections && units != 0
}

/// A metadata-only patch continues to name its predecessor's data.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match next { Some(_) => next, None => prior }),
))]
pub(super) fn successor_data<T>(next: Option<T>, prior: Option<T>) -> Option<T> {
    match next {
        Some(data) => Some(data),
        None => prior,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn metadata_only_successors_keep_the_prior_file() {
    assert_eq!(successor_data(None, Some(1)), Some(1));
    assert_eq!(successor_data(Some(2), Some(1)), Some(2));
    assert!(!check_emptied(0, true));
    assert!(!check_emptied(1, false));
    assert!(check_emptied(1, true));
}
