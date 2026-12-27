//! Only an absent lane header selects the default.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: data_call_step = RTDB.Read.DataAdmission.laneHeader
pub(super) open spec fn lane_admitted(unknown: bool, repeated: bool) -> bool {
    !unknown && !repeated
}
}

/// The outer option records presence even when the value cannot be decoded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some <==> lane_admitted(first == Some(None), repeated)),
    out == if repeated { None } else {
        match first { None => Some(interactive), Some(parsed) => parsed }
    },
))]
pub(super) fn lane_named<T>(first: Option<Option<T>>, repeated: bool, interactive: T) -> Option<T> {
    if repeated {
        return None;
    }
    match first {
        None => Some(interactive),
        Some(parsed) => parsed,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_absence_uses_the_default() {
        assert_eq!(lane_named(None, false, 1), Some(1));
        assert_eq!(lane_named(Some(Some(2)), false, 1), Some(2));
        assert_eq!(lane_named(Some(None), false, 1), None);
        assert_eq!(lane_named(Some(Some(2)), true, 1), None);
        assert_eq!(lane_named(Some(None), true, 1), None);
    }
}
