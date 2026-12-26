//! Which second a clock reading resolves to, and which moment is the first of a day whose midnight a zone skipped.
//!
//! `verification/verus/w27_c06_steps` mounts this file inside `placed`, its caller.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::collapsible_else_if, reason = "Each sign of the offset has its own bound.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The second at which a clock with this offset shows the reading `shown`.
pub open spec fn resolved(shown: int, offset: int) -> int { shown - offset }

}

/// The second that `shown` resolves to at `offset`, unless an `i64` does not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(second) ==> second == resolved(shown as int, offset as int),
    out is None ==> !(i64::MIN <= resolved(shown as int, offset as int) <= i64::MAX),
))]
pub(super) fn resolved_second(shown: i64, offset: i32) -> Option<i64> {
    let offset = offset as i64;
    if offset >= 0 {
        if shown < i64::MIN + offset { None } else { Some(shown - offset) }
    } else {
        if shown > i64::MAX + offset { None } else { Some(shown - offset) }
    }
}

/// The first moment of a day: the change that skipped its midnight, or else the instant of the midnight.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match change { Some(change) => change, None => midnight },
))]
pub(super) fn first_moment<T: Copy>(change: Option<T>, midnight: T) -> T {
    match change {
        Some(change) => change,
        None => midnight,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_second_that_no_i64_holds_is_refused() {
    assert_eq!(resolved_second(i64::MIN, 1), None);
    assert_eq!(resolved_second(i64::MAX, -1), None);
    for (shown, offset) in [(i64::MIN, 0), (i64::MAX, 0), (i64::MIN, -1), (i64::MAX, 1), (0, i32::MIN), (0, i32::MAX)] {
        assert_eq!(resolved_second(shown, offset), shown.checked_sub(i64::from(offset)));
    }
}
