//! Wire counts and the structural checks on a pin register.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if n <= u32::MAX { n as int } else { u32::MAX as int },
))]
pub(crate) fn count(n: usize) -> u32 {
    if n <= u32::MAX as usize { n as u32 } else { u32::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == n as int,
))]
pub(crate) fn size(n: u32) -> usize {
    n as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length > 0),
))]
pub(crate) fn named(length: usize) -> bool {
    length != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length > 0 && pins > 0),
))]
pub(crate) fn holding(length: usize, pins: usize) -> bool {
    named(length) && pins != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (classes == expected),
))]
pub(crate) fn ordered(classes: (i32, i32, i32), expected: (i32, i32, i32)) -> bool {
    classes.0 == expected.0 && classes.1 == expected.1 && classes.2 == expected.2
}
