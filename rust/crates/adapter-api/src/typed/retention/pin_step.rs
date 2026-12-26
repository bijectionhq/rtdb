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

/// Budget and live counts saturate independently, even during handover.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == class,
        out.1 as int == if budget <= u32::MAX { budget as int } else { u32::MAX as int },
        out.2 as int == if live <= u32::MAX { live as int } else { u32::MAX as int },
))]
pub(crate) fn write_class(class: i32, budget: usize, live: usize) -> (i32, u32, u32) {
    (class, count(budget), count(live))
}

/// Match all three class tags before distributing their counts to limits and occupancy.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (read.0, durable.0, system.0) == expected,
        out is Some ==> out == Some((
            (read.1 as usize, durable.1 as usize, system.1 as usize),
            (read.2 as usize, durable.2 as usize, system.2 as usize),
        )),
))]
pub(crate) fn read_classes(
    read: (i32, u32, u32),
    durable: (i32, u32, u32),
    system: (i32, u32, u32),
    expected: (i32, i32, i32),
) -> Option<((usize, usize, usize), (usize, usize, usize))> {
    if !ordered((read.0, durable.0, system.0), expected) {
        return None;
    }
    Some((
        (size(read.1), size(durable.1), size(system.1)),
        (size(read.2), size(durable.2), size(system.2)),
    ))
}
