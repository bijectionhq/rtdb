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

/// Only a complete class table has a read, durable and system row, in that order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> rows@.len() == 3,
        out matches Some(triple) ==> (
            *triple.0 == rows@[0] && *triple.1 == rows@[1] && *triple.2 == rows@[2]
        ),
))]
#[allow(clippy::indexing_slicing, reason = "The exact row count bounds all three indices.")]
pub(crate) fn class_rows<T>(rows: &[T]) -> Option<(&T, &T, &T)> {
    if rows.len() != 3 {
        return None;
    }
    Some((&rows[0], &rows[1], &rows[2]))
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum HoldingProblem {
    MissingCount,
    EmptyHolding,
    MissingTime,
    MissingExpiry,
}

pub(crate) type HoldingFields = (Option<u32>, Option<i64>, Option<i64>);

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == Some(if pins <= u32::MAX { pins as u32 } else { u32::MAX }),
        out.1 == Some(time),
        out.2 == Some(expiry),
))]
pub(crate) fn write_holding(pins: usize, time: i64, expiry: i64) -> HoldingFields {
    (Some(count(pins)), Some(time), Some(expiry))
}

/// Check the holding before its timestamps. An explicit zero instant is still present.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Err(HoldingProblem::MissingCount) <==> fields.0 is None,
        out == Err(HoldingProblem::EmptyHolding) <==>
            (fields.0 is Some && (length == 0 || fields.0 == Some(0u32))),
        out == Err(HoldingProblem::MissingTime) <==>
            (fields.0 is Some && fields.0 != Some(0u32) && length > 0 && fields.1 is None),
        out == Err(HoldingProblem::MissingExpiry) <==>
            (fields.0 is Some && fields.0 != Some(0u32) && length > 0 && fields.1 is Some && fields.2 is None),
        out is Ok <==> (
            length > 0 && fields.0 is Some && fields.0 != Some(0u32) && fields.1 is Some && fields.2 is Some
        ),
        out matches Ok(values) ==> (
            fields.0 == Some(values.0 as u32) && values.0 <= u32::MAX
            && fields.1 == Some(values.1) && fields.2 == Some(values.2)
        ),
))]
pub(crate) fn read_holding(length: usize, fields: HoldingFields) -> Result<(usize, i64, i64), HoldingProblem> {
    let Some(wire) = fields.0 else { return Err(HoldingProblem::MissingCount); };
    let pins = size(wire);
    if !holding(length, pins) { return Err(HoldingProblem::EmptyHolding); }
    let Some(time) = fields.1 else { return Err(HoldingProblem::MissingTime); };
    let Some(expiry) = fields.2 else { return Err(HoldingProblem::MissingExpiry); };
    Ok((pins, time, expiry))
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum SettlementProblem {
    Receipt,
    Fence,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Err(SettlementProblem::Receipt) <==> receipt is None,
        out == Err(SettlementProblem::Fence) <==> (receipt is Some && fence is None),
        out is Ok <==> (receipt is Some && fence is Some),
        out matches Ok(value) ==> (receipt == Some(value.0) && fence == Some(value.1)),
))]
pub(crate) fn settlement<R>(receipt: Option<R>, fence: Option<i64>) -> Result<(R, i64), SettlementProblem> {
    match (receipt, fence) {
        (None, _) => Err(SettlementProblem::Receipt),
        (Some(_), None) => Err(SettlementProblem::Fence),
        (Some(on), Some(at)) => Ok((on, at)),
    }
}
