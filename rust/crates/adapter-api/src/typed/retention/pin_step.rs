//! The count and dates of a holding that clamps an administrative floor advance.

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
