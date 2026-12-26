//! Which exact box a spatial operand keeps, and which form an operand of the wire takes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The form of an operand, told by the fields that it carries.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum OperandShape { Absent, Position, Box, Circle, Geometry }

#[cfg(verus_keep_ghost)]
verus! {
/// Null comes first, then a point, then a west bound, then a radius. All else is read as a geometry.
pub(crate) open spec fn shape_of(null: bool, point: bool, west: bool, radius: bool) -> OperandShape {
    if null { OperandShape::Absent }
    else if point { OperandShape::Position }
    else if west { OperandShape::Box }
    else if radius { OperandShape::Circle }
    else { OperandShape::Geometry }
}

pub(crate) open spec fn keeps_box(always: bool, pair: bool, converse: bool) -> bool {
    always || (pair && converse)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == shape_of(null, point, west, radius),
))]
pub(crate) fn operand_shape(null: bool, point: bool, west: bool, radius: bool) -> OperandShape {
    match (null, point, west, radius) {
        (true, _, _, _) => OperandShape::Absent,
        (false, true, _, _) => OperandShape::Position,
        (false, false, true, _) => OperandShape::Box,
        (false, false, false, true) => OperandShape::Circle,
        (false, false, false, false) => OperandShape::Geometry,
    }
}

/// Whether both operands name a box. An operation of one operand has no pair.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (first && second == Some(true)),
))]
pub(crate) fn box_pair(first: bool, second: Option<bool>) -> bool {
    match second {
        Some(second) => first && second,
        None => false,
    }
}

/// Whether an operand keeps its parallels: on every box of some operations, and on the converse path only beside another box.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (keeps_box(always, pair, converse)),
))]
pub(crate) fn exact_box(always: bool, pair: bool, converse: bool) -> bool {
    (converse && pair) || always
}

/// Disjoint answers the opposite of a meeting.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (if disjoint { !meets } else { meets }),
))]
pub(crate) fn meeting_answer(meets: bool, disjoint: bool) -> bool {
    meets != disjoint
}
