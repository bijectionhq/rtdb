//! Consistency across series references and spatial operand admission.

use crate::{kind::{Fault, Kind}, operand_w43_step as operand, values_w43_step as values};
use vstd::prelude::*;

verus! {

/// A feed occurrence and a block slot accepted for the same entry agree with one another.
proof fn shared_length(recorded: u64, feed: u64, slot: u64)
    requires values::agrees(recorded, feed), values::agrees(recorded, slot),
    ensures values::agrees(feed, slot),
{
}

/// Both spatial representations admit the test and keep their distinct kinds.
proof fn spatial_columns(point: bool)
    ensures
        operand::refusal(operand::declared(None, point)) is None,
        (operand::declared(None, point) is Point) <==> point,
        (operand::declared(None, point) is Geometry) <==> !point,
{
}

/// A failed spatial test reports the original declared kind.
proof fn non_spatial_columns(kind: Kind)
    requires !(kind is Point), !(kind is Geometry),
    ensures operand::refusal(operand::declared(Some(kind), false)) == Some(Fault::NoSpatial(kind)),
{
}

}
