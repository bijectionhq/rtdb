//! A public detail identifies one refinement and the fallback preserves the overload dimension.

use crate::error_w43_step::dimension_name;
use crate::kind::{BusyKind, Kind, Overload};
use crate::public::Detail;
use vstd::prelude::*;

verus! {

proof fn overload_keeps_its_wire_name(dimension: Overload)
    ensures
        match leaf_name(&Kind::Busy(BusyKind::Overloaded(dimension))) {
            WireName::Overload(selected) => dimension_name(selected)@ == dimension_name(dimension)@,
            WireName::Fixed(_) | WireName::RowPageUnbounded | WireName::Route(_) => false,
        },
{
}

proof fn one_detail_identifies_one_refinement(actual: Option<Detail>, expected: Detail)
    requires identifies(actual, expected),
    ensures forall|other: Detail| #[trigger] identifies(actual, other) <==> other == expected,
{
}

}
