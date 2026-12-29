//! Composition laws for zone spellings and the units of a receipt.

use crate::{receipts_w35_step, zone_w35_step};
use vstd::prelude::*;

verus! {

/// An hour that got its zero gets no second one.
proof fn a_padded_hour_is_whole(length: int)
    requires zone_w35_step::short(length),
    ensures !zone_w35_step::short(length + 1),
{
}

/// Only an id of several units without a sign is looked up as a region.
proof fn a_region_has_several_units_and_no_sign(several: bool, signed: bool)
    ensures !zone_w35_step::offset_named(several, signed) <==> several && !signed,
{
}

/// A sign makes any id an offset, however long it is.
proof fn a_signed_id_is_an_offset(one: bool, other: bool)
    ensures zone_w35_step::offset_named(one, true) == zone_w35_step::offset_named(other, true),
{
}

/// A unit of a written row stays on the receipt exactly when the record does not close it, and a unit of a receipt row never
/// comes on it.
proof fn a_receipt_holds_the_open_units_of_its_rows(of_receipts: bool, closed: bool)
    ensures
        receipts_w35_step::attached(of_receipts, closed) ==> !of_receipts && !closed,
        receipts_w35_step::attached(false, closed) == !closed,
{
}

}
