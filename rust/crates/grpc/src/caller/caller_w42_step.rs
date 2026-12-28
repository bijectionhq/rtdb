//! Session wire numbers are contiguous even across the two reserved grant bits.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_auth::{Right, RightSet};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn wire_number(right: Right) -> int {
    if right.place() < 7 { right.place() + 1 } else { right.place() - 1 }
}

}

/// A right available everywhere must never be reported again as birth-gated.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == everywhere,
    forall|right: Right| #[trigger] out.1.holds(right) <==> held.holds(right) && !everywhere.holds(right),
))]
pub(super) fn reported_rights(everywhere: RightSet, held: RightSet) -> (RightSet, RightSet) {
    (everywhere, held.without(everywhere))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == wire_number(right),
    1 <= out <= 9,
))]
pub(super) fn told(right: Right) -> i32 {
    match right {
        Right::Read => 1,
        Right::Write => 2,
        Right::HandoffWriter => 3,
        Right::ReadFootprint => 4,
        Right::ReadProtected => 5,
        Right::Span => 6,
        Right::RetirePool => 7,
        Right::Erase => 8,
        Right::Export => 9,
    }
}
