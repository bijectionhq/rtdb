//! What the counts, the offsets and the scales of an Arrow array say.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// How many of `rows` rows are marked where each of them has `value`.
pub(super) open spec fn marks(value: bool, rows: int) -> int { if value { rows } else { 0 } }

}

/// Whether each row has `value`, where `marked` of the rows are marked.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> marked == marks(value, rows as int)))]
pub(super) fn is_settled(marked: usize, rows: usize, value: bool) -> bool {
    if value { marked == rows } else { marked == 0 }
}

/// Where the members of a list start and end. An absent list holds none, whatever its offsets say.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 <= start && start <= end,
    ensures
        out.1 - out.0 == if present { end - start } else { 0 },
        present ==> out.0 == start,
))]
pub(super) fn member_span(present: bool, start: i32, end: i32) -> (usize, usize) {
    if present { (start as usize, end as usize) } else { (0, 0) }
}

/// The scale of a declared decimal as Arrow has it. No decimal has more than 38 digits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires scale <= 38,
    ensures out == scale,
))]
pub(super) fn arrow_scale(scale: u8) -> i8 {
    scale as i8
}
