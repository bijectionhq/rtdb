//! RTDB: which numbers of a stated type name a type.
//!
//! A schema message states its types as numbers, and none of them is trusted yet. `convert::checked_schema` asks these
//! rules before it builds a type, since the conversion itself asserts on a number that it does not know.
//! `verification/verus/decoder_types` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an integer has `bits` bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (bits == 8 || bits == 16 || bits == 32 || bits == 64)))]
pub(crate) fn integer(bits: i32) -> bool {
    bits == 8 || bits == 16 || bits == 32 || bits == 64
}

/// Whether run ends are integers of `bits` bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (signed && (bits == 16 || bits == 32 || bits == 64))))]
pub(crate) fn run_ends(bits: i32, signed: bool) -> bool {
    signed && (bits == 16 || bits == 32 || bits == 64)
}

/// Whether `unit` is one of the first `units` of its kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (0 <= unit < units)))]
pub(crate) fn known(unit: i16, units: i16) -> bool {
    0 <= unit && unit < units
}

/// Whether a time of day has `bits` bits in the unit `unit`: 32 for seconds and milliseconds, 64 for the finer ones.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (bits == 32 && 0 <= unit <= 1 || bits == 64 && 2 <= unit <= 3),
))]
pub(crate) fn time_of_day(bits: i32, unit: i16) -> bool {
    if bits == 32 { unit == 0 || unit == 1 } else { bits == 64 && (unit == 2 || unit == 3) }
}

/// Whether Arrow can hold a decimal of these numbers. Its precision and its scale each lie in one byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((bits == 32 || bits == 64 || bits == 128 || bits == 256) && 0 <= precision <= 255 && -128 <= scale <= 127),
))]
pub(crate) fn decimal(bits: i32, precision: i32, scale: i32) -> bool {
    (bits == 32 || bits == 64 || bits == 128 || bits == 256) && 0 <= precision && precision <= 255 && -128 <= scale && scale <= 127
}

/// Whether the values of a column can have the fixed size `stated`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (stated >= 0)))]
pub(crate) fn fixed_size(stated: i32) -> bool {
    stated >= 0
}

/// Whether a union that states no ids can have `legs` legs. They are numbered from zero, and an id is a byte from 0 to 127.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (legs <= 128)))]
pub(crate) fn numbered_legs(legs: usize) -> bool {
    legs <= 128
}

#[cfg(verus_keep_ghost)]
verus! {

/// Each leg has one id, no two have the same, and a type id can state each of them.
pub open spec fn names_each_leg(ids: Seq<i32>, legs: int) -> bool {
    &&& ids.len() == legs
    &&& forall|at: int| 0 <= at < ids.len() ==> 0 <= #[trigger] ids[at] < 128
    &&& forall|one: int, other: int| 0 <= one < other < ids.len() ==> #[trigger] ids[one] != #[trigger] ids[other]
}

}

/// Whether `ids` name the `legs` legs of a union.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == names_each_leg(ids@, legs as int)))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(crate) fn leg_ids(ids: &[i32], legs: usize) -> bool {
    if ids.len() != legs { return false; }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= ids.len(), ids.len() == legs,
            forall|k: int| 0 <= k < at ==> 0 <= #[trigger] ids@[k] < 128,
            forall|one: int, other: int| 0 <= one < other < at ==> #[trigger] ids@[one] != #[trigger] ids@[other],
        decreases ids.len() - at,
    ))]
    while at < ids.len() {
        let id = ids[at];
        if id < 0 || id >= 128 { return false; }
        let mut before = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                before <= at, at < ids.len(), id == ids@[at as int],
                forall|k: int| 0 <= k < before ==> #[trigger] ids@[k] != id,
            decreases at - before,
        ))]
        while before < at {
            if ids[before] == id { return false; }
            before += 1;
        }
        at += 1;
    }
    true
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_number_that_names_no_type_is_refused() {
        assert!(integer(8) && integer(64) && !integer(7) && !integer(128) && !integer(-8));
        assert!(run_ends(16, true) && !run_ends(8, true) && !run_ends(32, false));
        assert!(known(0, 2) && known(1, 2) && !known(2, 2) && !known(-1, 2));
        assert!(time_of_day(32, 0) && time_of_day(64, 3) && !time_of_day(32, 2) && !time_of_day(64, 1) && !time_of_day(16, 0));
        assert!(decimal(128, 38, -128) && !decimal(128, 256, 0) && !decimal(128, 38, 128) && !decimal(16, 4, 0));
        assert!(fixed_size(0) && !fixed_size(-1) && numbered_legs(128) && !numbered_legs(129));
    }

    #[test]
    fn the_ids_of_a_union_name_each_leg_once() {
        assert!(leg_ids(&[], 0) && leg_ids(&[5, 0, 127], 3));
        assert!(!leg_ids(&[0], 2) && !leg_ids(&[0, 1], 1));
        assert!(!leg_ids(&[0, 1, 0], 3) && !leg_ids(&[128], 1) && !leg_ids(&[256], 1) && !leg_ids(&[-1], 1));
    }
}
