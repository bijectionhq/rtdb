//! Which decimal parameters need a replacement in the Arrow schema, and where that replacement fits.

#![allow(unexpected_cfgs)]

use rtdb_value::decimal_storage::{decimal_storage_precision, decimal_storage_scale};
#[cfg(verus_keep_ghost)]
use {rtdb_value::decimal_storage::carried, vstd::prelude::*};

/// A replacement for the precision and one for the scale, each absent where the parameter already fits.
pub(super) type Replacements = (Option<i32>, Option<i32>);

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn replaced(before: i32, patch: Option<i32>) -> i32 {
        match patch { Some(value) => value, None => before }
    }

    pub(super) open spec fn carrier(p: i32, s: i32, width: u16, stored: (i32, i32, i32)) -> bool {
        stored.0 == carried(p as int, 0, 255) && stored.1 == carried(s as int, -128, 127) && stored.2 == width
    }
}

/// A native schema keeps wide values in annotations and uses the physical carriers in its type.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    replaced(p, out.0) == carried(p as int, 0, 255),
    replaced(s, out.1) == carried(s as int, -128, 127),
    out.0 is None <==> 0 <= p <= 255,
    out.1 is None <==> -128 <= s <= 127,
))]
pub(super) fn native(p: i32, s: i32) -> Replacements {
    let precision = decimal_storage_precision(p) as i32;
    let scale = decimal_storage_scale(s) as i32;
    (if precision == p { None } else { Some(precision) }, if scale == s { None } else { Some(scale) })
}

/// Only a matching carrier can be patched back to the full signed parameters on the wire.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> carrier(p, s, width, stored),
    out matches Some(pair) ==> replaced(stored.0, pair.0) == p && replaced(stored.1, pair.1) == s
        && (pair.0 is None <==> stored.0 == p) && (pair.1 is None <==> stored.1 == s),
))]
pub(super) fn wire(p: i32, s: i32, width: u16, stored: (i32, i32, i32)) -> Option<Replacements> {
    if stored.0 != decimal_storage_precision(p) as i32 || stored.1 != decimal_storage_scale(s) as i32 || stored.2 != width as i32 {
        return None;
    }
    Some((if stored.0 == p { None } else { Some(p) }, if stored.1 == s { None } else { Some(s) }))
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Fault { Missing, Overflow, Outside }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Ok(pos) => offset > 0 && pos == base + offset,
        Err(Fault::Missing) => offset == 0,
        Err(Fault::Overflow) => base + offset > usize::MAX,
        Err(Fault::Outside) => false,
    },
))]
pub(super) fn position(base: usize, offset: u16) -> Result<usize, Fault> {
    if offset == 0 { return Err(Fault::Missing); }
    match base.checked_add(offset as usize) {
        Some(pos) => Ok(pos),
        None => Err(Fault::Overflow),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Ok(end) => end == start + 4 && end <= len,
        Err(Fault::Overflow) => start + 4 > usize::MAX,
        Err(Fault::Outside) => len < start + 4 <= usize::MAX,
        Err(Fault::Missing) => false,
    },
))]
pub(super) fn end(start: usize, len: usize) -> Result<usize, Fault> {
    match start.checked_add(4) {
        Some(stop) if stop <= len => Ok(stop),
        Some(_) => Err(Fault::Outside),
        None => Err(Fault::Overflow),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_wide_parameters_change_and_the_carrier_must_match() {
        assert_eq!(native(255, -128), (None, None));
        assert_eq!(native(0, 127), (None, None));
        assert_eq!(native(-1, 128), (Some(1), Some(1)));
        assert_eq!(native(256, -129), (Some(1), Some(1)));
        assert_eq!(wire(i32::MAX, i32::MIN, 128, (1, 1, 128)), Some((Some(i32::MAX), Some(i32::MIN))));
        assert_eq!(wire(7, -129, 128, (7, 1, 128)), Some((None, Some(-129))));
        for mismatch in [(6, 1, 128), (7, 0, 128), (7, 1, 256)] {
            assert_eq!(wire(7, -129, 128, mismatch), None);
        }
    }

    #[test]
    fn a_patch_needs_an_explicit_slot_and_all_four_bytes() {
        assert_eq!(position(3, 0), Err(Fault::Missing));
        assert_eq!(position(3, 4), Ok(7));
        assert_eq!(position(usize::MAX, 1), Err(Fault::Overflow));
        assert_eq!(end(7, 11), Ok(11));
        assert_eq!(end(7, 10), Err(Fault::Outside));
        assert_eq!(end(usize::MAX - 3, usize::MAX), Err(Fault::Overflow));
    }
}
