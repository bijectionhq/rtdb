//! Byte charges of typed wire payloads.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The payloads of fixed width.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const BOOL: usize = 1;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const WORD: usize = 8;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const POINT: usize = 16;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const DECIMAL: usize = 17;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn capped(sum: int) -> usize { if sum <= usize::MAX { sum as usize } else { usize::MAX } }
}

/// `sum` and one more part.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == capped(sum + part),
    forall|whole: int| whole >= 0 && sum == #[trigger] capped(whole) ==> out == capped(whole + part),
))]
pub fn plus(sum: usize, part: usize) -> usize {
    match sum.checked_add(part) {
        Some(sum) => sum,
        None => usize::MAX,
    }
}

/// `sum` and a column that is no null, with its name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(sum + name + value)))]
pub fn named(sum: usize, name: usize, value: usize) -> usize { plus(plus(sum, name), value) }

/// A vector of `dims` floats.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(4 * dims)))]
pub fn vector(dims: usize) -> usize {
    match dims.checked_mul(4) {
        Some(bytes) => bytes,
        None => usize::MAX,
    }
}
