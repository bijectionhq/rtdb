//! How an affine map takes a position apart, which rounded ordinates it takes, and what it reserves for the new value.
//!
//! `verification/verus/w27_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A sum or product as `usize` holds it: the largest one where it is too large.
pub open spec fn capped(n: int) -> int {
    if n > usize::MAX { usize::MAX as int } else { n }
}

/// The ordinates of a position in the order of the matrix: x, y and the height.
pub open spec fn xyz<T>(point: Seq<T>, height: T) -> Seq<T> {
    point.push(height)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == xyz(point@, height)))]
pub(crate) fn joined<T: Copy>(point: [T; 2], height: T) -> [T; 3] {
    let all = [point[0], point[1], height];
    #[cfg(verus_keep_ghost)]
    proof! { assert(all@ =~= xyz(point@, height)); }
    all
}

/// The point and the height of three ordinates.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0@ == all@.take(2), out.1 == all@[2]))]
pub(crate) fn parted<T: Copy>(all: [T; 3]) -> ([T; 2], T) {
    let point = [all[0], all[1]];
    #[cfg(verus_keep_ghost)]
    proof! { assert(point@ =~= all@.take(2)); }
    (point, all[2])
}

/// The ordinate to store for a rounded one, given with whether it is finite and whether it is a zero of either sign.
/// None where binary64 does not hold it. A zero is stored as `zero`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match rounded {
        Some((value, finite, is_zero)) =>
            out == if !finite { None } else if is_zero { Some(zero) } else { Some(value) },
        None => out is None,
    },
))]
pub(crate) fn stored<T>(rounded: Option<(T, bool, bool)>, zero: T) -> Option<T> {
    match rounded {
        Some((value, true, is_zero)) => if is_zero { Some(zero) } else { Some(value) },
        _ => None,
    }
}

/// The steps to admit a value again: one for each position and each component.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(positions + components)))]
pub(crate) fn admission_steps(positions: usize, components: usize) -> usize {
    if positions > usize::MAX - components { usize::MAX } else { positions + components }
}

/// The bytes to reserve for the raw form of a value that retains so many.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(retained * 16)))]
pub(crate) fn raw_bytes(retained: usize) -> usize {
    if retained > usize::MAX / 16 { usize::MAX } else { retained * 16 }
}
