//! When a system call is made again, and which file a slot names.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a failed system call leads to.
#[derive(Clone, Copy)]
pub(super) enum Failed {
    /// A signal came first, so the call is made again.
    Again,
    /// The call failed with this number.
    With(i32),
}

/// What follows a failed call. An error without a number of the system counts as `unnumbered`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Again <==> interrupted,
        !interrupted ==> out == Failed::With(match number { Some(number) => number, None => unnumbered }),
))]
pub(super) fn after_failure(interrupted: bool, number: Option<i32>, unnumbered: i32) -> Failed {
    if interrupted {
        Failed::Again
    } else {
        match number {
            Some(number) => Failed::With(number),
            None => Failed::With(unnumbered),
        }
    }
}

/// The file that a slot names among `files`, or nothing where the ring was opened with fewer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> slot < files,
        out matches Some(at) ==> at == slot,
))]
pub(super) fn file_at(slot: u32, files: usize) -> Option<usize> {
    if (slot as usize) < files { Some(slot as usize) } else { None }
}
