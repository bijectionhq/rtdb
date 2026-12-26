//! How far a version ceiling rises, and when it stands high enough.
//!
//! `verification/verus/ceiling_stride` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The stride home raises the ceiling by: one head CAS per 2^32 versions in steady state (R60 §7).
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const VERSION_CEILING_STRIDE: u64 = 0x1_0000_0000;

/// The least multiple of the stride at or above `through`, or the end of the line where there is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        through <= out,
        out - through < VERSION_CEILING_STRIDE,
        out % VERSION_CEILING_STRIDE == 0 || (out == u64::MAX && through > u64::MAX - VERSION_CEILING_STRIDE),
))]
pub(super) fn over(through: u64) -> u64 {
    let past = through % VERSION_CEILING_STRIDE;
    if past == 0 { return through; }
    let rest = VERSION_CEILING_STRIDE - past;
    if through > u64::MAX - rest { u64::MAX } else { through + rest }
}

/// A successor relies on finality while a raise needs an open register.
#[derive(Clone, Copy)]
// lean-link: ceiling_stride
pub(super) enum Access {
    Raise,
    Successor,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match purpose {
        Access::Raise => !ended,
        Access::Successor => ended,
    },
))]
// lean-link: ceiling_stride = RTDB.Log.VersionCeiling.permitted
pub(super) fn permits(purpose: Access, ended: bool) -> bool {
    matches!(purpose, Access::Successor) == ended
}

/// The ceiling in force, if it is at least the one asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match held {
        None => None,
        Some(value) => if asked <= value { held } else { None },
    },
))]
// lean-link: ceiling_stride = RTDB.Log.VersionCeiling.readback
pub(super) fn reaches(held: Option<u64>, asked: u64) -> Option<u64> {
    match held {
        Some(ceiling) => if asked <= ceiling { Some(ceiling) } else { None },
        None => None,
    }
}

/// A missing ceiling needs a write even when the version asked for is zero.
// lean-link: ceiling_stride
pub(super) enum Change {
    Keep(u64),
    Write(u64),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match held {
        None => Change::Write(asked),
        Some(value) => if asked <= value { Change::Keep(value) } else { Change::Write(asked) },
    },
))]
// lean-link: ceiling_stride = RTDB.Log.VersionCeiling.amend
pub(super) fn plan(held: Option<u64>, asked: u64) -> Change {
    match reaches(held, asked) {
        Some(current) => Change::Keep(current),
        None => Change::Write(asked),
    }
}
