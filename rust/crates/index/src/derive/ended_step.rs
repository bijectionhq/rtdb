//! The order in which the surviving parts of an edited slice are given.
//!
//! `verification/verus/w28_c11_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn one<T>(part: Option<T>) -> Seq<T> {
    match part {
        Some(part) => seq![part],
        None => seq![],
    }
}

/// The parts that are there, in their order.
pub open spec fn listed<T>(first: Option<T>, second: Option<T>) -> Seq<T> {
    one(first) + one(second)
}

}

/// The part before the edit, then the part after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@[0] == left,
        out@[1] == right,
        listed(out@[0], out@[1]) == listed(left, right),
))]
pub(crate) fn survivors<T>(left: Option<T>, right: Option<T>) -> [Option<T>; 2] {
    [left, right]
}
