//! What a turn hands to the loop that carries its effects out.
//!
//! `verification/verus/w28_c12_steps` and `verification/verus/cell_rounds` mount this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The effects of a turn that starts one or none.
pub(crate) open spec fn effects<E>(starts: Option<E>) -> Seq<E> {
    match starts {
        Some(effect) => seq![effect],
        None => Seq::empty(),
    }
}

}

/// The one effect that a turn starts, or no effect.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == effects(starts)))]
pub(super) fn started<E>(starts: Option<E>) -> Vec<E> {
    let mut started = Vec::new();
    if let Some(effect) = starts {
        started.push(effect);
    }
    started
}
