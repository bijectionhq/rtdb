//! Evidence for reopening a sealed head.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Opening {
    Birth(bool),
    Checkpoint(Option<bool>),
    Segment,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn linked(opening: Opening) -> bool {
    opening == Opening::Birth(true) || opening == Opening::Checkpoint(Some(true))
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == linked(opening),
))]
pub(super) fn links(opening: Opening) -> bool {
    match opening {
        Opening::Birth(agrees) | Opening::Checkpoint(Some(agrees)) => agrees,
        Opening::Checkpoint(None) | Opening::Segment => false,
    }
}
