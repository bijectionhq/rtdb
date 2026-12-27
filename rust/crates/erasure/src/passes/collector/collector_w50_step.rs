//! Disposal verdicts that must check the holds an ended database left.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn destroys_spec(gone: bool, retire: bool, sweep: bool) -> bool {
    !(!gone && !retire && !sweep)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => requires !(gone && retire) && !(gone && sweep) && !(retire && sweep), ensures out == destroys_spec(gone, retire, sweep)))]
pub(super) fn destroys(gone: bool, retire: bool, sweep: bool) -> bool {
    gone || retire || sweep
}
