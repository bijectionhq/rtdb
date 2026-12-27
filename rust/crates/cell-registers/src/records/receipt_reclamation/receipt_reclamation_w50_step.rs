//! Only a strictly higher watermark needs publication after the first.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn advances_rule(current: Option<i64>, through: i64) -> bool {
    match current { None => true, Some(prior) => through > prior }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == advances_rule(current, through),
))]
pub(super) fn advances(current: Option<i64>, through: i64) -> bool {
    match current { Some(prior) => prior < through, None => true }
}
