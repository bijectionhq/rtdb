//! How many entries a walk over a whole listing asks for at once.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The entries of one page. A provider that is asked for none could never end the walk.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out > 0,
    single_entry ==> out == 1,
    !single_entry && asked > 0 ==> out == asked,
))]
pub(crate) fn page_limit(single_entry: bool, asked: usize) -> usize {
    if single_entry || asked == 0 { 1 } else { asked }
}
