//! Which seed a walk goes on with, and whether the walk is still one without work.
//!
//! `verification/verus/w33_c02_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A whole seed has nothing left to count, and a stuck one waits for its own time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!whole && !stuck)))]
pub(crate) fn is_pending(whole: bool, stuck: bool) -> bool {
    !(whole || stuck)
}

/// A page keeps the walk clean only where it holds no work. `read_on` is the answer of `reads_on` for the page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (read_on && !found)))]
pub(crate) fn stays_clean(found: bool, read_on: bool) -> bool {
    if found { false } else { read_on }
}
