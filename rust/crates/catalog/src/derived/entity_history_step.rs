//! Which format an entity history is written in, and when its build ends before the last page.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The generation of the stored format. Zero is none, so a descriptor can always be made of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 2, out != 0))]
pub(super) const fn format_generation() -> u32 { 2 }

/// What a build says where its caller cancelled it before a page. One that was not cancelled takes the page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(text) => cancelled && text@ == "Entity history build cancelled"@,
        None => !cancelled,
    },
))]
pub(super) fn ended_early(cancelled: bool) -> Option<&'static str> {
    if cancelled { Some("Entity history build cancelled") } else { None }
}
