//! A service admits only the RTDB metadata names it understands.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Refuse unknown names only in the reserved namespace.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (names_rtdb && !known)))]
pub(super) fn refuses_header(names_rtdb: bool, known: bool) -> bool {
    names_rtdb && !known
}
