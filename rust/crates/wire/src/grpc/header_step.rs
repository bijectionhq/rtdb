//! A service admits only the RTDB metadata names it understands.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The reserved namespace includes the bare prefix and every suffix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (name@.len() >= 7
        && name@[0] == b'x' && name@[1] == b'-'
        && name@[2] == b'r' && name@[3] == b't'
        && name@[4] == b'd' && name@[5] == b'b' && name@[6] == b'-'),
))]
pub(super) fn has_rtdb_prefix(name: &[u8]) -> bool {
    name.len() >= 7
        && name[0] == b'x'
        && name[1] == b'-'
        && name[2] == b'r'
        && name[3] == b't'
        && name[4] == b'd'
        && name[5] == b'b'
        && name[6] == b'-'
}

/// Refuse unknown names only in the reserved namespace.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (names_rtdb && !known)))]
pub(super) fn refuses_header(names_rtdb: bool, known: bool) -> bool {
    names_rtdb && !known
}
