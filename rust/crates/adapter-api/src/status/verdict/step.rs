//! Each projection concerns one exchange. A recorded decision always needs evidence.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (at_head && !recorded && !nothing && unapplied),
))]
pub(super) fn judged(at_head: bool, recorded: bool, nothing: bool, unapplied: bool) -> bool {
    unapplied && !nothing && !recorded && at_head
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (covered && !relative && !recorded && open_effect),
))]
// lean-link: write_told = RTDB.Core.WriteTold.projectExchange
pub(super) fn project(covered: bool, relative: bool, recorded: bool, open_effect: bool) -> bool {
    open_effect && !recorded && !relative && covered
}

/// An unknown repeat code leaves the key open, as does a field the server did not read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!unread && (repeat is None || repeat == Some(other_values))),
))]
pub(super) fn final_request(unread: bool, repeat: Option<i32>, other_values: i32) -> bool {
    if unread { return false; }
    match repeat {
        None => true,
        Some(tag) => tag == other_values,
    }
}
