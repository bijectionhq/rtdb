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
    out <==> (covered && !relative && !recorded && open_effect),
))]
pub(super) fn project(covered: bool, relative: bool, recorded: bool, open_effect: bool) -> bool {
    open_effect && !recorded && !relative && covered
}
