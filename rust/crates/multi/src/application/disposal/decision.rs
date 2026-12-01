#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A durable plan can retry after the provider confirms a permanent deletion.
/// An existing journal must still name the same signed terminal cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (observed matches Some((head, exact_cut)) ==> head == terminal && exact_cut),
))]
pub(super) fn confirms_terminal(terminal: u64, observed: Option<(u64, bool)>) -> bool {
    match observed {
        Some((head, exact_cut)) => head == terminal && exact_cut,
        None => true,
    }
}
