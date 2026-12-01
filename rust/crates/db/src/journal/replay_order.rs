#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if head < u64::MAX { Some((head as int + 1) as u64) } else { None },
))]
pub(crate) fn following(head: u64) -> Option<u64> {
    head.checked_add(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (position == next && current_epoch <= entry_epoch),
))]
pub(crate) fn admits_entry(next: u64, position: u64, current_epoch: u64, entry_epoch: u64) -> bool {
    position == next && current_epoch <= entry_epoch
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (through == head && (announced == next || (!restore && announced > head))),
))]
pub(crate) fn admits_checkpoint(head: u64, next: u64, through: u64, announced: u64, restore: bool) -> bool {
    through == head && (announced == next || (!restore && announced > head))
}
