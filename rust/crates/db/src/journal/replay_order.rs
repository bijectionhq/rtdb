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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (floor > 0 && floor <= position && position <= page_head
        && position <= target && position == expected),
))]
pub(crate) fn admits_page_position(floor: u64, page_head: u64, target: u64, expected: u64, position: u64) -> bool {
    floor > 0 && floor <= position && position <= page_head && position <= target && position == expected
}

pub(crate) enum PageProgress {
    Complete,
    Fetch(u64),
    Unavailable,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Complete) <==> (applied == target),
    (out is Fetch) <==> (applied < target && applied as int + 1 > requested_from as int),
    out matches PageProgress::Fetch(from) ==> (
        from as int == applied as int + 1 && requested_from < from <= target
    ),
))]
pub(crate) fn after_page(requested_from: u64, applied: u64, target: u64) -> PageProgress {
    if applied == target {
        return PageProgress::Complete;
    }
    if applied < target {
        return match following(applied) {
            Some(from) if from > requested_from => PageProgress::Fetch(from),
            _ => PageProgress::Unavailable,
        };
    }
    PageProgress::Unavailable
}

pub(crate) enum TrimProgress {
    RetainPrefix,
    Restart,
    Unavailable,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is RetainPrefix) <==> (
        verify == Some(requested_from) && requested_from <= target
            && floor as int == requested_from as int + 1
    ),
    (out is Restart) <==> (requested_from < floor <= target && !(out is RetainPrefix)),
    !(out is Unavailable) ==> requested_from < floor,
))]
pub(crate) fn after_trim(requested_from: u64, verify: Option<u64>, target: u64, floor: u64) -> TrimProgress {
    if verify == Some(requested_from) && requested_from <= target && following(requested_from) == Some(floor) {
        TrimProgress::RetainPrefix
    } else if requested_from < floor && floor <= target {
        TrimProgress::Restart
    } else {
        TrimProgress::Unavailable
    }
}
