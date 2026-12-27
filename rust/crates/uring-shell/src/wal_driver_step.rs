//! What the WAL driver does next: which calls a phase admits, what a completion moves, and which pages recovery believes.
//!
//! `verification/verus/w30_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The one state of the driver. Only `Ready` takes an append, and `Failed` is final.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub(super) enum Phase {
    Recovering,
    Ready,
    Writing,
    Syncing,
    Failed,
}

/// Whether a phase takes the call.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub(super) enum Gate {
    Open,
    Failed,
    Busy,
}

/// What a caller that drives the I/O finds.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub(super) enum Drive {
    Idle,
    Failed,
    Advance,
}

/// What follows once each request of a phase has completed.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub(super) enum FollowUp {
    Sync,
    Commit,
    Recover,
    Refuse,
}

/// What a page owes after a transfer.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub(super) enum Progress {
    Stuck,
    Resume,
    Rest,
}

/// What the first page of a group asks of recovery.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub(super) enum Plan {
    TooLarge,
    ReadRest,
    Deliver,
}

/// The direction in which a phase moves pages.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub(super) enum Transfer {
    Read,
    Write,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The place of a page in the file.
pub(super) open spec fn place(cursor: int, index: int, page: int) -> int {
    cursor + index * page
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> phase is Ready))]
pub(super) fn is_ready(phase: Phase) -> bool {
    matches!(phase, Phase::Ready)
}

/// An append begins only on a ready driver. A failed one says so, and any other is busy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Open <==> phase is Ready,
    out is Failed <==> phase is Failed,
))]
pub(super) fn append_gate(phase: Phase) -> Gate {
    match phase {
        Phase::Ready => Gate::Open,
        Phase::Failed => Gate::Failed,
        Phase::Recovering | Phase::Writing | Phase::Syncing => Gate::Busy,
    }
}

/// Only a phase with I/O of its own advances.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Idle <==> phase is Ready,
    out is Failed <==> phase is Failed,
))]
pub(super) fn drive_of(phase: Phase) -> Drive {
    match phase {
        Phase::Ready => Drive::Idle,
        Phase::Failed => Drive::Failed,
        Phase::Recovering | Phase::Writing | Phase::Syncing => Drive::Advance,
    }
}

/// A group has a record, and a free frame for each.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 0 < records && records <= available))]
pub(super) fn batch_fits(records: usize, available: usize) -> bool {
    records > 0 && records <= available
}

/// The backend listed as many completions as it reported, and no more than it owed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> returned == listed && returned <= owed))]
pub(super) fn returned_stands(returned: usize, listed: usize, owed: usize) -> bool {
    returned == listed && returned <= owed
}

/// Nothing of the phase is with the backend, or waits to go there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> outstanding == 0 && queued == 0))]
pub(super) fn is_drained(outstanding: usize, queued: usize) -> bool {
    outstanding == 0 && queued == 0
}

/// Written pages are synced before the group commits, and a phase without I/O has nothing to follow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Sync <==> phase is Writing,
    out is Commit <==> phase is Syncing,
    out is Recover <==> phase is Recovering,
))]
pub(super) fn follow_up(phase: Phase) -> FollowUp {
    match phase {
        Phase::Writing => FollowUp::Sync,
        Phase::Syncing => FollowUp::Commit,
        Phase::Recovering => FollowUp::Recover,
        Phase::Ready | Phase::Failed => FollowUp::Refuse,
    }
}

/// Only the barrier's own tag answers it, and a sync moves no byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> tag == barrier && moved == 0))]
pub(super) fn sync_answers(tag: u64, barrier: u64, moved: usize) -> bool {
    tag == barrier && moved == 0
}

/// The bytes of a page that have moved once `n` more did. A page that was not asked for, or that would run over, has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if in_flight && transferred + n <= page { Some((transferred + n) as usize) } else { None },
))]
pub(super) fn moved(in_flight: bool, transferred: usize, n: usize, page: usize) -> Option<usize> {
    if in_flight && transferred <= page && n <= page - transferred { Some(transferred + n) } else { None }
}

/// A write that moves nothing is stuck. A read that moves nothing met the end of the file, and rests short of its page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Stuck <==> n == 0 && phase is Writing,
    out is Resume <==> n > 0 && transferred < page,
))]
pub(super) fn progress(phase: Phase, n: usize, transferred: usize, page: usize) -> Progress {
    if n == 0 {
        if matches!(phase, Phase::Writing) { Progress::Stuck } else { Progress::Rest }
    } else if transferred < page {
        Progress::Resume
    } else {
        Progress::Rest
    }
}

/// Where a page of the group stands in the file, if positional I/O reaches it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if place(cursor as int, index as int, page as int) <= i64::MAX {
        Some(place(cursor as int, index as int, page as int) as u64)
    } else {
        None
    },
))]
pub(super) fn page_offset(cursor: u64, index: u64, page: u64) -> Option<u64> {
    let span = match index.checked_mul(page) {
        Some(span) => span,
        None => return None,
    };
    match cursor.checked_add(span) {
        Some(at) => if at <= i64::MAX as u64 { Some(at) } else { None },
        None => None,
    }
}

/// The direction of a page in this phase, if the phase moves pages at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(Transfer::Read) <==> phase is Recovering,
    out == Some(Transfer::Write) <==> phase is Writing,
))]
pub(super) fn transfer_of(phase: Phase) -> Option<Transfer> {
    match phase {
        Phase::Recovering => Some(Transfer::Read),
        Phase::Writing => Some(Transfer::Write),
        Phase::Ready | Phase::Syncing | Phase::Failed => None,
    }
}

/// The pages of the group from this one on. Zero says that the page is not of the group, and no page is written with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if index < pages && pages - index <= 0xffff_ffff { pages - index } else { 0 },
))]
pub(super) fn pages_left(pages: usize, index: usize) -> u32 {
    if index < pages && pages - index <= 0xffff_ffff { (pages - index) as u32 } else { 0 }
}

/// A header names this format, counts its own page and holds its payload. Its digest is a question of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> magic && remaining > 0 && payload <= limit))]
pub(super) fn header_stands(magic: bool, remaining: u32, payload: usize, limit: usize) -> bool {
    magic && remaining != 0 && payload <= limit
}

/// A group that the slab can't hold is refused before any more of it is read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is TooLarge <==> pages > capacity,
    out is ReadRest <==> pages <= capacity && pages > 1,
))]
pub(super) fn recovery_plan(pages: u32, capacity: usize) -> Plan {
    if pages as usize > capacity {
        Plan::TooLarge
    } else if pages > 1 {
        Plan::ReadRest
    } else {
        Plan::Deliver
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const PAGE: usize = 4096;

    #[test]
    fn a_completion_moves_only_a_page_in_flight_and_never_past_its_end() {
        assert_eq!(moved(true, 0, PAGE, PAGE), Some(PAGE));
        assert_eq!(moved(true, 1, PAGE, PAGE), None);
        assert_eq!(moved(true, 0, usize::MAX, PAGE), None);
        assert_eq!(moved(false, 0, 1, PAGE), None);
        assert_eq!(progress(Phase::Writing, 0, 7, PAGE), Progress::Stuck);
        assert_eq!(progress(Phase::Recovering, 0, 7, PAGE), Progress::Rest);
        assert_eq!(progress(Phase::Writing, 1, 7, PAGE), Progress::Resume);
        assert_eq!(progress(Phase::Writing, 1, PAGE, PAGE), Progress::Rest);
    }

    #[test]
    fn an_offset_ends_at_the_positional_range() {
        assert_eq!(page_offset(8, 2, 4), Some(16));
        assert_eq!(page_offset(i64::MAX as u64, 0, 4), Some(i64::MAX as u64));
        assert_eq!(page_offset(i64::MAX as u64, 1, 1), None);
        assert_eq!(page_offset(u64::MAX, 1, 1), None);
        assert_eq!(page_offset(0, u64::MAX, 2), None);
    }

    #[test]
    fn a_page_outside_its_group_has_no_count_that_a_header_admits() {
        assert_eq!(pages_left(3, 0), 3);
        assert_eq!(pages_left(3, 2), 1);
        assert_eq!(pages_left(3, 3), 0);
        assert!(!header_stands(true, pages_left(3, 3), 0, PAGE));
        assert!(header_stands(true, 1, PAGE, PAGE));
        assert!(!header_stands(true, 1, PAGE + 1, PAGE));
        assert!(!header_stands(false, 1, 0, PAGE));
    }

    #[test]
    fn a_group_is_read_whole_only_if_the_slab_holds_it() {
        assert_eq!(recovery_plan(5, 4), Plan::TooLarge);
        assert_eq!(recovery_plan(4, 4), Plan::ReadRest);
        assert_eq!(recovery_plan(1, 4), Plan::Deliver);
        assert_eq!(recovery_plan(1, 0), Plan::TooLarge);
    }
}
