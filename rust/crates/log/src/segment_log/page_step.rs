//! What a page of the log says where it ends early, and what a caller that waits for more learns from it.
//!
//! A caller takes "nothing more" only from a page that is empty and whose commit evidence ends at or below its cursor. A
//! page that is cut short stops right before the row it could not release, and the next read begins there.
//!
//! `verification/verus/page_end` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How one accepted row opened.
#[derive(Clone, Copy)]
pub(super) enum Row {
    Open,
    /// Its record key is gone.
    Gone,
    /// It did not open now or in this build. A read that begins at it says so again.
    Held,
    Faulty,
}

pub(super) enum Step {
    Take,
    /// The page ends before this row.
    Stop,
    /// Nothing at or below this row is left to a read that begins here.
    Trimmed,
    Refuse,
}

/// The step at a row, where `first` says that the page has released no row yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Take <==> row is Open,
        out is Trimmed <==> row is Gone && first,
        out is Stop <==> !first && (row is Gone || row is Held),
))]
pub(super) fn release(first: bool, row: Row) -> Step {
    match row {
        Row::Open => Step::Take,
        Row::Gone => if first { Step::Trimmed } else { Step::Stop },
        Row::Held => if first { Step::Refuse } else { Step::Stop },
        Row::Faulty => Step::Refuse,
    }
}

pub(super) enum After {
    /// Nothing past the cursor is committed as far as this quorum shows, and it shows this much.
    Quiet(u64),
    /// A record past the cursor is there. The position is one that the log holds committed.
    News(u64),
    /// The quorum shows a record past the cursor, and the page does not hold it.
    Unread,
}

/// What a page read right after `applied` says. `head` is its commit evidence, and `empty` that it holds no row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires applied < u64::MAX,
    ensures
        out is Quiet <==> empty && head <= applied,
        out is Unread <==> empty && head > applied,
        out matches After::Quiet(seen) ==> seen == head,
        out matches After::News(at) ==> at > applied && at >= head,
))]
pub(super) fn after(applied: u64, head: u64, empty: bool) -> After {
    if !empty {
        After::News(if head > applied { head } else { applied + 1 })
    } else if head > applied {
        After::Unread
    } else {
        After::Quiet(head)
    }
}
