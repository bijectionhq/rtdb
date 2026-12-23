//! What a page of the log says where it ends early, and what a caller that waits for more learns from it.
//!
//! A caller takes "nothing more" only from a page that is empty and whose commit evidence ends at or below its cursor. A
//! page that is cut short stops right before the row it could not release, and the next read begins there.
//! A page that begins with rows whose keys are gone passes all of them, because a drop that stopped inside a segment leaves
//! a long run of such rows.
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
    /// This row and every row before it are gone. The next row may be gone too.
    Pass,
    Refuse,
}

/// The step at a row. `first` says that the page has released no row yet, and `passed` that it began with rows that are gone.
/// Such a page ends at the first row that is left and releases none, so its reader learns at once how far the log is gone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires passed ==> first,
    ensures
        out is Take <==> row is Open && !passed,
        out is Pass <==> row is Gone && first,
        out is Stop <==> (passed && !(row is Gone)) || (!first && (row is Gone || row is Held)),
))]
pub(super) fn release(first: bool, passed: bool, row: Row) -> Step {
    match row {
        Row::Gone => if first { Step::Pass } else { Step::Stop },
        Row::Open => if passed { Step::Stop } else { Step::Take },
        Row::Held => if passed || !first { Step::Stop } else { Step::Refuse },
        Row::Faulty => if passed { Step::Stop } else { Step::Refuse },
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

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_page_passes_every_gone_row_at_its_start_and_releases_none_after_them() {
        assert!(matches!(release(true, false, Row::Gone), Step::Pass));
        assert!(matches!(release(true, true, Row::Gone), Step::Pass));
        for row in [Row::Open, Row::Held, Row::Faulty] { assert!(matches!(release(true, true, row), Step::Stop)); }
        assert!(matches!(release(false, false, Row::Gone), Step::Stop));
    }
}
