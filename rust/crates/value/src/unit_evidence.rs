//! What becomes of a stored file with a row whose erasure units were asked for.
//!
//! A cell of units that is damaged stays damaged, so whoever waited for it would wait for good, and with it every erase, merge
//! and flush beside it. The file is set aside by name instead: it keeps what it owes, and everything else goes on. A read that
//! gave no answer says nothing of the cell, so it is made again and sets nothing aside.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the read of the units of a row gave.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Met {
    Units,
    /// The cell was read, and it lists no units.
    Damaged,
    /// The storage, the memory or a cancellation ended the read.
    NoAnswer,
}

/// What a file may answer about the units of its rows.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Evidence {
    Judged,
    /// The file may hold every unit. It is told by name, and everything beside it goes on.
    Aside,
    /// Nothing is known yet, so the same read is made again.
    Again,
}

/// Only a cell that was read and is damaged sets its file aside.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Judged <==> met is Units,
        out is Aside <==> met is Damaged,
        out is Again <==> met is NoAnswer,
))]
pub const fn evidence(met: Met) -> Evidence {
    match met {
        Met::Units => Evidence::Judged,
        Met::Damaged => Evidence::Aside,
        Met::NoAnswer => Evidence::Again,
    }
}

/// The evidence of a file that was read to its end and has `damaged` rows with a damaged cell. It is the evidence of that file
/// alone, so a rewrite without these rows is judged again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Judged <==> damaged == 0, out is Aside <==> damaged > 0))]
pub const fn of_rows(damaged: usize) -> Evidence {
    if damaged == 0 { Evidence::Judged } else { Evidence::Aside }
}

/// Whether a unit may be ruled out of the file, and an erase that searches it be told as complete.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> evidence is Judged))]
pub const fn settles(evidence: Evidence) -> bool { matches!(evidence, Evidence::Judged) }

/// Whether a file that owes the removal of erased rows after its deadline has the database refuse writes. No rewrite takes a file
/// that is set aside, so refusing writes would not help it and would never end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(evidence is Aside)))]
pub const fn holds_writes(evidence: Evidence) -> bool { !matches!(evidence, Evidence::Aside) }

/// What a holder of a row does with a cell of it that no reader decodes.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CellStep {
    Read,
    /// The cell counts as absent and is told by name. The rest of the row, and everything beside it, goes on.
    Aside,
    Refuse,
}

/// A row that the log acknowledged is taken with such a cell set aside, since no refusal would undo it and a start would end at
/// it each time. A row that is only being written is refused, so no such cell is acknowledged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Read <==> decodes,
        out is Aside <==> !decodes && acknowledged,
        out is Refuse <==> !decodes && !acknowledged,
))]
pub const fn of_cell(decodes: bool, acknowledged: bool) -> CellStep {
    if decodes { CellStep::Read } else if acknowledged { CellStep::Aside } else { CellStep::Refuse }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_damaged_cell_sets_its_file_aside_and_a_read_without_an_answer_does_not() {
        assert_eq!([Met::Units, Met::Damaged, Met::NoAnswer].map(evidence), [Evidence::Judged, Evidence::Aside, Evidence::Again]);
        assert_eq!([0, 1, 7].map(of_rows), [Evidence::Judged, Evidence::Aside, Evidence::Aside]);
        assert_eq!([Evidence::Judged, Evidence::Aside, Evidence::Again].map(settles), [true, false, false]);
        assert_eq!([Evidence::Judged, Evidence::Aside, Evidence::Again].map(holds_writes), [true, false, true]);
    }

    #[test]
    fn a_replay_sets_a_cell_aside_that_an_author_is_refused() {
        assert_eq!([of_cell(false, true), of_cell(false, false)], [CellStep::Aside, CellStep::Refuse]);
        assert_eq!([of_cell(true, true), of_cell(true, false)], [CellStep::Read; 2]);
    }
}
