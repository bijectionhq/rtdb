//! What becomes of a stored file with a row whose erasure units were asked for.
//!
//! A cell of units that is damaged stays damaged, so whoever waited for it would wait for good, and with it every erase, merge
//! and flush beside it. The file is set aside by name instead: it keeps what it owes, and everything else goes on. A read that
//! gave no answer says nothing of the cell, so it is made again and sets nothing aside.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[path = "unit_evidence_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod unit_evidence_step;
use unit_evidence_step as step;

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
        Met::Units => step::completed_read(false),
        Met::Damaged => Evidence::Aside,
        Met::NoAnswer => Evidence::Again,
    }
}

/// The evidence of a file that was read to its end and has `damaged` rows with a damaged cell. It is the evidence of that file
/// alone, so a rewrite without these rows is judged again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Judged <==> damaged == 0, out is Aside <==> damaged > 0))]
pub const fn of_rows(damaged: usize) -> Evidence {
    step::rows_read(if damaged == 0 { None } else { Some(damaged) })
}

/// Whether a unit may be ruled out of the file, and an erase that searches it be told as complete.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> evidence is Judged))]
pub const fn settles(evidence: Evidence) -> bool {
    let judged = { matches!(evidence, Evidence::Judged) };
    step::settles_search(step::answered(evidence, judged))
}

/// Whether a file that owes the removal of erased rows after its deadline has the database refuse writes. No rewrite takes a file
/// that is set aside, so refusing writes would not help it and would never end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(evidence is Aside)))]
pub const fn holds_writes(evidence: Evidence) -> bool {
    let enforceable = { !matches!(evidence, Evidence::Aside) };
    step::blocks_writes(step::answered(evidence, enforceable))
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
}
