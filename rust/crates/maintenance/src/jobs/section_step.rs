//! What the failure of an index section's build says, and when an archived manifest is asked for a section.
//!
//! The builder tries a failed section again at each pass, but whoever waits for a new index gives up at a final word. So only a
//! row that no build takes is final, and the word names it. A read that failed says nothing of the rows: the key home can refuse a
//! node whose rights are not there yet, and an old build can lack the form of a file. Nor is a row to blame that this build does not
//! support: a newer worker can build the section. Such a failure is recorded as the reason that the section waits. Verus area `section_failure`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use rtdb_value::error::AnomalyCategory;

/// What failed.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Step {
    /// The rows could not be read.
    Reading,
    /// The entries could not be made of the rows that were read, and no single row is to blame.
    Rows,
    /// The entries of one row could not be made, of that row alone.
    Row,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Verdict {
    /// Nothing is recorded. The next pass tries again.
    Again,
    /// The next pass tries again, and until then the reason is recorded.
    Waits,
    /// No build takes the row.
    Final,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Final <==> !stopped && step is Row && category is Incorrect,
        out is Waits <==> !stopped && !(out is Final)
            && (category is Incorrect || category is Unsupported || category is Forbidden || category is Fault),
))]
pub(super) fn verdict(stopped: bool, step: Step, category: AnomalyCategory) -> Verdict {
    if stopped { return Verdict::Again; }
    let of_a_row = match step { Step::Row => true, Step::Reading | Step::Rows => false };
    match category {
        AnomalyCategory::Incorrect => if of_a_row { Verdict::Final } else { Verdict::Waits },
        // It says what this build knows, not what the row is.
        AnomalyCategory::Unsupported | AnomalyCategory::Forbidden | AnomalyCategory::Fault => Verdict::Waits,
        AnomalyCategory::Busy | AnomalyCategory::Unavailable | AnomalyCategory::Interrupted | AnomalyCategory::NotFound
            | AnomalyCategory::Conflict => Verdict::Again,
    }
}

/// Whether the section of a key is built now for a manifest: it has none, and every erase of the table up to `last_erase` has been
/// through its runs. Until then a section would name rows that an erase took.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !covered && last_erase <= settled))]
pub(super) fn owes_cold(covered: bool, settled: u64, last_erase: u64) -> bool { !covered && settled >= last_erase }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_row_that_no_build_takes_is_final() {
        use AnomalyCategory::{Busy, Conflict, Fault, Forbidden, Incorrect, Interrupted, NotFound, Unavailable, Unsupported};
        for step in [Step::Reading, Step::Rows, Step::Row] {
            for category in [Interrupted, Unavailable, Busy, NotFound, Conflict] { assert_eq!(verdict(false, step, category), Verdict::Again); }
            for category in [Unsupported, Forbidden, Fault] { assert_eq!(verdict(false, step, category), Verdict::Waits); }
            assert_eq!(verdict(false, step, Incorrect), if step == Step::Row { Verdict::Final } else { Verdict::Waits });
            assert_eq!(verdict(true, step, Incorrect), Verdict::Again, "a stopped build says nothing");
        }
    }

    #[test]
    fn a_manifest_waits_for_its_erases_before_it_gets_a_section() {
        assert!(owes_cold(false, 5, 5) && !owes_cold(false, 4, 5) && !owes_cold(true, 5, 5));
    }
}
