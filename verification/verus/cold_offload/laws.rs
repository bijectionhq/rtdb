use crate::offload_step::{self, leaves, within, Run};
use vstd::prelude::*;

verus! {

/// Each kind of rewrite that a plan over the live files can owe one file, and that no plan over the archive makes.
enum Rewrite {
    /// Of the rows that an erase of the table named.
    Erase,
    /// Of the rows of a closed unit.
    Purge,
    /// Of the rows that a drop hides.
    Drop,
    /// To the rows that a cap or a birth leaves.
    Materialize,
    /// Of the versions that ended before a raised floor. It takes every live file of the table.
    Prune,
    /// Of the receipts that lapsed.
    Receipts,
    /// To the cold form.
    Graduate,
    /// The section of a maintained index over the file.
    Section,
}

/// Whether the plans of today or of a later day can owe the rewrite.
spec fn owed(rewrite: Rewrite, run: Run) -> bool {
    match rewrite {
        Rewrite::Erase => run.tainted && (run.patched || !run.asked),
        Rewrite::Purge => run.closed_unit,
        Rewrite::Drop => run.dropped,
        Rewrite::Materialize => run.masked,
        Rewrite::Prune => run.below_floor,
        Rewrite::Receipts => run.lapsing,
        Rewrite::Graduate => run.warm,
        Rewrite::Section => run.owes_section,
    }
}

/// A run that leaves takes no owed work out of sight, whatever kind it is.
fn no_owed_rewrite_leaves_the_plans(run: Run, Ghost(rewrite): Ghost<Rewrite>) -> (out: bool)
    ensures owed(rewrite, run) ==> !out,
{
    offload_step::may_leave(run)
}

/// No file leaves with an erase that it was not asked about: each erase of the table since its admission lies in the answer.
fn no_file_leaves_with_an_erase_unasked(run: Run, admitted: u64, after: u64, through: u64, last: u64, Ghost(erase): Ghost<u64>) -> (out: bool)
    requires run.tainted == (admitted < last),
    ensures out && admitted < erase <= last ==> within(erase, after, through) && !run.patched,
{
    let asked = offload_step::answers_for(admitted, after, through, last);
    offload_step::may_leave(Run { asked, ..run })
}

/// A historical run that nothing owes leaves, so the hot catalog does not grow without an end.
fn a_run_that_nothing_owes_leaves(run: Run) -> (out: bool)
    requires run.historical, forall|rewrite: Rewrite| !#[trigger] owed(rewrite, run),
    ensures out,
{
    proof {
        assert(!owed(Rewrite::Erase, run) && !owed(Rewrite::Purge, run) && !owed(Rewrite::Drop, run)
            && !owed(Rewrite::Materialize, run) && !owed(Rewrite::Prune, run) && !owed(Rewrite::Receipts, run)
            && !owed(Rewrite::Graduate, run) && !owed(Rewrite::Section, run));
    }
    offload_step::may_leave(run)
}

}
