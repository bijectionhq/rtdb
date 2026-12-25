// What a merge and a reader rely on where a cell is damaged.

use crate::damaged_cell::*;
use vstd::prelude::*;

verus! {

/// DAMAGED-CELL-1: a cell that no reader decodes passes each of a row of merges that keep its type, and ends at the first that
/// does not. `own`: for each merge, whether its output has the type that the cell is stored under. The number of merges it passes.
fn a_damaged_cell_passes_the_merges_that_keep_its_type(own: &[bool]) -> (out: usize)
    ensures
        out <= own@.len(),
        forall|i: int| 0 <= i < out ==> #[trigger] own@[i],
        out < own@.len() ==> !own@[out as int],
{
    let mut passed = 0usize;
    while passed < own.len()
        invariant
            passed <= own@.len(),
            forall|i: int| 0 <= i < passed ==> #[trigger] own@[i],
        decreases own@.len() - passed,
    {
        match taken_cell(false, own[passed], true) {
            Taken::Copied => { passed += 1; }
            Taken::Read => { return passed; }
        }
    }
    passed
}

/// DAMAGED-CELL-2: a cell that is not whole and that a reader decodes all the same is never copied as it lies, whatever the types.
/// Its reader takes it in another form, which the copy has to write.
fn a_cell_in_another_form_is_read(own_type: bool) -> (out: Taken)
    ensures out is Read,
{
    taken_cell(false, own_type, false)
}

}
