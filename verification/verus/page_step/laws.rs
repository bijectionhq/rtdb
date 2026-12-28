use vstd::prelude::*;
use crate::page_step::{answers, names_in_order, placed, sweeps_spec};

verus! {

/// One delete is admissible exactly when it names the sole nominated row.
fn single_delete(nominated: bool) -> (out: bool)
    ensures out == nominated,
{
    let names = |row: usize, write: usize| -> (said: bool)
        requires row == 0, write == 0,
        ensures said == nominated,
    { nominated };
    let ghost says = |row: int, write: int| nominated;
    assert(answers(names, 1, 1, says));
    let admitted = names_in_order(1, 1, names);
    proof {
        if nominated {
            assert(placed(seq![0int], 1, 1, says));
        } else {
            assert forall|at: Seq<int>| !#[trigger] placed(at, 1, 1, says) by {
                if placed(at, 1, 1, says) {
                    assert(says(at[0], 0));
                }
            }
        }
    }
    admitted
}

/// A swept row that is deleted leaves no expiry posting behind: the sweep ends exactly the postings of its group.
pub proof fn a_deleted_row_ends_every_posting(held: Set<i64>, ended: Set<i64>, group: usize, count: usize, nominated: bool)
    requires
        held.finite(), ended.finite(), held.len() == group, ended.len() == count,
        nominated ==> ended.subset_of(held),
        sweeps_spec(true, Some(count), nominated, group),
    ensures ended =~= held,
{
    vstd::set_lib::lemma_subset_equality(ended, held);
}

/// A delete without the end of its postings is refused.
pub proof fn a_bare_delete_is_refused(nominated: bool, held: usize)
    ensures !sweeps_spec(true, None, nominated, held),
{
}

} // verus!
