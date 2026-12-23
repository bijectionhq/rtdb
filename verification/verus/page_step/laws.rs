use vstd::prelude::*;
use crate::page_step::sweeps_spec;

verus! {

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
