// What a root says of the erases that its database was born owing.
use crate::owed_step::{names_the_debt, stands};
use vstd::prelude::*;

verus! {

/// A root is never silent while one erase stands unresolved at its cut.
proof fn one_that_stands_is_told(owed: Seq<usize>, resolved: Seq<Option<u64>>, through: u64, at: usize)
    requires
        names_the_debt(owed, resolved, resolved.len() as int, through),
        at < resolved.len(),
        stands(resolved[at as int], through),
    ensures owed.len() > 0,
{
    assert(owed.contains(at));
}

/// A root at or above the last resolution owes nothing.
proof fn nothing_is_owed_above_the_last_resolution(owed: Seq<usize>, resolved: Seq<Option<u64>>, through: u64)
    requires
        names_the_debt(owed, resolved, resolved.len() as int, through),
        forall|i: int| 0 <= i < resolved.len() ==> ((#[trigger] resolved[i]) matches Some(first) && first <= through),
    ensures owed.len() == 0,
{
    if owed.len() > 0 {
        assert(stands(resolved[owed[0] as int], through));
    }
}

/// A later root owes no erase that an earlier one did not.
proof fn a_later_root_owes_no_more(
    earlier: Seq<usize>, later: Seq<usize>, resolved: Seq<Option<u64>>, from: u64, through: u64, at: usize,
)
    requires
        names_the_debt(earlier, resolved, resolved.len() as int, from),
        names_the_debt(later, resolved, resolved.len() as int, through),
        from <= through,
        later.contains(at),
    ensures earlier.contains(at),
{
    let place = choose|place: int| 0 <= place < later.len() && later[place] == at;
    assert(stands(resolved[later[place] as int], through));
    assert(stands(resolved[at as int], from));
}

}
