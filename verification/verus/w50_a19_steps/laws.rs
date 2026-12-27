//! A search hit prevents an insertion. An absent edge still needs a distinct parent.
//! A replacement retains its guard and a message charge retains the declared size.

use crate::copy_input_w50_step::payload;
use crate::fork_retention_w50_step::{Visit, search};
use crate::lineage_w50_step::can_be_parent;
use crate::mask_w50_step::gap;
use crate::retirement_w50_step::{Write, guarded};
use vstd::prelude::*;

verus! {

proof fn new_edge_needs_a_distinct_parent_and_a_complete_miss(
    child: u128, parent: u128, found: bool, ordinal: u64,
)
    requires can_be_parent(child, parent), search(found, ordinal) == Visit::Absent,
    ensures parent != child, !found, ordinal == 0,
{
}

proof fn a_hit_never_inserts_twice(ordinal: u64, index: usize, at: Option<usize>)
    requires gap(Ok(index), at),
    ensures at == None, search(true, ordinal) == Visit::Found,
{
}

proof fn replacement_preserves_guard_and_body<T, B>(tag: T, bytes: B, write: Write<T, B>)
    requires guarded(Some(tag), bytes, write),
    ensures write == Write::Replace(tag, bytes),
{
    match write {
        Write::Create(_) => {},
        Write::Replace(_, _) => {},
    }
}

proof fn only_a_terminator_skips_the_metadata_charge(length: usize)
    ensures payload(length) == None <==> length == 0,
        length > 0 ==> payload(length) == Some(length),
{
}

}
