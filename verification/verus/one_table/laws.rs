// What a reader of another table concludes from a definition.

use crate::keyed::{Tables, change_one};
use vstd::prelude::*;

verus! {

/// Whether it is taken or refused, a change of the entry of `table` leaves the entry of `other`.
pub fn a_change_leaves_every_other_table<K: Copy, L, E, M: Tables<K, L>, Change: FnOnce(Option<&L>) -> Result<L, E>>(
    tables: &mut M, table: K, change: Change, other: Ghost<K>,
)
    requires
        other@ != table,
        forall|held: Option<&L>| #[trigger] call_requires(change, (held,)),
    ensures final(tables).held(other@) == old(tables).held(other@),
{
    let done = change_one(tables, table, change);
}

}
