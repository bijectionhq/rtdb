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

/// A change whose only refusal is a duplicate cannot report a duplicate for an absent entry.
pub fn absent_is_not_duplicate<K: Copy, V, M: Tables<K, V>, Change: FnOnce(Option<&V>) -> Result<V, ()>>(
    tables: &mut M, table: K, change: Change,
) -> (out: Result<(), ()>)
    requires
        old(tables).held(table) is None,
        forall|held: Option<&V>| #[trigger] call_requires(change, (held,)),
        !call_ensures(change, (None::<&V>,), Err::<V, ()>(())),
    ensures out is Ok,
{
    change_one(tables, table, change)
}

}
