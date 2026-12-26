// What a reader of another table concludes from a definition.

use crate::keyed::{Shown, Tables, change_one, only};
use std::collections::BTreeMap;
use vstd::prelude::*;

verus! {

/// Exactly the point update in the standard map view satisfies the table frame.
pub proof fn standard_map_frame<K: Ord, V>(before: BTreeMap<K, V>, after: BTreeMap<K, V>, key: K, made: V)
    ensures only(before, after, key, made) <==> after@ == before@.insert(key, made),
{
    if only(before, after, key, made) {
        assert(after@ =~= before@.insert(key, made)) by {
            assert forall|k: K| #[trigger] after@.dom().contains(k) == before@.insert(key, made).dom().contains(k) by {
                assert(after.held(k) == if k == key { Some(made) } else { before.held(k) });
            }
            assert(after@.dom() =~= before@.insert(key, made).dom());
            assert forall|k: K| after@.contains_key(k) implies #[trigger] after@[k] == before@.insert(key, made)[k] by {
                assert(after.held(k) == if k == key { Some(made) } else { before.held(k) });
            }
        }
    }
    if after@ == before@.insert(key, made) {
        assert(after.held(key) == Some(made));
        assert forall|k: K| #[trigger] after.held(k) == if k == key { Some(made) } else { before.held(k) } by {}
    }
}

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
