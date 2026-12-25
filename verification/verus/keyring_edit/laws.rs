// What a run of edits leaves in a keyring (`rtdb_keys` `UnitKeyrings`).
use std::collections::BTreeMap;

use crate::edit_step::{fresh_among, name_step, ordinal_among, successor_step, told};
use vstd::{laws_cmp::{group_laws_cmp, obeys_cmp}, prelude::*, std_specs::btree::*};

verus! {

/// KEYRING-ORDINAL-1: two new objects never share an ordinal, whatever the keyring named before, and no named object loses its own.
/// A reservation that is asked again after another one answers the ordinal that it got.
fn two_objects_share_no_ordinal(names: &mut BTreeMap<u32, u64>, first: u64, second: u64) -> (out: Option<(u16, u16)>)
    requires
        btree_map_inv(old(names)), first != second,
        forall|at: u32| #[trigger] old(names)@.contains_key(at) ==> old(names)@[at] != first && old(names)@[at] != second,
    ensures
        out matches Some((one, other)) ==> one != other && final(names)@[one as u32] == first && final(names)@[other as u32] == second
            && !old(names)@.contains_key(one as u32) && !old(names)@.contains_key(other as u32),
        forall|at: u32| #[trigger] old(names)@.contains_key(at) ==> final(names)@.contains_key(at) && final(names)@[at] == old(names)@[at],
{
    broadcast use group_laws_cmp;
    let is_first = |held: &u64| -> (said: bool) ensures said == (*held == first) { *held == first };
    let one = match ordinal_among(&*names, is_first) { Some(one) => one, None => return None };
    assert(!told(names@, is_first, one as u32, true));
    names.insert(one as u32, first);
    let is_second = |held: &u64| -> (said: bool) ensures said == (*held == second) { *held == second };
    let other = match ordinal_among(&*names, is_second) { Some(other) => other, None => return None };
    assert(!told(names@, is_second, other as u32, true));
    assert(names@.contains_key(one as u32));
    names.insert(other as u32, second);
    let again = ordinal_among(&*names, is_first);
    proof {
        assert(names@.contains_key(one as u32));
        if let Some(again) = again {
            if fresh_among(names@, is_first, again as int) { assert(told(names@, is_first, one as u32, false)); }
            assert(told(names@, is_first, again as u32, true));
            assert(again == one);
        }
    }
    Some((one, other))
}

/// KEYRING-ORDINAL-2: the ordinal keys of a keyring have a lawful order.
proof fn ordinals_are_ordered()
    ensures obeys_cmp::<u32>(),
{
    broadcast use group_laws_cmp;
    reveal(obeys_cmp);
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
    reveal(vstd::laws_cmp::obeys_cmp_ord);
}

/// A name that is kept is written no second time.
fn a_repeated_reservation_keeps_its_ordinal() {
    let named = name_step(Some(true));
    assert(named is Keep);
}

/// An edit that finds itself landed is never refused, and never written twice.
pub fn a_landed_edit_is_kept(same_base: bool) {
    let step = successor_step(true, same_base);
    assert(step is Keep);
}

/// A leaf that another edit changed takes nothing.
pub fn a_moved_leaf_takes_nothing() {
    let step = successor_step(false, false);
    assert(step is Refuse);
}

}
