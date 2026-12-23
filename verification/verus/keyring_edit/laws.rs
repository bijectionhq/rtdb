// What a run of edits leaves in a keyring (`rtdb_keys` `UnitKeyrings`).
use crate::edit_step::{name_step, next_ordinal, successor_step};
use vstd::prelude::*;

verus! {

/// Over any run of new objects, each takes an ordinal greater than every one that has a name, so no two share one.
pub fn each_new_object_takes_a_greater_ordinal(first: Option<u32>, objects: usize) -> (out: Vec<u16>)
    ensures
        forall |i: int| 0 <= i < out@.len() && first is Some ==> first->0 < #[trigger] out@[i],
        forall |i: int, j: int| 0 <= i < j < out@.len() ==> #[trigger] out@[i] < #[trigger] out@[j],
{
    let mut greatest = first;
    let mut given: Vec<u16> = Vec::new();
    let mut left = objects;
    while left > 0
        invariant
            first is Some ==> greatest is Some && first->0 <= greatest->0,
            forall |i: int| 0 <= i < given@.len() ==> greatest is Some && #[trigger] given@[i] <= greatest->0,
            forall |i: int| 0 <= i < given@.len() && first is Some ==> first->0 < #[trigger] given@[i],
            forall |i: int, j: int| 0 <= i < j < given@.len() ==> #[trigger] given@[i] < #[trigger] given@[j],
        decreases left,
    {
        match next_ordinal(None, greatest) {
            Some(ordinal) => {
                given.push(ordinal);
                greatest = Some(ordinal as u32);
            }
            None => { return given; }
        }
        left = left - 1;
    }
    given
}

/// A reservation that is asked again answers the ordinal that it got.
pub fn a_repeated_reservation_keeps_its_ordinal(greatest: Option<u32>, later: Option<u32>) {
    if let Some(ordinal) = next_ordinal(None, greatest) {
        let again = next_ordinal(Some(ordinal as u32), later);
        assert(again == Some(ordinal));
        let named = name_step(Some(true));
        assert(named is Keep);
    }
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
