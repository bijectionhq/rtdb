//! The batch that a version is dated by is the last one at or below it, whichever file holds it.
//!
//! The shipped step keeps the row (`meet`, `of_page`) and chooses the file or page to read (`next`). These laws say why the
//! row that it holds at the end is the last one.

use crate::last_below::{LastBelow, Parts};
use vstd::prelude::*;

verus! {

/// LAST-BELOW-1: `shown[i]` are the keys that the part `i` shows, none above its bound. Where each part was passed over, or
/// has no row that is still wanted, the row held is the last one at or below the target, and none is held only where no part
/// shows one there.
pub(crate) proof fn the_held_row_is_the_last_of_every_part<T, P>(last: LastBelow<T>, parts: Parts<P>, shown: Seq<Set<u128>>)
    requires
        shown.len() == parts.parts@.len(),
        forall|i: int, key: u128| 0 <= i < shown.len() && #[trigger] shown[i].contains(key) ==> key <= parts.parts@[i].0,
        forall|i: int, key: u128| 0 <= i < shown.len() && #[trigger] shown[i].contains(key)
            ==> last.settled(parts.parts@[i].0) || !last.wanted(key),
    ensures
        forall|i: int, key: u128| 0 <= i < shown.len() && #[trigger] shown[i].contains(key) && key <= last.target
            ==> (last.best matches Some(held) && key <= held.0),
{
}

/// LAST-BELOW-2: what the search decided stays decided. A row that was not wanted and a part that was passed over cannot come
/// back into question when it meets more rows, so each part and row is looked at once.
pub(crate) proof fn what_is_decided_stays_decided<T>(last: LastBelow<T>, then: LastBelow<T>, later: LastBelow<T>)
    requires last.goes_on(then), then.goes_on(later),
    ensures
        last.goes_on(later),
        forall|key: u128| !#[trigger] last.wanted(key) ==> !later.wanted(key),
        forall|upper: u128| #[trigger] last.settled(upper) ==> later.settled(upper),
{
}

}
