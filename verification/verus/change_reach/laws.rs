//! What a guard's seek of the change index returns.

use super::index_key::{ordered_spec, KeyRange};
use super::posting::{changes_key_spec, position_spec};
use super::reach::{changed_after, family_entries, member, reaches};
use vstd::prelude::*;

verus! {

/// CHANGE-REACH-1: the ranges sought for a place and for a family hold the change entry of every batch after the basis
/// that wrote a row there. `RTDB.Core.ChangePosting.batch_posts_each` says every put, delete and erase posts one.
fn a_guards_ranges_hold_every_later_change(place: &[u8], family: &[u8], since: u64) -> (out: (KeyRange, KeyRange))
    ensures
        forall|position: u64, id: Seq<u8>| position > since
            ==> #[trigger] reaches(out.0, changes_key_spec(place@, position, id)),
        forall|held: Seq<u8>, position: u64, id: Seq<u8>| member(family@, held)
            ==> #[trigger] reaches(out.1, changes_key_spec(held, position, id)),
{
    let at = changed_after(place, since);
    let under = family_entries(family);
    proof {
        assert forall|held: Seq<u8>, position: u64, id: Seq<u8>| member(family@, held)
            implies #[trigger] reaches(under, changes_key_spec(held, position, id)) by {
            let tail = position_spec(position as nat) + id;
            assert(changes_key_spec(held, position, id) =~= ordered_spec(held) + tail);
        }
    }
    (at, under)
}

}
