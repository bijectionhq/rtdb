//! A replacement that answers for what an image names masks every erase whose rows an entry of the source names.

use super::{
    answer::{At, Closure, Named, first_unmasked, held, holds, masked, masks},
    naming::{Says, names, rows_of},
};
use vstd::{array::array_as_slice, prelude::*};

verus! {

/// IMAGE-NAMES-1: whatever the entry is, a closure of the replacement holds each erase whose rows it names. `erase` is what the image
/// says of the entry's own erase.
fn an_answer_covers_every_erase_whose_rows_an_entry_names(says: Says<'_>, erase: Named, closures: &[Closure]) -> (answered: bool)
    requires erase.at == says.own,
    ensures answered ==> forall|at: At| #[trigger] rows_of(says, at) ==> held(closures@, at),
{
    let named = names(says);
    let nothing: [Named; 0] = [];
    let alone = [erase];
    let own = if named.own { array_as_slice(&alone) } else { array_as_slice(&nothing) };
    let missing = first_unmasked(named.masked.as_slice(), own, closures);
    proof {
        if missing is None {
            assert forall|at: At| #[trigger] rows_of(says, at) implies held(closures@, at) by {
                if named.masked@.contains(at) {
                    let i = choose|i: int| 0 <= i < named.masked@.len() && named.masked@[i] == at;
                    assert(held(closures@, named.masked@[i]));
                } else {
                    assert(own@[0] == erase);
                    assert(masked(closures@, own@[0]));
                    let i = choose|i: int| 0 <= i < closures@.len() && masks(#[trigger] closures@[i], erase);
                    assert(holds(closures@[i], at));
                }
            }
        }
    }
    missing.is_none()
}

}
