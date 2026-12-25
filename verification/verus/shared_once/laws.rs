// What a read context relies on (`rtdb_blob::io_region`).
use crate::shared::{Known, compares, holds, joined, once_each, shares};
use vstd::prelude::*;

verus! {

/// Overlaying a source with one whose slots it holds already leaves its slots as they are.
fn joining_what_is_held_adds_nothing<T: Known, Same: Fn(&T, &T) -> bool, Share: Fn(&T) -> T>(
    kept: Vec<T>, more: &[T], same: Same, share: Share,
)
    requires compares(same), shares(share), once_each(kept@), forall|thing: int| #[trigger] holds(more@, thing) ==> holds(kept@, thing),
{
    let ghost before = kept@;
    let out = joined(kept, more, same, share);
    proof {
        if before.len() < out@.len() {
            let extra = out@[before.len() as int].leads_to();
            assert(holds(out@, extra));
            if holds(before, extra) {
                let i = choose|i: int| 0 <= i < before.len() && (#[trigger] before[i]).leads_to() == extra;
                assert(out@[i] == before[i]);
            }
        }
        assert(out@ =~= before);
    }
}

/// A nested view keeps every owner of the view around it and of the view inside.
fn the_owners_of_both_views_stay_held<T: Known, Same: Fn(&T, &T) -> bool, Share: Fn(&T) -> T>(
    outer: Vec<T>, inner: &[T], at: usize, same: Same, share: Share,
)
    requires compares(same), shares(share), at < inner@.len(),
{
    let ghost owner = inner@[at as int].leads_to();
    let ghost before = outer@;
    let out = joined(outer, inner, same, share);
    proof {
        assert(holds(inner@, owner));
        assert(before.len() > 0 ==> out@[0] == before[0]);
        assert(holds(out@, owner));
    }
}

}
