//! Whether what was written since a feed last looked wakes it.
//!
//! A feed that waits is asked again only after the next commit. So one touch that is passed over here is a change that its
//! reader hears of late or never, without an error. Every touch of the window is asked, from whichever record it comes, until
//! one wakes the feed. Verus area `feed_watch`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::watched::Look;

/// What a walk still holds is a matter of its proof.
#[cfg(not(verus_keep_ghost))]
pub(super) trait Remaining<T> {}
#[cfg(not(verus_keep_ghost))]
impl<T, W> Remaining<T> for W {}

#[cfg(verus_keep_ghost)]
verus! {

/// The items that a walk has not given yet, in its order.
pub trait Remaining<T> {
    spec fn left(&self) -> Seq<T>;
}

}

/// Gives its items one by one, each once.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) trait Walk<T>: Remaining<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        None => old(self).left().len() == 0 && final(self).left() == old(self).left(),
        Some(item) => old(self).left().len() > 0 && item == old(self).left()[0]
            && final(self).left() == old(self).left().drop_first(),
    }))]
    fn onward(&mut self) -> Option<T>;
}

#[cfg(not(verus_keep_ghost))]
impl<I: Iterator> Walk<I::Item> for I {
    fn onward(&mut self) -> Option<I::Item> { self.next() }
}

/// The first and the last version above `after` and not above `through`, if there is one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> through <= after,
    out matches Some((first, last)) ==>
        first <= last && forall|version: u64| #![auto] first <= version <= last <==> after < version <= through,
))]
pub(super) fn window(after: u64, through: u64) -> Option<(u64, u64)> {
    if through <= after { None } else { Some((after + 1, through)) }
}

/// Whether an item of the walk wakes the feed. It says no only after every item was asked.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|item: &T| #[trigger] wakes.requires((item,)),
    ensures
        out ==> exists|i: int| 0 <= i < walk.left().len() && wakes.ensures((&#[trigger] walk.left()[i],), true),
        !out ==> forall|i: int| 0 <= i < walk.left().len() ==> wakes.ensures((&#[trigger] walk.left()[i],), false),
))]
pub(super) fn any_wakes<T, W: Walk<T>, F: Fn(&T) -> bool>(walk: W, wakes: F) -> bool {
    let mut walk = walk;
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = walk.left();
        let ghost mut at: int = 0;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(all.skip(0) =~= all); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= at <= all.len(), walk.left() == all.skip(at),
            forall|item: &T| #[trigger] wakes.requires((item,)),
            forall|i: int| 0 <= i < at ==> wakes.ensures((&#[trigger] all[i],), false),
        ensures
            at == all.len(),
        decreases all.len() - at,
    ))]
    while let Some(item) = walk.onward() {
        #[cfg(verus_keep_ghost)]
        proof! { assert(item == all[at]); }
        if wakes(&item) { return true; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.skip(at).drop_first() =~= all.skip(at + 1));
            at = at + 1;
        }
    }
    false
}

/// Whether the feed wakes. Where the touches can miss a change, the page has to judge.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|item: &T| #[trigger] wakes.requires((item,)),
    ensures
        look is Nothing ==> !out,
        look is Judge ==> out,
        look is Addresses && !out ==>
            forall|i: int| 0 <= i < walk.left().len() ==> wakes.ensures((&#[trigger] walk.left()[i],), false),
        look is Addresses && out ==>
            exists|i: int| 0 <= i < walk.left().len() && wakes.ensures((&#[trigger] walk.left()[i],), true),
))]
pub(super) fn woken<T, W: Walk<T>, F: Fn(&T) -> bool>(look: Look, walk: W, wakes: F) -> bool {
    match look {
        Look::Nothing => false,
        Look::Judge => true,
        Look::Addresses => any_wakes(walk, wakes),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_window_ends_at_its_last_version_and_leaves_out_its_first_bound() {
        assert_eq!(window(4, 7), Some((5, 7)));
        assert_eq!(window(6, 7), Some((7, 7)));
        assert_eq!(window(7, 7), None);
        assert_eq!(window(u64::MAX, u64::MAX), None);
    }

    #[test]
    fn the_last_touch_wakes_as_the_first_does() {
        for wakes in 1..=3 { assert!(woken(Look::Addresses, [1, 2, 3].into_iter(), |touch| *touch == wakes)); }
        assert!(!woken(Look::Addresses, [1, 2, 3].into_iter(), |touch| *touch == 4));
        assert!(!woken(Look::Nothing, [1].into_iter(), |_| true));
        assert!(woken(Look::Judge, [1; 0].into_iter(), |_| false));
    }
}
