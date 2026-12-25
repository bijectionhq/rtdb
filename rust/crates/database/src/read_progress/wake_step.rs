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
pub trait Remaining<T> {}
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
pub trait Walk<T>: Remaining<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        None => old(self).left().len() == 0 && final(self).left() == old(self).left(),
        Some(item) => old(self).left().len() > 0 && item == old(self).left()[0]
            && final(self).left() == old(self).left().drop_first(),
    }))]
    fn onward(&mut self) -> Option<T>;
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
mod believed {
    use super::Walk;

    #[cfg(all(verus_keep_ghost, feature = "verus"))]
    vstd::prelude::verus! {
        #[verifier::external]
        impl<T, W> super::Remaining<T> for W {
            open spec fn left(&self) -> vstd::seq::Seq<T> { vstd::seq::Seq::empty() }
        }
    }

    impl<I: Iterator> Walk<I::Item> for I {
        fn onward(&mut self) -> Option<I::Item> { self.next() }
    }
}

/// Whether an item of the walk wakes the feed. It says no only after every item was asked.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|item: &T| #[trigger] wakes.requires((item,)),
    ensures
        out ==> exists|i: int| 0 <= i < walk.left().len() && wakes.ensures((&#[trigger] walk.left()[i],), true),
        !out ==> forall|i: int| 0 <= i < walk.left().len() ==> wakes.ensures((&#[trigger] walk.left()[i],), false),
))]
pub fn any_wakes<T, W: Walk<T>, F: Fn(&T) -> bool>(walk: W, wakes: F) -> bool {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = walk.left();
        let ghost mut at: int = 0;
    }
    let mut cursor = walk;
    #[cfg(verus_keep_ghost)]
    proof! { assert(all.skip(0) =~= all); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= at <= all.len(), all == walk.left(), cursor.left() == all.skip(at),
            forall|item: &T| #[trigger] wakes.requires((item,)),
            forall|i: int| 0 <= i < at ==> wakes.ensures((&#[trigger] all[i],), false),
        ensures
            at == all.len(),
        decreases all.len() - at,
    ))]
    while let Some(item) = cursor.onward() {
        #[cfg(verus_keep_ghost)]
        proof! { assert(item == all[at]); }
        if wakes(&item) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(0 <= at < walk.left().len() && walk.left()[at] == item && wakes.ensures((&walk.left()[at],), true)); }
            return true;
        }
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
pub fn woken<T, W: Walk<T>, F: Fn(&T) -> bool>(look: Look, walk: W, wakes: F) -> bool {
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
    fn the_last_touch_wakes_as_the_first_does() {
        for wakes in 1..=3 { assert!(woken(Look::Addresses, [1, 2, 3].into_iter(), |touch| *touch == wakes)); }
        assert!(!woken(Look::Addresses, [1, 2, 3].into_iter(), |touch| *touch == 4));
        assert!(!woken(Look::Nothing, [1].into_iter(), |_| true));
        assert!(woken(Look::Judge, [1; 0].into_iter(), |_| false));
    }
}
