//! Whether what was written since a feed last looked wakes it.
//!
//! A feed that waits is asked again only after the next commit. So one touch that is passed over here is a change that its
//! reader hears of late or never, without an error. Every touch of the window is asked, from whichever record it comes, until
//! one wakes the feed. Verus area `feed_watch`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::iter::IteratorSpec};

use super::watched::Look;

/// Whether an item of the walk wakes the feed. It says no only after every item was asked.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        walk.obeys_prophetic_iter_laws(), walk.decrease() is Some,
        forall|item: &T| #[trigger] wakes.requires((item,)),
    ensures
        out ==> exists|i: int| 0 <= i < walk.remaining().len() && wakes.ensures((&#[trigger] walk.remaining()[i],), true),
        !out ==> forall|i: int| 0 <= i < walk.remaining().len() ==> wakes.ensures((&#[trigger] walk.remaining()[i],), false),
))]
pub fn any_wakes<T, W: Iterator<Item = T>, F: Fn(&T) -> bool>(walk: W, wakes: F) -> bool {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = IteratorSpec::remaining(&walk);
        let ghost mut at: int = 0;
    }
    let mut cursor = walk;
    #[cfg(verus_keep_ghost)]
    proof! { assert(all.skip(0) =~= all); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= at <= all.len(), all == walk.remaining(), IteratorSpec::remaining(&cursor) == all.skip(at),
            IteratorSpec::obeys_prophetic_iter_laws(&cursor),
            IteratorSpec::decrease(&cursor) is Some,
            forall|item: &T| #[trigger] wakes.requires((item,)),
            forall|i: int| 0 <= i < at ==> wakes.ensures((&#[trigger] all[i],), false),
        ensures
            at == all.len(),
        decreases IteratorSpec::decrease(&cursor)->Some_0,
    ))]
    while let Some(item) = cursor.next() {
        #[cfg(verus_keep_ghost)]
        proof! { assert(item == all[at]); }
        if wakes(&item) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(0 <= at < walk.remaining().len() && walk.remaining()[at] == item && wakes.ensures((&walk.remaining()[at],), true)); }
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
    requires
        walk.obeys_prophetic_iter_laws(), walk.decrease() is Some,
        forall|item: &T| #[trigger] wakes.requires((item,)),
    ensures
        look is Nothing ==> !out,
        look is Judge ==> out,
        look is Addresses && !out ==>
            forall|i: int| 0 <= i < walk.remaining().len() ==> wakes.ensures((&#[trigger] walk.remaining()[i],), false),
        look is Addresses && out ==>
            exists|i: int| 0 <= i < walk.remaining().len() && wakes.ensures((&#[trigger] walk.remaining()[i],), true),
))]
pub fn woken<T, W: Iterator<Item = T>, F: Fn(&T) -> bool>(look: Look, walk: W, wakes: F) -> bool {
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
    fn a_match_stops_before_the_next_touch() {
        let mut touches = [1, 2, 3].into_iter();
        assert!(any_wakes(&mut touches, |touch| *touch == 2));
        assert_eq!(touches.next(), Some(3));
    }

    #[test]
    fn the_last_touch_wakes_as_the_first_does() {
        for wakes in 1..=3 { assert!(woken(Look::Addresses, [1, 2, 3].into_iter(), |touch| *touch == wakes)); }
        assert!(!woken(Look::Addresses, [1, 2, 3].into_iter(), |touch| *touch == 4));
        assert!(!woken(Look::Nothing, [1].into_iter(), |_| true));
        assert!(woken(Look::Judge, [1; 0].into_iter(), |_| false));
    }
}
