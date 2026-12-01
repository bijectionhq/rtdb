#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn exact_successor(positions: Set<u64>, after: u64, next: Option<u64>) -> bool {
        match next {
            None => forall|p: u64| #[trigger] positions.contains(p) ==> p <= after,
            Some(p) => after < p && positions.contains(p)
                && (forall|q: u64| #[trigger] positions.contains(q) && after < q ==> p <= q),
        }
    }

    pub open spec fn least(positions: Set<u64>, next: Option<u64>) -> bool {
        match next {
            None => positions.is_empty(),
            Some(p) => positions.contains(p)
                && (forall|q: u64| #[trigger] positions.contains(q) ==> p <= q),
        }
    }
    pub(super) trait LaterPositions: Sized {
        spec fn contents(&self) -> Set<u64>;

        fn empty() -> (out: Self)
            ensures out.contents().is_empty();

        fn add(&mut self, position: u64)
            ensures final(self).contents() == old(self).contents().insert(position);

        fn discard(&mut self, position: u64)
            ensures final(self).contents() == old(self).contents().remove(position);

        fn take_minimum(&mut self) -> (out: Option<u64>)
            ensures least(old(self).contents(), out),
                final(self).contents() == match out {
                    Some(position) => old(self).contents().remove(position),
                    None => old(self).contents(),
                };

        fn successor(&self, after: u64) -> (out: Option<u64>)
            ensures exact_successor(self.contents(), after, out);
    }

    impl<S: LaterPositions> Positions<S> {
        pub closed spec fn contents(&self) -> Set<u64> {
            self.later.contents().insert(self.first)
        }

        pub closed spec fn ordered(&self) -> bool {
            forall|p: u64| #[trigger] self.later.contents().contains(p) ==> self.first < p
        }
    }
}

#[cfg(not(verus_keep_ghost))]
pub(super) trait LaterPositions: Sized {
    fn empty() -> Self;
    fn add(&mut self, position: u64);
    fn discard(&mut self, position: u64);
    fn take_minimum(&mut self) -> Option<u64>;
    fn successor(&self, after: u64) -> Option<u64>;
}

#[cfg_attr(not(verus_keep_ghost), derive(Clone))]
pub(super) struct Positions<S> {
    first: u64,
    later: S,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.ordered(), out.contents() == Set::empty().insert(first),
))]
pub(super) fn singleton<S: LaterPositions>(first: u64) -> Positions<S> {
    Positions { first, later: S::empty() }
}

impl<S: LaterPositions> Positions<S> {
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).ordered(),
        ensures final(self).ordered(), final(self).contents() == old(self).contents().insert(position),
    ))]
    pub(super) fn record(&mut self, position: u64) {
        if position < self.first {
            self.later.add(self.first);
            self.first = position;
        } else if position > self.first {
            self.later.add(position);
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(keep =>
        requires old(self).ordered(),
        ensures
            keep == !old(self).contents().remove(position).is_empty(),
            keep ==> final(self).ordered() && final(self).contents() == old(self).contents().remove(position),
    ))]
    pub(super) fn forget(&mut self, position: u64) -> bool {
        if position == self.first {
            let Some(next) = self.later.take_minimum() else { return false };
            self.first = next;
        } else if position > self.first {
            self.later.discard(position);
        }
        true
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.ordered(),
        ensures exact_successor(self.contents(), after, out),
    ))]
    pub(super) fn first_after(&self, after: u64) -> Option<u64> {
        if self.first > after {
            Some(self.first)
        } else {
            self.later.successor(after)
        }
    }
}
