//! What one stretch of a bound's timeline adds: how far the bounded quantity has moved at its end, and the furthest it stands
//! above its start at any change point inside it.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A nonempty run of change points, summarized.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Span {
    /// How many change points the run holds.
    pub points: u64,
    /// The sum of the run's changes.
    pub net: i128,
    /// The greatest sum of a nonempty prefix of the run.
    pub high: i128,
}

#[cfg(verus_keep_ghost)]
verus! {
    #[verifier::opaque]
    pub open spec fn net(changes: Seq<int>) -> int
        decreases changes.len()
    {
        if changes.len() == 0 { 0 } else { net(changes.drop_last()) + changes.last() }
    }

    #[verifier::opaque]
    pub open spec fn high(changes: Seq<int>) -> int
        decreases changes.len()
    {
        if changes.len() <= 1 { net(changes) } else {
            let earlier = high(changes.drop_last());
            if earlier >= net(changes) { earlier } else { net(changes) }
        }
    }

    impl Span {
        pub open spec fn of(self, changes: Seq<int>) -> bool {
            &&& changes.len() > 0
            &&& self.points == changes.len()
            &&& self.net == net(changes)
            &&& self.high == high(changes)
        }
    }

    /// Summaries of adjacent runs determine the summary of the joined run.
    pub(crate) proof fn joined(left: Seq<int>, right: Seq<int>)
        requires left.len() > 0, right.len() > 0,
        ensures
            net(left + right) == net(left) + net(right),
            high(left + right) == if high(left) >= net(left) + high(right) { high(left) } else { net(left) + high(right) },
        decreases right.len(),
    {
        reveal(net);
        reveal(high);
        let both = left + right;
        let (fewer, last) = (right.drop_last(), right.last());
        assert(both.last() == last);
        assert(both.drop_last() =~= left + fewer);
        if right.len() == 1 {
            assert(fewer =~= Seq::<int>::empty());
            assert(left + fewer =~= left);
            assert(net(fewer) == 0);
            assert(net(right) == last);
            assert(net(both) == net(left) + last);
        } else {
            joined(left, fewer);
            assert(net(both) == net(left + fewer) + last);
            assert(net(right) == net(fewer) + last);
        }
    }

    /// `high` is reached at a prefix, and no prefix passes it.
    pub(crate) proof fn highest(changes: Seq<int>)
        requires changes.len() > 0,
        ensures
            forall|n: int| 0 < n <= changes.len() ==> net(#[trigger] changes.take(n)) <= high(changes),
            exists|n: int| 0 < n <= changes.len() && net(#[trigger] changes.take(n)) == high(changes),
        decreases changes.len(),
    {
        reveal(high);
        let len = changes.len() as int;
        assert(changes.take(len) =~= changes);
        if len > 1 {
            let earlier = changes.drop_last();
            highest(earlier);
            assert forall|n: int| 0 < n < len implies #[trigger] changes.take(n) == earlier.take(n) by {
                assert(changes.take(n) =~= earlier.take(n));
            }
            assert forall|n: int| 0 < n <= len implies net(#[trigger] changes.take(n)) <= high(changes) by {
                if n < len { assert(net(earlier.take(n)) <= high(earlier)); }
            }
            if high(earlier) >= net(changes) {
                let n = choose|n: int| 0 < n <= earlier.len() && net(#[trigger] earlier.take(n)) == high(earlier);
                assert(net(changes.take(n)) == high(changes));
            } else {
                assert(net(changes.take(len)) == high(changes));
            }
        } else {
            assert forall|n: int| 0 < n <= len implies net(#[trigger] changes.take(n)) <= high(changes) by { assert(n == len); }
            assert(net(changes.take(len)) == high(changes));
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Span {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.of(seq![change as int])))]
    pub(crate) fn one(change: i128) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
            let changes = seq![change as int];
            assert(changes.drop_last() =~= Seq::<int>::empty());
            assert(net(changes.drop_last()) == 0) by { reveal(net); }
            assert(changes.last() == change);
            assert(net(changes) == change) by { reveal(net); }
            assert(high(changes) == change) by { reveal(high); }
        }
        Self { points: 1, net: change, high: change }
    }

    /// The summary of this run followed by `next`. `None` refuses a sum past its type.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out matches Some(both) ==> forall|left: Seq<int>, right: Seq<int>|
            #[trigger] self.of(left) && #[trigger] next.of(right) ==> both.of(left + right),
        out is Some <==> self.points + next.points <= u64::MAX && i128::MIN <= self.net + next.net <= i128::MAX
            && i128::MIN <= self.net + next.high <= i128::MAX,
        out matches Some(both) ==> both.points == self.points + next.points && both.net == self.net + next.net
            && both.high == if self.high >= self.net + next.high { self.high as int } else { self.net + next.high },
    ))]
    pub fn then(self, next: Self) -> Option<Self> {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|left: Seq<int>, right: Seq<int>| #[trigger] self.of(left) && #[trigger] next.of(right) implies
                net(left + right) == net(left) + net(right)
                && high(left + right) == if high(left) >= net(left) + high(right) { high(left) } else { net(left) + high(right) } by {
                joined(left, right);
            }
        }
        let points = self.points.checked_add(next.points)?;
        let net = self.net.checked_add(next.net)?;
        let later = self.net.checked_add(next.high)?;
        let high = if self.high >= later { self.high } else { later };
        Some(Self { points, net, high })
    }
}

/// What the maximum leaves at an instant the quantity stands at `level`, when a rise of `rise` there passes it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(None) ==> level + rise <= max,
        out matches Some(Some(headroom)) ==> level + rise > max
            && headroom == (if level >= max { 0 } else if max - level > u64::MAX { u64::MAX as int } else { max - level }),
))]
pub fn passes(level: i128, rise: i128, max: u64) -> Option<Option<u64>> {
    let limit = i128::from(max);
    if level.checked_add(rise)? <= limit { return Some(None); }
    if level >= limit { return Some(Some(0)); }
    let left = limit.checked_sub(level)?;
    Some(Some(if left > i128::from(u64::MAX) { u64::MAX } else { left as u64 }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn joined_spans_agree_with_the_whole_run() {
        let changes = [3i128, -5, 4, 4, -1, -9, 2];
        for cut in 1..changes.len() {
            let of = |run: &[i128]| run[1..].iter().fold(Span::one(run[0]), |span, change| span.then(Span::one(*change)).unwrap());
            assert_eq!(of(&changes[..cut]).then(of(&changes[cut..])), Some(of(&changes)));
        }
        assert_eq!(Span::one(-4), Span { points: 1, net: -4, high: -4 }, "a run that only falls stands below its start");
        assert_eq!(Span::one(i128::MAX).then(Span::one(1)), None);
    }

    #[test]
    fn a_rise_passes_only_above_the_maximum() {
        assert_eq!((passes(4, 1, 5), passes(4, 2, 5), passes(5, 1, 5), passes(9, 1, 5)),
            (Some(None), Some(Some(1)), Some(Some(0)), Some(Some(0))));
        assert_eq!(passes(-2, 8, 5), Some(Some(7)));
    }
}
