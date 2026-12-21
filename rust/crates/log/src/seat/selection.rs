#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) type Base<T> = spec_fn(T) -> u64;
}

/// Search the fixed stand from newest to oldest. A fenced segment ends
/// immediately before its own successor, even when a later segment is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(project): Ghost<Base<T>>
    requires
        forall |entry: &T| #[trigger] base.requires((entry,)),
        forall |entry: &T, n: u64| #[trigger] base.ensures((entry,), n) ==> n == project(*entry),
    ensures
        (out is None) <==> (
            at < project(*active) &&
            forall |i: int| 0 <= i < tail@.len() ==> at < project(#[trigger] tail@[i])
        ),
        out matches Some((chosen, end)) ==> (
            project(*chosen) <= at &&
            match end {
                None => *chosen == *active,
                Some(last) => at <= last < u64::MAX && at < project(*active) &&
                    exists |i: int| 0 <= i < tail@.len() && #[trigger] tail@[i] == *chosen &&
                        last + 1 == (if i + 1 == tail@.len() { project(*active) } else { project(tail@[i + 1]) }) &&
                        forall |j: int| i < j < tail@.len() ==> at < project(#[trigger] tail@[j]),
            }
        ),
))]
pub(super) fn select<'a, T, F: Fn(&T) -> u64>(
    at: u64, active: &'a T, tail: &'a [T], base: F,
) -> Option<(&'a T, Option<u64>)> {
    let mut next = base(active);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(base.ensures((active,), next));
        assert(next == project(*active));
    }
    if next <= at { return Some((active, None)); }
    let mut i = tail.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= tail@.len(),
            at < project(*active),
            at < next,
            next == if i == tail@.len() { project(*active) } else { project(tail@[i as int]) },
            forall |j: int| i <= j < tail@.len() ==> at < project(#[trigger] tail@[j]),
            forall |entry: &T| #[trigger] base.requires((entry,)),
            forall |entry: &T, n: u64| #[trigger] base.ensures((entry,), n) ==> n == project(*entry),
        decreases i,
    ))]
    while i != 0 {
        i -= 1;
        let candidate = &tail[i];
        let start = base(candidate);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(base.ensures((candidate,), start));
            assert(start == project(*candidate));
        }
        if start <= at { return Some((candidate, Some(next - 1))); }
        next = start;
    }
    None
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn newest_segment_uses_its_immediate_successor_after_empty_rolls() {
    let active = (u64::MAX, 4);
    let tail = [(2, 0), (5, 1), (5, 2), (9, 3)];
    let at = |position| select(position, &active, &tail, |segment| segment.0);
    assert_eq!(at(1), None);
    assert_eq!(at(2), Some((&tail[0], Some(4))));
    assert_eq!(at(5), Some((&tail[2], Some(8))));
    assert_eq!(at(u64::MAX - 1), Some((&tail[3], Some(u64::MAX - 1))));
    assert_eq!(at(u64::MAX), Some((&active, None)));
}
