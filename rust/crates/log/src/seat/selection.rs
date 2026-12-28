#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: packet_path = RTDB.Log.PacketPath.rollVisits
pub(super) open spec fn roll_visits(between: nat) -> nat {
    between + 1
}

pub(super) type Base<T> = spec_fn(T) -> u64;
pub(super) type Link<T> = spec_fn(T) -> Option<(u128, u128)>;

pub(super) open spec fn bases<T, F: Fn(&T) -> u64>(base: F, project: Base<T>) -> bool {
    forall |entry: &T, n: u64| #[trigger] base.ensures((entry,), n) ==> n == project(*entry)
}

pub(super) open spec fn links<T, F: Fn(&T) -> Option<(u128, u128)>>(link: F, project: Link<T>) -> bool {
    forall |entry: &T, pair: Option<(u128, u128)>|
        #[trigger] link.ensures((entry,), pair) ==> pair == project(*entry)
}

pub(super) open spec fn edge<T>(active: T, tail: Seq<T>, link: Link<T>, i: int) -> Option<(u128, u128)> {
    if i == tail.len() { link(active) } else { link(tail[i]) }
}

pub(super) open spec fn connected<T>(from: u128, active: T, tail: Seq<T>, link: Link<T>, j: int) -> bool {
    &&& link(tail[j]) is Some
    &&& link(tail[j]).unwrap().0 != from
    &&& link(tail[j]).unwrap().0 == edge(active, tail, link, j + 1).unwrap().1
}

pub(super) open spec fn path<T>(from: u128, active: T, tail: Seq<T>, link: Link<T>, start: int) -> bool {
    &&& 0 <= start <= tail.len()
    &&& link(active) is Some
    &&& edge(active, tail, link, start) is Some
    &&& edge(active, tail, link, start).unwrap().1 == from
    &&& forall |j: int| start <= j < tail.len() ==> #[trigger] connected(from, active, tail, link, j)
}

pub(super) proof fn unique<T>(from: u128, active: T, tail: Seq<T>, link: Link<T>, i: int, j: int)
    requires path(from, active, tail, link, i), path(from, active, tail, link, j),
    ensures i == j,
{
    if i < j {
        assert(connected(from, active, tail, link, j - 1));
    } else if j < i {
        assert(connected(from, active, tail, link, i - 1));
    }
}
}

/// Walk owned predecessor links back to `from`. The two endpoints are
/// excluded, so a direct roll has an empty slice. The first intervening
/// segment can still certify a predecessor that has left the read tail.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall |entry: &T| #[trigger] link.requires((entry,)),
        exists |project: Link<T>| #[trigger] links(link, project),
    ensures
        1 <= final(visited)@ <= tail@.len() + 1,
        out matches Some(between) ==> final(visited)@ == roll_visits(between@.len()),
        forall |project: Link<T>| #[trigger] links(link, project) ==> {
            &&& (out is Some) <==> (exists |i: int| #[trigger] path(from, *active, tail@, project, i))
            &&& forall |i: int| #[trigger] path(from, *active, tail@, project, i) ==>
                out is Some && out.unwrap()@ == tail@.subrange(i, tail@.len() as int)
            &&& out matches Some(between) ==> exists |i: int|
                #[trigger] path(from, *active, tail@, project, i)
                    && between@ == tail@.subrange(i, tail@.len() as int)
        },
))]
pub(super) fn between<'a, T, F: Fn(&T) -> Option<(u128, u128)>>(
    from: u128, active: &T, tail: &'a [T], link: F,
    #[cfg(verus_keep_ghost)] visited: &mut Ghost<nat>,
) -> Option<&'a [T]> {
    let first = link(active);
    #[cfg(verus_keep_ghost)]
    proof! {
        *visited = Ghost(1nat);
        assert(link.ensures((active,), first));
        assert forall |project: Link<T>| #[trigger] links(link, project) implies first == project(*active) by {}
    }
    let (_, mut wanted) = first?;
    let mut i = tail.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= tail@.len(),
            visited@ + i == tail@.len() + 1,
            forall |entry: &T| #[trigger] link.requires((entry,)),
            forall |project: Link<T>| #[trigger] links(link, project) ==> {
                &&& project(*active) is Some
                &&& edge(*active, tail@, project, i as int) is Some
                &&& edge(*active, tail@, project, i as int).unwrap().1 == wanted
                &&& forall |j: int| i <= j < tail@.len() ==>
                    #[trigger] connected(from, *active, tail@, project, j)
            },
        decreases i,
    ))]
    while wanted != from {
        let next = if i == 0 { None } else {
            let entry = &tail[i - 1];
            let value = link(entry);
            #[cfg(verus_keep_ghost)]
            proof! { *visited = Ghost(visited@ + 1); }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(link.ensures((entry,), value));
                assert forall |project: Link<T>| #[trigger] links(link, project) implies value == project(*entry) by {}
            }
            value
        };
        match next {
            Some((id, parent)) if id == wanted => {
                i -= 1;
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall |project: Link<T>| #[trigger] links(link, project) implies
                        connected(from, *active, tail@, project, i as int) by {}
                }
                wanted = parent;
            }
            _ => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall |project: Link<T>| #[trigger] links(link, project) implies
                        !(exists |k: int| #[trigger] path(from, *active, tail@, project, k)) by {
                        assert forall |k: int| !(#[trigger] path(from, *active, tail@, project, k)) by {
                            if path(from, *active, tail@, project, k) {
                                if k < i {
                                    assert(connected(from, *active, tail@, project, i - 1));
                                } else if k > i {
                                    assert(connected(from, *active, tail@, project, k - 1));
                                }
                            }
                        }
                    }
                }
                return None;
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall |project: Link<T>| #[trigger] links(link, project) implies {
            &&& path(from, *active, tail@, project, i as int)
            &&& forall |j: int| #[trigger] path(from, *active, tail@, project, j) ==> i == j
        } by {
            assert(path(from, *active, tail@, project, i as int));
            assert forall |j: int| #[trigger] path(from, *active, tail@, project, j) implies i == j by {
                unique(from, *active, tail@, project, i as int, j);
            }
        }
    }
    Some(tail.split_at(i).1)
}

/// Search the fixed stand from newest to oldest. A fenced segment ends
/// immediately before its own successor, even when a later segment is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall |entry: &T| #[trigger] base.requires((entry,)),
        exists |project: Base<T>| #[trigger] bases(base, project),
    ensures forall |project: Base<T>| #[trigger] bases(base, project) ==> {
        &&& (out is None) <==> (
            at < project(*active) &&
            forall |i: int| 0 <= i < tail@.len() ==> at < project(#[trigger] tail@[i])
        )
        &&& out matches Some((chosen, end)) ==> (
            project(*chosen) <= at &&
            match end {
                None => *chosen == *active,
                Some(last) => at <= last < u64::MAX && at < project(*active) &&
                    exists |i: int| 0 <= i < tail@.len() && #[trigger] tail@[i] == *chosen &&
                        last + 1 == (if i + 1 == tail@.len() { project(*active) } else { project(tail@[i + 1]) }) &&
                        forall |j: int| i < j < tail@.len() ==> at < project(#[trigger] tail@[j]),
            }
        )
    },
))]
pub(super) fn select<'a, T, F: Fn(&T) -> u64>(
    at: u64, active: &'a T, tail: &'a [T], base: F,
) -> Option<(&'a T, Option<u64>)> {
    let mut next = base(active);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(base.ensures((active,), next));
        assert forall |project: Base<T>| #[trigger] bases(base, project) implies next == project(*active) by {}
    }
    if next <= at { return Some((active, None)); }
    let mut i = tail.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= tail@.len(),
            at < next,
            forall |entry: &T| #[trigger] base.requires((entry,)),
            forall |project: Base<T>| #[trigger] bases(base, project) ==> {
                &&& at < project(*active)
                &&& next == if i == tail@.len() { project(*active) } else { project(tail@[i as int]) }
                &&& forall |j: int| i <= j < tail@.len() ==> at < project(#[trigger] tail@[j])
            },
        decreases i,
    ))]
    while i != 0 {
        i -= 1;
        let candidate = &tail[i];
        let start = base(candidate);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(base.ensures((candidate,), start));
            assert forall |project: Base<T>| #[trigger] bases(base, project) implies start == project(*candidate) by {}
        }
        if start <= at { return Some((candidate, Some(next - 1))); }
        next = start;
    }
    None
}

/// How a seat answers for the end of a segment it rolled off.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PriorRoll {
    /// The end its own roll off the segment recovered.
    Ended(u64),
    /// The segment is the seat's own, but it no longer holds the roll that ended it.
    Unknown,
    /// A fence reached the seat, or the segment is not the seat's.
    Fenced,
}

/// A seat that saw a fence answers fenced before anything else: no end it recovered stands once another writer may have
/// sealed past it. Otherwise it answers the end its own roll recovered while it holds that roll (`rolled`), an unknown
/// outcome for a segment it owns but holds no roll of, and a fence for any other segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        fenced ==> out is Fenced,
        !fenced ==> match rolled {
            Some(end) => out == PriorRoll::Ended(end),
            None => if owned { out is Unknown } else { out is Fenced },
        },
))]
pub(super) fn prior_roll(fenced: bool, rolled: Option<u64>, owned: bool) -> PriorRoll {
    if fenced {
        return PriorRoll::Fenced;
    }
    match rolled {
        Some(end) => PriorRoll::Ended(end),
        None => if owned { PriorRoll::Unknown } else { PriorRoll::Fenced },
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn intervening_rolls_require_every_projected_link() {
    let active = (4, 3);
    let tail = [(2, 1), (3, 2)];
    let owned = |pair: &(u128, u128)| Some(*pair);
    assert_eq!(between(1, &active, &tail, owned), Some(&tail[..]));
    assert_eq!(between(2, &active, &tail, owned), Some(&tail[1..]));
    assert_eq!(between(3, &active, &tail, owned), Some(&tail[2..]));
    assert_eq!(between(1, &active, &tail, |pair| (pair.0 != 2).then_some(*pair)), None);
    assert_eq!(between(1, &active, &tail[..1], owned), None);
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
