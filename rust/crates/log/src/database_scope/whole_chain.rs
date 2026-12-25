//! Whether some segments are one chain from the head to the oldest one, with none left out.
//!
//! The keys of older segments go only once this holds. A segment that the chain doesn't reach would lose its protection.
//!
//! `verification/verus/whole_chain` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn step_of(path: Seq<usize>, k: int) -> (usize, usize) {
    (path[k], path[k + 1])
}

#[verifier::opaque]
pub(super) open spec fn distinct_path(path: Seq<usize>) -> bool {
    forall|j: int, k: int| 0 <= j < k < path.len() ==> path[j] != path[k]
}

/// `path` goes down from `head`, each step to the segment that the one above it names. It holds no segment twice.
pub(super) open spec fn descends(path: Seq<usize>, head: usize, below: Seq<Option<usize>>) -> bool {
    &&& path.len() > 0
    &&& path[0] == head
    &&& forall|k: int| 0 <= k < path.len() ==> #[trigger] path[k] < below.len()
    &&& distinct_path(path)
    &&& forall|k: int| 0 <= k < path.len() - 1 ==> below[(#[trigger] step_of(path, k)).0 as int] == Some(step_of(path, k).1)
}

/// Every step of `path` was judged, and `follows` accepted it.
pub(super) open spec fn judged<F: Fn(usize, usize) -> bool>(path: Seq<usize>, follows: F) -> bool {
    forall|k: int| 0 <= k < path.len() - 1 ==> call_ensures(follows, #[trigger] step_of(path, k), true)
}

pub(super) open spec fn reaches(path: Seq<usize>, segment: int) -> bool {
    exists|k: int| 0 <= k < path.len() && #[trigger] path[k] == segment
}
}

/// The chain from `head` down to `parent`, if it holds every segment. `below` has, for each segment, the place of the one
/// that it names. `follows` judges one link: the segment above, then the one below.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|above: usize, older: usize| above < below@.len() && older < below@.len()
        ==> #[trigger] call_requires(follows, (above, older)),
    ensures out matches Some(path) ==> {
        &&& descends(path@, head, below@)
        &&& path@[path@.len() - 1] == parent
        &&& judged(path@, follows)
        &&& forall|segment: int| 0 <= segment < below@.len() ==> #[trigger] reaches(path@, segment)
    },
))]
pub(super) fn whole<F: Fn(usize, usize) -> bool>(
    head: usize, parent: usize, below: &[Option<usize>], follows: F,
) -> Option<Vec<usize>> {
    let count = below.len();
    if head >= count { return None; }
    let mut used: Vec<bool> = Vec::new();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            used@.len() <= count,
            forall|j: int| 0 <= j < used@.len() ==> !#[trigger] used@[j],
        decreases count - used@.len(),
    ))]
    while used.len() < count {
        used.push(false);
    }
    let mut path: Vec<usize> = Vec::new();
    path.push(head);
    used[head] = true;
    let mut current = head;
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal(distinct_path);
        assert(path@[0] == head);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            count == below@.len(),
            used@.len() == count,
            current < count,
            path@.len() <= count,
            descends(path@, head, below@),
            path@[path@.len() - 1] == current,
            judged(path@, follows),
            forall|j: int| 0 <= j < count ==> (#[trigger] used@[j] <==> reaches(path@, j)),
            forall|above: usize, older: usize| above < below@.len() && older < below@.len()
                ==> #[trigger] call_requires(follows, (above, older)),
        decreases count - path@.len(),
    ))]
    while current != parent {
        let older = match below[current] {
            Some(older) => older,
            None => return None,
        };
        if older >= count || used[older] || path.len() >= count { return None; }
        if !follows(current, older) { return None; }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = path@; }
        path.push(older);
        used[older] = true;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|k: int| 0 <= k < before.len() implies #[trigger] path@[k] == before[k] by {}
            assert(path@[before.len() as int] == older);
            assert forall|j: int| 0 <= j < count implies (#[trigger] used@[j] <==> reaches(path@, j)) by {
                if reaches(before, j) {
                    let k = choose|k: int| 0 <= k < before.len() && #[trigger] before[k] == j;
                    assert(path@[k] == j);
                }
                if reaches(path@, j) && j != older {
                    let k = choose|k: int| 0 <= k < path@.len() && #[trigger] path@[k] == j;
                    assert(before[k] == j);
                }
            }
            assert forall|k: int| 0 <= k < path@.len() - 1 implies below@[(#[trigger] step_of(path@, k)).0 as int] == Some(step_of(path@, k).1) by {
                if k < before.len() - 1 {
                    assert(step_of(before, k) == step_of(path@, k));
                }
            }
            assert forall|k: int| 0 <= k < path@.len() - 1 implies call_ensures(follows, #[trigger] step_of(path@, k), true) by {
                if k < before.len() - 1 {
                    assert(step_of(before, k) == step_of(path@, k));
                }
            }
            assert(distinct_path(path@)) by {
                reveal(distinct_path);
                assert forall|j: int, k: int| 0 <= j < k < path@.len() implies path@[j] != path@[k] by {
                    if k == before.len() && path@[j] == path@[k] {
                        assert(before[j] == older);
                        assert(reaches(before, older as int));
                    }
                }
            }
        }
        current = older;
    }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= count,
            count == used@.len(),
            forall|j: int| 0 <= j < at ==> #[trigger] used@[j],
        decreases count - at,
    ))]
    while at < count {
        if !used[at] { return None; }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|segment: int| 0 <= segment < below@.len() implies #[trigger] reaches(path@, segment) by {
            assert(used@[segment]);
        }
    }
    Some(path)
}
