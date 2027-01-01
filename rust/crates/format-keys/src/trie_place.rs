//! Where a trie file stands among the files of its table: the buckets of its part, the last commit of a merge, the epoch
//! of a new name, the group of four siblings, and the parts that one artefact may cover together.
//!
//! `table_keys` spells these places and calls the functions here for each choice. A place that is wrong loses rows: a merge
//! that names an earlier commit than its inputs have is passed over by a reader that resumes, and a group that lacks a
//! sibling leaves its rows without an artefact. `verification/verus/trie_place` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many buckets divide a part.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const BUCKETS: u8 = 4;

#[cfg(verus_keep_ghost)]
verus! {

/// Some input can still carry a receipt after the reader's resume position.
pub(crate) open spec fn pending(throughs: Seq<u64>, resume: u64) -> bool {
    exists|i: int| 0 <= i < throughs.len() && resume < #[trigger] throughs[i]
}

/// The part takes its buckets one after the other from the first bits of an id.
pub open spec fn bucketed(part: Seq<u8>) -> bool { forall|i: int| 0 <= i < part.len() ==> #[trigger] part[i] < 4 }

/// Current tries are tiered from level 2 on, and historical ones from level 3 on.
pub open spec fn tiered(level: i64, dated: bool) -> bool { level >= 3 || (level == 2 && !dated) }

/// The rows with the buckets `path` belong to the part.
pub open spec fn takes(part: Seq<u8>, path: Seq<u8>) -> bool {
    part.len() <= path.len() && forall|i: int| 0 <= i < part.len() ==> #[trigger] part[i] == path[i]
}

/// `left` comes before `right` by the bucket at `at`, and up to there they are the same.
pub open spec fn parts_at(left: Seq<u8>, right: Seq<u8>, at: int) -> bool {
    0 <= at < left.len() && at < right.len() && left[at] < right[at]
        && forall|i: int| 0 <= i < at ==> #[trigger] left[i] == right[i]
}

/// `left` comes before `right`, and neither lies within the other.
pub open spec fn apart(left: Seq<u8>, right: Seq<u8>) -> bool { exists|at: int| #[trigger] parts_at(left, right, at) }

pub proof fn apart_goes_on(first: Seq<u8>, second: Seq<u8>, third: Seq<u8>)
    requires apart(first, second), apart(second, third),
    ensures apart(first, third),
{
    let one = choose|at: int| #[trigger] parts_at(first, second, at);
    let two = choose|at: int| #[trigger] parts_at(second, third, at);
    let at = if one <= two { one } else { two };
    assert forall|i: int| 0 <= i < at implies #[trigger] first[i] == third[i] by { assert(second[i] == third[i]); }
    if one < two { assert(second[one] == third[one]); }
    if two < one { assert(first[two] == second[two]); }
    assert(parts_at(first, third, at));
}

}

/// Whether every step of the part names one of the four buckets.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bucketed(part@)))]
pub(crate) fn in_buckets(part: &[u8]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= part@.len(), forall|i: int| 0 <= i < at ==> #[trigger] part@[i] < 4,
        decreases part@.len() - at,
    ))]
    while at < part.len() {
        if part[at] >= BUCKETS { return false; }
        at += 1;
    }
    true
}

/// The last commit that a merge of files up to `throughs` holds, `None` where it has no input.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> throughs@.len() == 0,
    out matches Some(last) ==> forall|resume: u64| #[trigger] pending(throughs@, resume) <==> resume < last,
    out matches Some(last) ==> throughs@.contains(last) && forall|i: int| 0 <= i < throughs@.len() ==> #[trigger] throughs@[i] <= last,
))]
pub(crate) fn last_of(throughs: &[u64]) -> Option<u64> {
    if throughs.is_empty() { return None; }
    let mut last = throughs[0];
    let mut at = 1usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= at <= throughs@.len(), throughs@.contains(last),
            forall|i: int| 0 <= i < at ==> #[trigger] throughs@[i] <= last,
        decreases throughs@.len() - at,
    ))]
    while at < throughs.len() {
        if throughs[at] > last { last = throughs[at]; }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let i = choose|i: int| 0 <= i < throughs@.len() && throughs@[i] == last;
        assert forall|resume: u64| #[trigger] pending(throughs@, resume) <==> resume < last by {
            if resume < last { assert(resume < throughs@[i]); }
        }
    }
    Some(last)
}

/// The epoch after `epoch`, `None` where a name cannot hold one that is later.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(next) => epoch < next && next <= i64::MAX,
    None => epoch >= i64::MAX,
}))]
pub(crate) fn epoch_after(epoch: u64) -> Option<u64> { if epoch < i64::MAX as u64 { Some(epoch + 1) } else { None } }

/// The first `count` steps of the part.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count <= part@.len(),
    ensures out@ == part@.take(count as int),
))]
fn first_steps(part: &[u8], count: usize) -> Vec<u8> {
    let mut steps: Vec<u8> = Vec::with_capacity(count);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant count <= part@.len(), steps@.len() <= count, steps@ == part@.take(steps@.len() as int),
        decreases count - steps@.len(),
    ))]
    while steps.len() < count {
        let step = part[steps.len()];
        #[cfg(verus_keep_ghost)]
        proof! { assert(part@.take((steps@.len() + 1) as int) =~= part@.take(steps@.len() as int).push(step)); }
        steps.push(step);
    }
    steps
}

/// The part that the four siblings of a trie share, `None` for a trie that has no group.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> tiered(level, dated) && part@.len() > 0,
    out matches Some(parent) ==> parent@ == part@.drop_last(),
))]
pub(crate) fn shared_part(level: i64, dated: bool, part: &[u8]) -> Option<Vec<u8>> {
    if !(level >= 3 || (level == 2 && !dated)) || part.is_empty() { return None; }
    let parent = first_steps(part, part.len() - 1);
    #[cfg(verus_keep_ghost)]
    proof! { assert(parent@ =~= part@.drop_last()); }
    Some(parent)
}

/// The parts of the four siblings under `parent`, in bucket order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@.len() == 4, forall|i: int| 0 <= i < 4 ==> (#[trigger] out@[i])@ == parent@.push(i as u8),
))]
pub(crate) fn siblings(parent: &[u8]) -> Vec<Vec<u8>> {
    let mut parts: Vec<Vec<u8>> = Vec::with_capacity(4);
    let mut bucket = 0u8;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            bucket <= 4, parts@.len() == bucket,
            forall|i: int| 0 <= i < bucket ==> (#[trigger] parts@[i])@ == parent@.push(i as u8),
        decreases 4 - bucket,
    ))]
    while bucket < BUCKETS {
        let mut part = Vec::with_capacity(parent.len().saturating_add(1));
        part.extend_from_slice(parent);
        #[cfg(verus_keep_ghost)]
        proof! { assert(part@ =~= parent@); }
        part.push(bucket);
        #[cfg(verus_keep_ghost)]
        proof! { assert(part@ =~= parent@.push(bucket)); }
        parts.push(part);
        bucket += 1;
    }
    parts
}

/// Whether `left` comes before `right` and neither lies within the other.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == apart(left@, right@)))]
fn stand_apart(left: &[u8], right: &[u8]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= left@.len(), at <= right@.len(), forall|i: int| 0 <= i < at ==> #[trigger] left@[i] == right@[i],
        decreases left@.len() - at,
    ))]
    while at < left.len() && at < right.len() {
        if left[at] != right[at] {
            #[cfg(verus_keep_ghost)]
            proof! {
                if left@[at as int] < right@[at as int] { assert(parts_at(left@, right@, at as int)); }
                assert forall|other: int| #[trigger] parts_at(left@, right@, other) implies other == at by {
                    if other < at { assert(left@[other] == right@[other]); }
                    if at < other { assert(left@[at as int] == right@[at as int]); }
                }
            }
            return left[at] < right[at];
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|other: int| !#[trigger] parts_at(left@, right@, other) by {
            if 0 <= other < at { assert(left@[other] == right@[other]); }
        }
    }
    false
}

/// Whether the parts ascend and no two of them have a row in common.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == forall|i: int, j: int| 0 <= i < j < parts@.len() ==> apart(#[trigger] parts@[i]@, #[trigger] parts@[j]@),
))]
pub(crate) fn all_apart(parts: &[&[u8]]) -> bool {
    let mut at = 1usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= at,
            forall|i: int, j: int| 0 <= i < j < at && j < parts@.len() ==> apart(#[trigger] parts@[i]@, #[trigger] parts@[j]@),
        decreases parts@.len() - at,
    ))]
    while at < parts.len() {
        if !stand_apart(parts[at - 1], parts[at]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!apart(parts@[at - 1]@, parts@[at as int]@)); }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int, j: int| 0 <= i < j < at + 1 && j < parts@.len()
                implies apart(#[trigger] parts@[i]@, #[trigger] parts@[j]@) by {
                if j == at && i < at - 1 { apart_goes_on(parts@[i]@, parts@[at - 1]@, parts@[at as int]@); }
            }
        }
        at += 1;
    }
    true
}

/// The bytes to reserve for a list of `rows` entries of `width` bytes, `None` where no `usize` says it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out matches Some(bytes) ==> rows * width <= bytes))]
pub fn list_room(rows: usize, width: usize) -> Option<usize> {
    match rows.checked_mul(width) { Some(bytes) => bytes.checked_add(256), None => None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn compaction_keeps_the_latest_resume_position_even_when_it_is_in_the_middle() {
        assert_eq!(last_of(&[3, u64::MAX, 4]), Some(u64::MAX));
        assert_eq!(last_of(&[0, 0]), Some(0));
        assert_eq!(last_of(&[]), None);
    }

    #[test]
    fn parts_that_share_rows_are_not_apart() {
        assert!(all_apart(&[&[0, 1], &[0, 2], &[1]]));
        let refused: [[&[u8]; 2]; 4] = [[&[0], &[0, 2]], [&[1], &[1]], [&[], &[3]], [&[2], &[1]]];
        for parts in refused { assert!(!all_apart(&parts)); }
    }
}
