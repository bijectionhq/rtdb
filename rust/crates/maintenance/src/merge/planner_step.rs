//! Base-four path validation, shared prefixes, bounded expansion and page placement of merge tasks.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a merge does with the nodes under one path.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Route {
    /// The job has no row there.
    Pass,
    Branch,
    Task,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn fits(depth: usize) -> bool { depth <= 64 }

pub(super) open spec fn expandable(depth: usize) -> bool { depth < 64 }

pub(super) open spec fn agrees(path: Seq<u8>, part: Seq<u8>) -> bool {
    forall |i: int| 0 <= i < path.len() && i < part.len() ==> #[trigger] path[i] == part[i]
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> fits(depth),
))]
pub(super) fn fits_iid(depth: usize) -> bool {
    depth <= 64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> digit < 4,
))]
pub(super) fn valid_digit(digit: u8) -> bool {
    digit <= 3
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (fits(part.len()) && (forall |i: int| 0 <= i < part@.len() ==> #[trigger] part@[i] < 4)),
))]
pub(super) fn valid_part(part: &[u8]) -> bool {
    if !fits_iid(part.len()) { return false; }
    let mut depth = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            depth <= part@.len() <= 64,
            forall |i: int| 0 <= i < depth ==> #[trigger] part@[i] < 4,
        decreases part@.len() - depth,
    ))]
    while depth < part.len() {
        if !valid_digit(part[depth]) { return false; }
        depth += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> actual == expected,
))]
pub(super) fn same_digit(actual: u8, expected: u8) -> bool {
    actual == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> agrees(path@, part@),
))]
pub(super) fn overlap(path: &[u8], part: &[u8]) -> bool {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= path@.len(), i <= part@.len(),
            forall |j: int| 0 <= j < i ==> #[trigger] path@[j] == part@[j],
        decreases path@.len() - i,
    ))]
    while i < path.len() && i < part.len() {
        if !same_digit(path[i], part[i]) { return false; }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nodes > 0 && agrees(path@, part@)),
))]
pub(super) fn visit(nodes: usize, path: &[u8], part: &[u8]) -> bool {
    nodes != 0 && overlap(path, part)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Pass <==> !(nodes > 0 && agrees(path@, part@)),
        out is Branch <==> nodes > 0 && agrees(path@, part@) && branches,
))]
pub(super) fn route(nodes: usize, branches: bool, path: &[u8], part: &[u8]) -> Route {
    if !visit(nodes, path, part) {
        Route::Pass
    } else if branches {
        Route::Branch
    } else {
        Route::Task
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires fits(depth),
    ensures out <==> expandable(depth),
))]
pub(super) fn can_branch(depth: usize) -> bool {
    depth != 64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bucket < 4,
    ensures out == if (bucket as int) < branch@.len() { branch@[bucket as int] } else { None },
))]
pub(super) fn child_at(branch: &[Option<usize>], bucket: u8) -> Option<usize> {
    let slot = bucket as usize;
    if slot < branch.len() { branch[slot] } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> carried as int + starts as int == width as int,
))]
pub(super) fn fills_task(carried: usize, starts: usize, width: usize) -> bool {
    carried <= width && starts == width - carried
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> first_slot == slot,
))]
pub(super) fn starts_here(first_slot: usize, slot: usize) -> bool {
    first_slot == slot
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> task as int + 1 <= through as int,
))]
pub(super) fn carry_forward(through: usize, task: usize) -> bool {
    through > task
}
