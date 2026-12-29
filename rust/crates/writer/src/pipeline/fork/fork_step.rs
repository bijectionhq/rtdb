//! What a fork asks of its parent's history, and what the child is born with.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The cut that a fork asks of its parent.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum CutRequest {
    Head,
    /// As of a system time, in microseconds.
    AsOf(i64),
    /// Through a version.
    Exact(u64),
}

#[cfg(verus_keep_ghost)]
verus! {

/// A digest and the log position of the root that it names are both the same.
pub(crate) open spec fn names_same_root(through: u64, root: Seq<u8>, held_through: u64, held_root: Seq<u8>) -> bool {
    through == held_through && root =~= held_root
}

}

/// The cut of a bitemporal fork, and the time that its position must have. A position goes before a time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    position matches Some(at) ==> out == (CutRequest::Exact(at), system_time),
    position is None && system_time is None ==> out == (CutRequest::Head, None::<i64>),
    position is None && system_time is Some ==> out == (CutRequest::AsOf(system_time->Some_0), None::<i64>),
))]
pub(crate) fn bitemporal_cut(system_time: Option<i64>, position: Option<u64>) -> (CutRequest, Option<i64>) {
    match (position, system_time) {
        (Some(at), asserted) => (CutRequest::Exact(at), asserted),
        (None, Some(time)) => (CutRequest::AsOf(time), None),
        (None, None) => (CutRequest::Head, None),
    }
}

/// Whether the time that the caller asserts is the recorded one. A caller that asserts none agrees.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (asserted matches Some(time) ==> time == recorded),
))]
pub(crate) fn time_agrees(asserted: Option<i64>, recorded: i64) -> bool {
    match asserted {
        Some(time) => time == recorded,
        None => true,
    }
}

/// A birth keeps the strongest lower bound witnessed by the parent or the keeper.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= observed,
    held matches Some(prior) ==> out >= prior,
    out == observed || held == Some(out),
))]
pub(super) fn birth_floor(held: Option<i64>, observed: i64) -> i64 {
    match held {
        Some(prior) => if prior > observed { prior } else { observed },
        None => observed,
    }
}

/// Whether the checkpoint and the log that a loss successor inherits are both of this database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (checkpoint == database && log == database),
))]
pub(crate) fn is_lost_parent(checkpoint: u128, log: u128, database: u128) -> bool { checkpoint == database && log == database }

/// How deep the child of a fork at `depth` is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out { Some(next) => next as int == depth + 1, None => depth == u32::MAX },
))]
pub(crate) fn child_depth(depth: u32) -> Option<u32> { depth.checked_add(1) }

/// The depth that a point reports without opening a child: the greatest one stands for all beyond it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    depth < u32::MAX ==> out as int == depth + 1,
    depth == u32::MAX ==> out == u32::MAX,
))]
pub(crate) fn reported_depth(depth: u32) -> u32 {
    if depth < u32::MAX { depth + 1 } else { depth }
}

/// Through which position the files of a filtered child count as its own: beyond every cap of the parent and its birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= birth,
    last_cap matches Some(cap) ==> out >= cap,
    out == birth || last_cap == Some(out),
))]
pub(crate) fn materialized_through(last_cap: Option<u64>, birth: u64) -> u64 {
    match last_cap {
        Some(cap) => if birth < cap { cap } else { birth },
        None => birth,
    }
}

/// Whether two digests are equal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (left@ =~= right@),
))]
pub(crate) fn same_digest(left: &[u8; 32], right: &[u8; 32]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 32,
            forall|before: int| 0 <= before < at ==> #[trigger] left@[before] == right@[before],
        decreases 32 - at,
    ))]
    while at < 32 {
        if left[at] != right[at] { return false; }
        at += 1;
    }
    true
}

/// Whether a publication is the one of the root that was chosen.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == names_same_root(through, root@, held_through, held_root@),
))]
pub(crate) fn is_publication_of(through: u64, root: &[u8; 32], held_through: u64, held_root: &[u8; 32]) -> bool {
    through == held_through && same_digest(root, held_root)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (covers_frontier && in_history),
))]
pub(super) fn retained_frontier(covers_frontier: bool, in_history: bool) -> bool {
    covers_frontier && in_history
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !(head && version == frontier),
))]
pub(super) fn needs_exact_cut(head: bool, version: u64, frontier: u64) -> bool {
    !head || version != frontier
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> appended == record,
))]
pub(super) fn published_here(record: u64, appended: u64) -> bool {
    record == appended
}
