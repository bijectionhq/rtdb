//! Which write or read a test probe fails, and what it counts.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the probe does with one write.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum WriteStep {
    /// The armed fault fails it, once.
    Fail,
    /// The store takes no more writes.
    Stop,
    /// It passes, and this many may still follow where the test counts them.
    Pass(Option<u64>),
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn stands_at(key: Seq<u8>, needle: Seq<u8>, at: int) -> bool {
    0 <= at && at + needle.len() <= key.len()
        && forall|i: int| 0 <= i < needle.len() ==> key[at + i] == #[trigger] needle[i]
}

pub open spec fn mentioned(key: Seq<u8>, needle: Seq<u8>) -> bool {
    exists|at: int| #[trigger] stands_at(key, needle, at)
}

pub open spec fn after_write(left: Option<u64>) -> Option<int> {
    match left {
        Some(left) => Some(left as int - 1),
        None => None,
    }
}

pub open spec fn plus(count: int, more: int) -> int {
    if count + more <= u64::MAX as int { count + more } else { u64::MAX as int }
}
}

/// Whether `needle` stands in `key` at the byte `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> stands_at(key@, needle@, at as int),
))]
pub(crate) fn needle_at(key: &[u8], needle: &[u8], at: usize) -> bool {
    if at > key.len() || key.len() - at < needle.len() {
        return false;
    }
    let mut next = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= needle.len(),
            at + needle.len() <= key.len(),
            forall|i: int| 0 <= i < next ==> key@[at as int + i] == #[trigger] needle@[i],
        decreases needle.len() - next,
    ))]
    while next < needle.len() {
        if key[at + next] != needle[next] {
            return false;
        }
        next += 1;
    }
    true
}

/// Whether the stored key contains the text that a fault was armed for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> mentioned(key@, needle@),
))]
pub(crate) fn mentions(key: &[u8], needle: &[u8]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= key.len(),
            forall|earlier: int| 0 <= earlier < at ==> !(#[trigger] stands_at(key@, needle@, earlier)),
        decreases key.len() - at,
    ))]
    while at < key.len() {
        if needle_at(key, needle, at) {
            return true;
        }
        at += 1;
    }
    needle_at(key, needle, key.len())
}

/// Whether an armed fault goes off. `named` tells whether the key is one that it names, `None` where none is armed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> named == Some(true),
))]
pub(crate) fn goes_off(named: Option<bool>) -> bool {
    match named {
        Some(named) => named,
        None => false,
    }
}

/// `left` is how many writes still pass, where a test stops the store. The armed fault uses none of them up.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Fail <==> fault,
        out is Stop <==> (!fault && left == Some(0u64)),
        out matches WriteStep::Pass(after) ==> ((after is Some <==> left is Some)
            && (after matches Some(after) ==> after_write(left) == Some(after as int))),
))]
pub(crate) fn write_step(fault: bool, left: Option<u64>) -> WriteStep {
    if fault {
        return WriteStep::Fail;
    }
    match left {
        None => WriteStep::Pass(None),
        Some(left) => if left == 0 { WriteStep::Stop } else { WriteStep::Pass(Some(left - 1)) },
    }
}

/// A count with `more` added. It stops at its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == plus(count as int, more as int),
))]
pub(crate) fn add_count(count: u64, more: u64) -> u64 {
    if count <= u64::MAX - more { count + more } else { u64::MAX }
}

/// The reads under a directory once one more key is looked at, which counts only where it is `under` the directory.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        under ==> out as int == plus(total as int, count as int),
        !under ==> out == total,
))]
pub(crate) fn add_under(total: u64, count: u64, under: bool) -> u64 {
    if under { add_count(total, count) } else { total }
}

/// Whether a page begins a listing. A later page continues one that was counted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !continues,
))]
pub(crate) fn begins_listing(continues: bool) -> bool {
    !continues
}

/// How often something was seen that a count exists for, or not yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        held is None ==> out == 0,
        held matches Some(count) ==> out == count,
))]
pub(crate) fn seen_so_far(held: Option<u64>) -> u64 {
    match held {
        Some(count) => count,
        None => 0,
    }
}
