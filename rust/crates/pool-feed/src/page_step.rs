//! How much one page reads, whether there is a seal to go on with, and where a backward scan reads next.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn budget(limit: usize) -> usize { if limit == 0 { 1 } else { limit } }
}

/// How many databases a page may tell of. A page of none could not advance its reader.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == budget(limit),
    1 <= out,
    limit <= out,
))]
pub(crate) fn page_budget(limit: usize) -> usize {
    if limit == 0 { 1 } else { limit }
}

/// How many of `budget` changes a page takes from commits, while a gap may also leave heads to read. The heads get the
/// larger half, so that a page always brings their reading on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    owed ==> out == budget / 2,
    !owed ==> out == budget,
))]
pub(crate) fn commit_budget(budget: usize, owed: bool) -> usize {
    if owed { budget / 2 } else { budget }
}

/// How many commits each of `keepers` keepers is asked for, where the page takes `left` more. A `short` read asks for one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 < keepers <= left,
    ensures 1 <= out, out * keepers <= left,
))]
pub(crate) fn commits_each(short: bool, left: usize, keepers: usize) -> usize {
    let share = left / keepers;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(1 <= share && share * keepers <= left) by (nonlinear_arith)
            requires 0 < keepers <= left, share == left / keepers;
    }
    if short { 1 } else { share }
}

/// Whether the keepers gave a seal after the held one, so that the gap before the target closes further.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> seals > 0))]
pub(crate) fn gives_seals(seals: usize) -> bool {
    seals > 0
}

/// The last position of the window below one that starts at `from`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from > 0,
    ensures out + 1 == from,
))]
pub(crate) fn window_below(from: u64) -> u64 {
    from - 1
}

/// How many times the first pause a follower waits after `shift` doublings.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires shift <= 16,
    ensures out == 1u32 << shift, 1 <= out <= 65_536,
))]
pub(crate) fn pause_factor(shift: u32) -> u32 {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(1u32 <= (1u32 << shift) && (1u32 << shift) <= 65_536u32) by (bit_vector) requires shift <= 16u32;
    }
    1u32 << shift
}

/// A request never exceeds either the caller's remaining share or the keeper's limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= remaining, out <= maximum, out == remaining || out == maximum,
))]
#[allow(clippy::cast_possible_truncation, reason = "The smaller value fits the keeper's u32 limit.")]
pub(crate) fn request_size(remaining: usize, maximum: u32) -> u32 {
    if remaining < maximum as usize { remaining as u32 } else { maximum }
}

/// The WAL may skip non-commit rows. Its span is not the number of commits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (start <= next && count <= requested),
))]
pub(crate) fn admit_commits(start: u64, next: u64, count: usize, requested: u32) -> bool {
    start <= next && count <= requested as usize
}

/// Charge every commit before selection and coalescing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    count <= left ==> out + count == left,
    count > left ==> out == 0,
))]
pub(crate) fn charge_commits(left: usize, count: usize) -> usize {
    left.saturating_sub(count)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(current || refused)))]
pub(crate) fn keeper_open(current: bool, refused: bool) -> bool {
    !current && !refused
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!owed && all_done)))]
pub(crate) fn caught_up(owed: bool, all_done: bool) -> bool {
    !owed && all_done
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out == Some(false)) <==> last < through,
        (out == Some(true)) <==> (last == through && same_chain),
        (out == None) <==> (last > through || (last == through && !same_chain)),
))]
pub(super) fn hot_point(last: u64, through: u64, same_chain: bool) -> Option<bool> {
    if last < through { Some(false) } else if last == through && same_chain { Some(true) } else { None }
}

/// Only a complete roster can establish that a previously held keeper left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (owed || joined || (complete && missing)),
))]
pub(crate) fn page_due(owed: bool, joined: bool, complete: bool, missing: bool) -> bool {
    owed || joined || (complete && missing)
}

/// Accumulated answers to a single poll. A due page wins over an immediate retry,
/// which wins over waiting for the next period.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Poll {
    Unanswered,
    Quiet,
    More,
    Due,
}

/// A gap has no selection result. Only a continuous, unselected page may move
/// its cursor, even when another keeper has already made the poll due.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.1 <==> selected == Some(false),
    (out.0 is Due) <==> ((prior is Due) || selected != Some(false)),
    (out.0 is More) <==> (!(prior is Due) && selected == Some(false) && ((prior is More) || !current)),
    (out.0 is Quiet) <==> ((prior is Quiet || prior is Unanswered) && selected == Some(false) && current),
    !(out.0 is Unanswered),
))]
pub(crate) fn wait_page(prior: Poll, selected: Option<bool>, current: bool) -> (Poll, bool) {
    match selected {
        None | Some(true) => (Poll::Due, false),
        Some(false) => match prior {
            Poll::Due => (Poll::Due, true),
            Poll::More => (Poll::More, true),
            Poll::Quiet | Poll::Unanswered => if current { (Poll::Quiet, true) } else { (Poll::More, true) },
        },
    }
}

/// An empty roster with no refusal stays quiet.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (poll is Unanswered) ==> out == refusal,
    !(poll is Unanswered) ==> out == None,
))]
pub(crate) fn poll_refusal<T>(poll: Poll, refusal: Option<T>) -> Option<T> {
    match poll {
        Poll::Unanswered => refusal,
        Poll::Quiet | Poll::More | Poll::Due => None,
    }
}
