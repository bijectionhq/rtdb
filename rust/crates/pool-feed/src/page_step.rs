//! How much one page reads, what it charges, and when a follower asks again.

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

/// Whether a page of `keeper` begins and ends in one store of that keeper.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (from == keeper && next == keeper && from_store == next_store),
))]
pub(crate) fn one_store(keeper: u128, from: u128, next: u128, from_store: u128, next_store: u128) -> bool {
    from == keeper && next == keeper && from_store == next_store
}

/// The refusals of some keepers stand for a read only where no keeper answered it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    silent ==> out == refusal,
    !silent ==> out == None::<T>,
))]
pub(crate) fn page_refusal<T>(silent: bool, refusal: Option<T>) -> Option<T> {
    if silent { refusal } else { None }
}

/// Whether a keeper that holds no open segment is read no more, and whether it leaves every head to read. One that told
/// everything is not missed. One that refuses may have held a commit that this reader never saw.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 <==> (refused || current),
    out.1 <==> refused,
))]
pub(crate) fn departure(refused: bool, current: bool) -> (bool, bool) {
    (refused || current, refused)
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

/// At the poll boundary both the last sweep and the cached reply expire.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (age_ns < period_ns),
))]
pub(crate) fn fresh_end(age_ns: u128, period_ns: u128) -> bool {
    age_ns < period_ns
}

/// A late reply cannot displace a newer one, and sharing a reply cannot renew it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> (!held_newer && !same_reply),
))]
pub(crate) fn keep_end(held_newer: bool, same_reply: bool) -> bool {
    held_newer || same_reply
}

/// Moving across even one non-commit WAL row is work for the particular cursor that asked.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (current && hints == 0 && continued),
))]
pub(crate) fn confirmed_end(current: bool, hints: usize, continued: bool) -> bool {
    current && hints == 0 && continued
}

/// A newly joined cursor has no store identity on which to rely.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!joined && fresh && continued),
))]
pub(crate) fn reuse_end(joined: bool, fresh: bool, continued: bool) -> bool {
    !joined && fresh && continued
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!owed && all_done)))]
pub(crate) fn caught_up(owed: bool, all_done: bool) -> bool {
    !owed && all_done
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

/// Whether a wait ends after this poll.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> poll is Due))]
pub(crate) fn is_due(poll: Poll) -> bool {
    match poll {
        Poll::Due => true,
        Poll::Unanswered | Poll::Quiet | Poll::More => false,
    }
}

/// Whether the next poll waits for its period. One that found more unselected commits is followed at once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (poll is Quiet || poll is Unanswered)))]
pub(crate) fn rests(poll: Poll) -> bool {
    match poll {
        Poll::Quiet | Poll::Unanswered => true,
        Poll::More | Poll::Due => false,
    }
}

/// A missing key cannot select a database. A failed lookup must reach the caller.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match lookup {
        Ok(selection) => out == Ok(selection == Some(true)),
        Err(cause) => out == Err(cause),
    },
))]
pub(crate) fn key_selected<E>(lookup: Result<Option<bool>, E>) -> Result<bool, E> {
    match lookup {
        Ok(Some(selected)) => Ok(selected),
        Ok(None) => Ok(false),
        Err(cause) => Err(cause),
    }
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

/// Only a claimed head may join a read already in flight.
pub(crate) enum HeadRead<T> {
    Fresh,
    Shared(T),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match claim {
        None => out == HeadRead::<T>::Fresh,
        Some(at) => out == HeadRead::Shared(at),
    },
))]
pub(crate) fn head_read<T>(claim: Option<T>) -> HeadRead<T> {
    match claim {
        None => HeadRead::Fresh,
        Some(at) => HeadRead::Shared(at),
    }
}

/// A replacement can have the same question but a different allocation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_registration == Some(true)))]
pub(crate) fn retire_read(same_registration: Option<bool>) -> bool {
    matches!(same_registration, Some(true))
}

/// Empty pages need no shared allocation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    changes@.len() == 0 ==> out == None,
    changes@.len() > 0 ==> out == Some(changes),
))]
pub(crate) fn page_changes<T>(changes: Vec<T>) -> Option<Vec<T>> {
    if changes.is_empty() { None } else { Some(changes) }
}
