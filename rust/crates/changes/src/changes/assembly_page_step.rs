//! What an assembler of positioned pages charges, takes and joins.
//!
//! `verification/verus/w28_c09_steps` mounts this file and `rust/crates/read` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a page is not taken. A refusal releases no cursor.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Refused {
    Bytes,
    Items,
    Continuation,
    Commit,
}

/// The bytes and items held together by one turn.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Work {
    pub(super) bytes: usize,
    pub(super) items: usize,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Work {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.bytes == 0, out.items == 0))]
    fn default() -> Self { Self { bytes: 0, items: 0 } }
}

#[cfg(verus_keep_ghost)]
verus! {
/// A count that stops at the largest number instead of starting over.
pub(crate) open spec fn capped(total: int) -> int {
    if total > usize::MAX { usize::MAX as int } else { total }
}

/// A turn pays both charges or neither. Byte exhaustion takes precedence.
pub(super) open spec fn charged(
    before: Work, after: Work, bytes: int, items: int, limits: Work, result: Result<(), Refused>,
) -> bool {
    let b = capped(before.bytes + bytes);
    let i = capped(before.items + items);
    if b > limits.bytes {
        result == Err(Refused::Bytes) && after == before
    } else if i > limits.items {
        result == Err(Refused::Items) && after == before
    } else {
        result == Ok(()) && after.bytes == b && after.items == i
    }
}

pub(crate) open spec fn length_or_none(end: Option<usize>) -> int {
    match end { Some(length) => length as int, None => 0 }
}

/// The page starts where the reader stands and never goes back. One that stays there has to move the private cursor.
pub(crate) open spec fn follows(after: u64, opening: u64, high: u64, moves: bool) -> bool {
    after == opening && high >= opening && (high == opening ==> moves)
}

/// A group holds an event, comes after the group before it, and lies in the page. Only a held tail admits the opening
/// commit again, and the group at the end of the page has the cut of the page.
pub(crate) open spec fn takes_group(
    empty: bool, at: u64, opening: u64, high: u64, held: bool, last: Option<u64>, same_cut: bool,
) -> bool {
    &&& !empty
    &&& opening <= at <= high
    &&& at == opening ==> held
    &&& last matches Some(before) ==> before < at
    &&& at == high ==> same_cut
}

/// The held commit has one cut wherever the page names it.
pub(crate) open spec fn one_stamp(opening: u64, high: u64, same_through: bool, first: Option<(u64, bool)>) -> bool {
    &&& high == opening ==> same_through
    &&& first matches Some((at, same)) ==> (at == opening ==> same)
}

pub(crate) open spec fn stands_at(covered: u64, tail: Option<u64>) -> u64 {
    match tail { Some(at) => at, None => covered }
}

} // verus!

/// `used` and `more` together, or the largest number if there is no such sum.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == capped(used + more)))]
pub(super) fn counted(used: usize, more: usize) -> usize {
    if more > usize::MAX - used { usize::MAX } else { used + more }
}

/// The charge of one range: its two bounds and its inline size.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == capped(start + length_or_none(end) + inline)))]
pub(super) fn range_bytes(start: usize, end: Option<usize>, inline: usize) -> usize {
    let bounds = match end {
        Some(end) => counted(start, end),
        None => start,
    };
    counted(bounds, inline)
}

/// Whether a turn may hold this much. The bytes are told first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> bytes <= most_bytes && items <= most_items,
    out matches Err(why) ==> (why is Bytes <==> bytes > most_bytes) && (why is Items <==> bytes <= most_bytes),
))]
fn within(bytes: usize, items: usize, most_bytes: usize, most_items: usize) -> Result<(), Refused> {
    if bytes > most_bytes {
        Err(Refused::Bytes)
    } else if items > most_items {
        Err(Refused::Items)
    } else {
        Ok(())
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    charged(*old(held), *final(held), more.bytes as int, more.items as int, limits, out),
))]
pub(super) fn charge(held: &mut Work, more: Work, limits: Work) -> Result<(), Refused> {
    let bytes = counted(held.bytes, more.bytes);
    let items = counted(held.items, more.items);
    if let Err(why) = within(bytes, items, limits.bytes, limits.items) { return Err(why); }
    *held = Work { bytes, items };
    Ok(())
}

/// Each page costs one read in addition to the items it expands into.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    charged(*old(held), *final(held), expanded.bytes as int, expanded.items + 1, limits, out),
))]
pub(super) fn charge_page(held: &mut Work, expanded: Work, limits: Work) -> Result<(), Refused> {
    let page = Work { bytes: expanded.bytes, items: counted(expanded.items, 1) };
    charge(held, page, limits)
}

/// Whether a page moves the private cursor. `precedes` compares the held cursor with that of the page, and a page without
/// one ends the commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held && precedes != Some(false))))]
pub(super) fn cursor_moves(held: bool, precedes: Option<bool>) -> bool {
    match precedes {
        Some(precedes) => held && precedes,
        None => held,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> follows(after, opening, high, moves),
    out matches Err(why) ==> why is Continuation,
))]
pub(super) fn seam(after: u64, opening: u64, high: u64, moves: bool) -> Result<(), Refused> {
    if after != opening || high < opening || (high == opening && !moves) {
        Err(Refused::Continuation)
    } else {
        Ok(())
    }
}

/// Whether the group at `at` can be the next one. `held` says that a tail is held, `last` is the group before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> takes_group(empty, at, opening, high, held, last, same_cut),
    out matches Err(why) ==> why is Commit,
))]
pub(super) fn next_group(
    empty: bool, at: u64, opening: u64, high: u64, held: bool, last: Option<u64>, same_cut: bool,
) -> Result<(), Refused> {
    let rises = match last {
        Some(before) => before < at,
        None => true,
    };
    if empty || at > high || at < opening || (at == opening && !held) || !rises || (at == high && !same_cut) {
        Err(Refused::Commit)
    } else {
        Ok(())
    }
}

/// Each event costs an item and its inline size, which come to `least` bytes for all of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> items >= events && bytes >= least,
    out matches Err(why) ==> why is Commit,
))]
pub(super) fn pays(items: usize, bytes: usize, events: usize, least: usize) -> Result<(), Refused> {
    if items < events || bytes < least { Err(Refused::Commit) } else { Ok(()) }
}

/// A page that ends inside a commit ends with a group of that commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> (unfinished ==> last == Some(high)),
    out matches Err(why) ==> why is Continuation,
))]
pub(super) fn closes(unfinished: bool, last: Option<u64>, high: u64) -> Result<(), Refused> {
    let reaches = match last {
        Some(at) => at == high,
        None => false,
    };
    if unfinished && !reaches { Err(Refused::Continuation) } else { Ok(()) }
}

/// Whether the first group, at `at`, holds more of the commit that the tail holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (at == opening)))]
pub(super) fn continues_tail(at: u64, opening: u64) -> bool {
    at == opening
}

/// Whether the page and a held tail agree on the cut of the tail. `first` has the position of the first group, and whether
/// its cut is that of the tail.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> one_stamp(opening, high, same_through, first),
    out matches Err(why) ==> why is Commit,
))]
pub(super) fn meets_tail(
    opening: u64, high: u64, same_through: bool, first: Option<(u64, bool)>,
) -> Result<(), Refused> {
    let other_stamp = match first {
        Some((at, same)) => continues_tail(at, opening) && !same,
        None => false,
    };
    if (high == opening && !same_through) || other_stamp { Err(Refused::Commit) } else { Ok(()) }
}

/// What the new tail owes: the whole run while it stays in one commit, and this page alone after it left that commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if high == opening { run } else { page }))]
pub(super) fn tail_work<W>(opening: u64, high: u64, page: W, run: W) -> W {
    if high != opening { page } else { run }
}

/// Where the next read starts: in the commit of the tail, or after the covered prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stands_at(covered, tail)))]
pub(super) fn standing(covered: u64, tail: Option<u64>) -> u64 {
    match tail {
        Some(at) => at,
        None => covered,
    }
}
