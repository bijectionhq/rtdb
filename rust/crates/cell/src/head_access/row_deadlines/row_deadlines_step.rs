//! Pure decisions of the pages of pending and fired row deadlines: which head they read, what a cursor binds and what is told.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which roots a read of the deadlines of a head takes.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum DeadlineHead {
    Live,
    Terminal,
    Ended,
}

/// What a continuation binds of the roots of its owner.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum CursorRoot {
    Fired,
    Nothing,
    /// A suspended database lists its armed deadlines too, so both roots are bound.
    Both,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn position_after(cut: u64, restored_at: Option<u64>) -> u64 {
    match restored_at {
        Some(at) => if at > cut { at } else { cut },
        None => cut,
    }
}

/// The cut that a page states, which is zero for a reader of a restricted scope.
pub(crate) open spec fn stated_cut(raw: bool, cut: u64) -> u64 { if raw { cut } else { 0 } }

pub(crate) open spec fn opens_cut(raw: bool, cut: u64) -> bool { raw && cut > 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (1 <= limit && limit <= 128),
))]
pub(super) fn page_size(limit: usize) -> bool {
    1 <= limit && limit <= 128
}

/// How far a page has read. A restore goes on past the data cut before the next batch of rows does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == position_after(cut, restored_at),
))]
pub(super) fn progress(cut: u64, restored_at: Option<u64>) -> u64 {
    match restored_at {
        Some(at) => if at > cut { at } else { cut },
        None => cut,
    }
}

/// Whether a continuation still stands: none of what it was read at has changed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_root && at == progress && same_epoch && same_end),
))]
pub(super) fn cursor_stands(same_root: bool, at: u64, progress: u64, same_epoch: bool, same_end: bool) -> bool {
    same_root && at == progress && same_epoch && same_end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stated_cut(raw, cut),
))]
pub(super) fn told_cut(raw: bool, cut: u64) -> u64 {
    if raw { cut } else { 0 }
}

/// The time of a cut that a page states. The empty prefix has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> cut > 0,
        out matches Some(time) ==> time == micros,
))]
pub(super) fn told_time(cut: u64, micros: i64) -> Option<i64> {
    if cut > 0 { Some(micros) } else { None }
}

/// Whether a page has to show what opens its cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == opens_cut(raw, cut),
))]
pub(super) fn needs_opening(raw: bool, cut: u64) -> bool {
    raw && cut > 0
}

/// Whether more rows were found than a page lists, so that another one follows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> found > limit,
))]
pub(super) fn goes_on(found: usize, limit: usize) -> bool {
    found > limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Live <==> open,
        out is Terminal <==> (!open && frozen && admit_terminal),
        out is Ended <==> (!open && !(frozen && admit_terminal)),
))]
pub(super) fn deadline_head(open: bool, frozen: bool, admit_terminal: bool) -> DeadlineHead {
    if open {
        DeadlineHead::Live
    } else if frozen && admit_terminal {
        DeadlineHead::Terminal
    } else {
        DeadlineHead::Ended
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Fired <==> !suspended,
        out is Nothing <==> (suspended && !fired && !slots),
        out is Both <==> (suspended && (fired || slots)),
))]
pub(super) fn cursor_root(suspended: bool, fired: bool, slots: bool) -> CursorRoot {
    if !suspended {
        CursorRoot::Fired
    } else if fired || slots {
        CursorRoot::Both
    } else {
        CursorRoot::Nothing
    }
}

/// The coordinate of a row. A row at home, or one that no placement declares, has the first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        placed is None ==> out == 0,
        placed matches Some(coordinate) ==> out == coordinate,
))]
pub(super) fn coordinate_or_home(placed: Option<u32>) -> u32 {
    match placed {
        Some(coordinate) => coordinate,
        None => 0,
    }
}

/// Whether a put is one of a typed row: it has a counter, a place or an end of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (counter || placed || expires),
))]
pub(super) fn typed_row(counter: bool, placed: bool, expires: bool) -> bool {
    counter || placed || expires
}

/// Whether a database gave no answer, so that the rest of its entries is not judged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> left < most,
))]
pub(super) fn gave_no_answer(left: usize, most: usize) -> bool {
    left < most
}

/// The instant at which an end is judged: when the deadline was seen, and no earlier than the head.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= seen && out >= head,
        out == seen || out == head,
))]
pub(super) fn judged_at(seen: i64, head: i64) -> i64 {
    if seen >= head { seen } else { head }
}

/// The listing may neither pass the scan budget nor ask for more than one provider page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        examined >= budget ==> out == 0,
        examined < budget ==> out as int == if budget - examined < page { budget - examined } else { page as int },
        out <= page,
))]
pub(super) fn fired_want(examined: usize, budget: usize, page: usize) -> usize {
    if examined >= budget { return 0; }
    let left = budget - examined;
    if left < page { left } else { page }
}
