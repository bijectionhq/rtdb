//! Limits, retention and spill decisions of a compaction merge.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn several(tasks: usize, most: usize) -> bool { 2 <= tasks <= most }

pub open spec fn room(used: usize, limit: usize, bytes: usize) -> bool { used as int + bytes as int <= limit as int }
}

/// A merge needs a page that holds a row and room for temporary work.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (page > 0 && temporary > 0),
))]
pub(super) fn limits_positive(page: usize, temporary: u64) -> bool {
    page > 0 && temporary > 0
}

/// A pruning merge that carries index sections cannot derive them without projections.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (pruning && sections && !projections),
))]
pub(super) fn prunes_blind(pruning: bool, sections: bool, projections: bool) -> bool {
    pruning && sections && !projections
}

/// A merge that ran out of memory runs again without retained input, unless it held none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (exhausted && (data > 0 || metadata > 0)),
))]
pub(super) fn gives_up_retention(exhausted: bool, data: usize, metadata: usize) -> bool {
    exhausted && (data > 0 || metadata > 0)
}

/// A merge that keeps the dates of its inputs may hold the pages of a few tasks.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (preserves && several(tasks, most)),
))]
pub(super) fn retains_tasks(preserves: bool, tasks: usize, most: usize) -> bool {
    preserves && 2 <= tasks && tasks <= most
}

/// Pages stay in memory where the schema allows it and one task, or a few, write them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (supported && (tasks == 1 || several_tasks)),
))]
pub(super) fn retains_pages(supported: bool, tasks: usize, several_tasks: bool) -> bool {
    supported && (tasks == 1 || several_tasks)
}

/// A merge that ran out of memory with the pages of several tasks runs again and spills them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (retained && several_tasks && exhausted),
))]
pub(super) fn spills_retained(retained: bool, several_tasks: bool, exhausted: bool) -> bool {
    retained && several_tasks && exhausted
}

/// Each output says what it holds where a merge splits rows by date, carries sections and prunes nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!pruning && partitions && sections),
))]
pub(super) fn records_written(pruning: bool, partitions: bool, sections: bool) -> bool {
    !pruning && partitions && sections
}

/// A page is retained while the pages held with it stay within the limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> room(used, limit, bytes),
))]
pub(super) fn page_has_room(used: usize, limit: usize, bytes: usize) -> bool {
    used <= limit && bytes <= limit - used
}

/// The rows of a task that fit one page may be retained.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows <= page),
))]
pub(super) fn one_page(rows: usize, page: usize) -> bool {
    rows <= page
}

/// What a row holds at once: its document, its admission, its units and the event itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> document as int + admission as int + units as int + event as int > usize::MAX as int,
        out matches Some(bytes) ==> bytes as int == document as int + admission as int + units as int + event as int,
))]
pub(super) fn row_size(document: usize, admission: usize, units: usize, event: usize) -> Option<usize> {
    let Some(admitted) = document.checked_add(admission) else { return None; };
    let Some(held) = admitted.checked_add(units) else { return None; };
    held.checked_add(event)
}

/// A row goes to a dated output when the date is one of our era and does not pass the row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (year >= 0 && holds),
))]
pub(super) fn dated(year: i32, holds: bool) -> bool {
    year >= 0 && holds
}

/// The first microsecond of a day, where the day is one of our era and a timestamp can hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> (year >= 0 && i64::MIN as int <= day as int * 86_400_000_000 <= i64::MAX as int),
        out matches Some(micros) ==> micros as int == day as int * 86_400_000_000,
))]
pub(super) fn ceiling_micros(year: i32, day: i64) -> Option<i64> {
    if year < 0 { None } else { day.checked_mul(86_400_000_000) }
}

/// An output that retained no page still ends as a file.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (retained && pages == 0),
))]
pub(super) fn ends_empty(retained: bool, pages: usize) -> bool {
    retained && pages == 0
}

/// An output that does not fit beside its retained pages is spilled and written again.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (retained && exhausted),
))]
pub(super) fn spills_to_normalize(retained: bool, exhausted: bool) -> bool {
    retained && exhausted
}

/// An output whose value the cold form refuses takes its other form, once.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (differs && refused),
))]
pub(super) fn leaves_cold_form(differs: bool, refused: bool) -> bool {
    differs && refused
}

/// How an output is written again after its form refused it.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Renormalize {
    /// From a file instead of the pages in memory.
    Spilled,
    /// In its other form.
    Otherwise,
    GiveUp,
}

/// Memory is freed before the form is changed, so an output leaves the cold form only for a value that it cannot hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Spilled <==> (retained && exhausted),
        out is Otherwise <==> (!(retained && exhausted) && differs && refused),
        out is GiveUp <==> (!(retained && exhausted) && !(differs && refused)),
))]
pub(super) fn after_refusal(retained: bool, exhausted: bool, differs: bool, refused: bool) -> Renormalize {
    if spills_to_normalize(retained, exhausted) {
        Renormalize::Spilled
    } else if leaves_cold_form(differs, refused) {
        Renormalize::Otherwise
    } else {
        Renormalize::GiveUp
    }
}

/// A page stays in memory if its rows are one page, it is like the others and the limit holds them together.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows <= page && room(used, limit, bytes) && alike),
))]
pub(super) fn stays_in_memory(rows: usize, page: usize, used: usize, limit: usize, bytes: usize, alike: bool) -> bool {
    one_page(rows, page) && page_has_room(used, limit, bytes) && alike
}

/// Only a decoded index reference known to have no survivor authorizes removal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (membership == Some(false)),
))]
pub(super) fn keep_index_entry(membership: Option<bool>) -> bool {
    match membership {
        Some(found) => found,
        None => true,
    }
}

/// Only puts visible through the fork cap need their erasure units read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (put && cap_visible != Some(false)),
))]
pub(super) fn inspect_index_row(put: bool, cap_visible: Option<bool>) -> bool {
    match cap_visible {
        Some(visible) => put && visible,
        None => put,
    }
}
