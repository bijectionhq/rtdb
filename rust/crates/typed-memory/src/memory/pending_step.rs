//! What a page of pending deadlines admits, tells and leaves for the next page.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: family_member = RTDB.Read.FamilyIntake.pendingFire
pub open spec fn live(terminal: bool, undone: bool) -> bool {
    !terminal && !undone
}

pub open spec fn told<T>(allowed: bool, value: Option<T>) -> Option<T> {
    if allowed { value } else { None }
}

// lean-link: family_member = RTDB.Read.FamilyIntake.pendingResume
pub open spec fn resumes(same_context: bool, cut: u64, head: u64, in_range: bool) -> bool {
    same_context && cut <= head && in_range
}

pub open spec fn more(found: usize, limit: usize) -> bool {
    found > limit
}

pub open spec fn probed(limit: usize) -> usize {
    if limit < usize::MAX { (limit + 1) as usize } else { limit }
}

pub open spec fn taken(limit: usize, found: usize) -> int {
    if found < limit { limit - found } else { 0 }
}

pub open spec fn due(at: i64, lower: Option<i64>) -> bool {
    match lower { Some(lower) => at <= lower, None => false }
}

pub open spec fn labelled(governed: bool, scoped: bool) -> bool {
    scoped ==> governed
}
}

/// Whether a read may still fire a due slot: its database has not ended, and the cut of its first page still stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == live(terminal, undone),
))]
pub(crate) fn may_fire(terminal: bool, undone: bool) -> bool {
    !(terminal || undone)
}

/// Whether the head is the one that the read was prepared at.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (prepared == head && same_end),
))]
// lean-link: family_member = RTDB.Read.FamilyIntake.pendingHead
pub(crate) fn head_stands(prepared: u64, head: u64, same_end: bool) -> bool {
    prepared == head && same_end
}

/// Whether a watermark goes on in this selection: it was sealed for it, at a cut that the head has reached, and at a row of the range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == resumes(same_context, cut, head, in_range),
))]
pub(crate) fn resume_stands(same_context: bool, cut: u64, head: u64, in_range: bool) -> bool {
    same_context && in_range && cut <= head
}

/// Whether a range can hold rows: it does not end before it starts, and its table has a valid name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(ends_early || misnamed),
))]
pub(crate) fn range_admitted(ends_early: bool, misnamed: bool) -> bool {
    !ends_early && !misnamed
}

/// What only a reader with the right to it is told.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == told(allowed, value),
))]
pub(crate) fn disclosed<T>(allowed: bool, value: Option<T>) -> Option<T> {
    if allowed { value } else { None }
}

/// A parked writer may project only the deadlines that a live writer could fire.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if live(terminal, undone) { Some(lower) } else { None },
))]
pub(crate) fn projected_lower<T>(terminal: bool, undone: bool, lower: T) -> Option<T> {
    disclosed(may_fire(terminal, undone), Some(lower))
}

/// The rows that a page asks for: one past its size, which shows that more are left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == probed(limit),
))]
pub(crate) fn probe_rows(limit: usize) -> usize {
    if limit < usize::MAX { limit + 1 } else { limit }
}

/// Whether a page leaves rows for the next one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == more(found, limit),
))]
pub(crate) fn has_more(found: usize, limit: usize) -> bool {
    limit < found
}

/// How many more dues a page takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == taken(limit, found),
))]
pub(crate) fn room(limit: usize, found: usize) -> usize {
    if found < limit { limit - found } else { 0 }
}

/// Whether a page holds as many dues as it takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (found == limit),
))]
pub(crate) fn is_full(found: usize, limit: usize) -> bool {
    limit == found
}

/// Whether an armed slot shows as fired while the writer is parked. Without a parked writer none does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == due(at, lower),
))]
pub(crate) fn deferred_due(at: i64, lower: Option<i64>) -> bool {
    match lower { Some(lower) => at <= lower, None => false }
}

/// Whether a due lies behind the last one of the page before. The first page has none before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> beyond != Some(false),
))]
pub(crate) fn follows(beyond: Option<bool>) -> bool {
    match beyond { Some(beyond) => beyond, None => true }
}

/// The coordinate of a row, which is zero where its table has no placement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match placed { Some(at) => at, None => 0u32 }),
))]
pub(crate) fn coordinate(placed: Option<u32>) -> u32 {
    match placed { Some(at) => at, None => 0 }
}

/// Whether a reader may look at the rows of a table. One that reads by label sees none of a table without labels.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == labelled(governed, scoped),
))]
pub(crate) fn label_admitted(governed: bool, scoped: bool) -> bool {
    governed || !scoped
}

/// What the walk does with the row it stands at.
pub(crate) enum RowStep {
    Visit,
    Skip,
    End,
}

/// A row outside the range ends the walk of one table, whose rows lie together, and is passed over in a walk of every table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures in_range ==> out is Visit,
        !in_range && one_table ==> out is End,
        !in_range && !one_table ==> out is Skip,
))]
pub(crate) fn row_step(in_range: bool, one_table: bool) -> RowStep {
    if in_range { RowStep::Visit } else if one_table { RowStep::End } else { RowStep::Skip }
}
