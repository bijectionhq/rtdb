//! When a decided batch may take a later place, what a staged prefix proves, and what an erase takes of the ledger.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// `value`, or the greatest count where it is past every count.
pub(super) open spec fn capped(value: int) -> int { if value > usize::MAX { usize::MAX as int } else { value } }

pub(super) open spec fn once_or_twice(twice: bool) -> int { if twice { 2 } else { 1 } }

pub(super) open spec fn is_plain(request: AskedParts) -> bool {
    !request.adapter && !request.windowed && !request.placed && !request.otherwise && !request.catalog
}

pub(super) open spec fn is_first(answer: AnswerParts) -> bool {
    answer.applied && !answer.replayed && !answer.erases && !answer.adapter && !answer.reserved && !answer.cancels
}

pub(super) open spec fn is_bare(record: RecordParts) -> bool {
    !record.metadata && !record.dated && !record.framed && !record.appended
}
}

/// The selection authenticated at redemption can span all places only for a writer-bound guard.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        all_places && !writer_bound ==> out is None,
        !all_places || writer_bound ==> out == Some(answer),
))]
pub(super) fn guard_answer<T>(all_places: bool, writer_bound: bool, answer: T) -> Option<T> {
    if all_places && !writer_bound { None } else { Some(answer) }
}

/// What a request asks beside one plain set of rows.
#[derive(Clone, Copy)]
pub(super) struct AskedParts {
    pub(super) adapter: bool,
    /// It names a time before or after which it does not count.
    pub(super) windowed: bool,
    /// Its receipt lies at another place than `Home`.
    pub(super) placed: bool,
    pub(super) otherwise: bool,
    pub(super) catalog: bool,
}

/// What the receipt of a batch says of its decision.
#[derive(Clone, Copy)]
pub(super) struct AnswerParts {
    pub(super) applied: bool,
    pub(super) replayed: bool,
    pub(super) erases: bool,
    pub(super) adapter: bool,
    pub(super) reserved: bool,
    pub(super) cancels: bool,
}

/// What a record carries beside its rows.
#[derive(Clone, Copy)]
pub(super) struct RecordParts {
    pub(super) metadata: bool,
    pub(super) dated: bool,
    pub(super) framed: bool,
    pub(super) appended: bool,
}

/// Whether a request asks for one set of rows and nothing that depends on its place in the order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> is_plain(request),
))]
pub(super) fn asks_rows_only(request: AskedParts) -> bool {
    !(request.adapter || request.windowed || request.placed || request.otherwise || request.catalog)
}

/// Whether a receipt states a first, applied decision that touched nothing beside its rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> is_first(answer),
))]
pub(super) fn answers_rows_only(answer: AnswerParts) -> bool {
    answer.applied
        && !(answer.replayed || answer.erases || answer.adapter || answer.reserved || answer.cancels)
}

/// Whether a record holds its rows and nothing else.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> is_bare(record),
))]
pub(super) fn records_rows_only(record: RecordParts) -> bool {
    !(record.metadata || record.dated || record.framed || record.appended)
}

/// Whether a batch has one effect for each row that it names, and names one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (rows > 0 && effects == rows),
))]
pub(super) fn one_effect_each(effects: usize, rows: usize) -> bool {
    rows != 0 && effects == rows
}

/// Whether the judge can check a guard again in memory. `of_table` says that it names a version of a row of the table that is
/// written.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (unchanged || of_table),
))]
pub(super) fn is_rebindable_guard(unchanged: bool, of_table: bool) -> bool {
    unchanged || of_table
}

/// Two sizes together.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == capped(left + right),
))]
pub(super) fn capped_sum(left: usize, right: usize) -> usize {
    if left > usize::MAX - right { usize::MAX } else { left + right }
}

/// A size that was counted in 64 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == capped(bytes as int),
))]
pub(super) fn capped_size(bytes: u64) -> usize {
    if bytes > usize::MAX as u64 { usize::MAX } else { bytes as usize }
}

/// What a batch records: its request, its submit frame, its rows and the names it holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == capped(request + frame + rows + named),
))]
pub(super) fn recorded_size(request: usize, frame: usize, rows: u64, named: usize) -> usize {
    capped_sum(capped_sum(capped_sum(request, frame), capped_size(rows)), named)
}

/// Whether a staged prefix proves a guard that looks back to `since`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> since <= through,
))]
pub(super) fn proves_since(since: u64, through: u64) -> bool {
    since <= through
}

/// Whether a staged prefix proves more than the one that is held.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> through > held,
))]
pub(super) fn proves_more(through: u64, held: u64) -> bool {
    through > held
}

/// What an erase of exact versions takes of the ledger: the row, and each version as a mask and as a boundary.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == capped(1 + 2 * versions),
))]
pub(super) fn version_subjects(versions: usize) -> usize {
    capped_sum(1, capped_sum(versions, versions))
}

/// The entries of an erase: one, and one more that names the last rows where it leaves some to later records.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == once_or_twice(owes_rows),
))]
pub(super) fn entry_count(owes_rows: bool) -> usize {
    if owes_rows { 2 } else { 1 }
}

/// The entries with a custody dependency.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if custody { once_or_twice(owes_rows) } else { 0 },
))]
pub(super) fn custody_count(custody: bool, owes_rows: bool) -> usize {
    if custody { entry_count(owes_rows) } else { 0 }
}

/// The erases that an entry resolves. The entry that names the last rows resolves its erase once more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == capped(resolved + if owes_rows { 1int } else { 0int }),
))]
pub(super) fn resolution_count(resolved: usize, owes_rows: bool) -> usize {
    if owes_rows { capped_sum(resolved, 1) } else { resolved }
}

/// What is known of the erases that name their rows in several entries.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == capped(resolved + if owes_rows { 2int } else { 0int }),
))]
pub(super) fn part_count(resolved: usize, owes_rows: bool) -> usize {
    if owes_rows { capped_sum(resolved, 2) } else { resolved }
}
