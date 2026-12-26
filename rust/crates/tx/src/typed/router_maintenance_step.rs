//! When a place is trained, which rows a sample keeps, and what is next for a model.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a bounded sample does with one more row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum SampleStep {
    Take,
    /// It goes in the place of the last one of the sample.
    Replace,
    Leave,
}

/// What stands of a generation before its projection is looked for.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Phase {
    /// It serves with a calibration, and no later one can be measured.
    Finished,
    /// It can never be calibrated.
    Spent,
    Open,
}

/// What is next for a generation that is not active yet.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum StagedStep {
    Activate,
    AwaitFlush,
    Wait,
}

/// What an entry of the flat section is to a training.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum EntryKind {
    Vector,
    /// A null or a residual value, which has no coordinates.
    Exception,
    Invalid,
}

#[cfg(verus_keep_ghost)]
verus! {
/// Rows below a floor are not kept: not at the time of the lifecycle row, or not at the version of the activation.
pub open spec fn below_floor(written: int, floor_time: int, at: int, floor: int) -> bool {
    written < floor_time || at < floor
}

pub open spec fn flat(rows: int, most: int) -> bool {
    rows <= most
}

pub open spec fn capped(bytes: int) -> int {
    if bytes <= u64::MAX as int { bytes } else { u64::MAX as int }
}
}

/// The rows of a place once one more was read. The count stops at its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures rows < usize::MAX ==> out as int == rows as int + 1, rows == usize::MAX ==> out == rows,
))]
pub(super) fn count_row(rows: usize) -> usize {
    if rows < usize::MAX { rows + 1 } else { rows }
}

/// `nearer` says that the row comes before the last one of the sample.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Take <==> held < limit,
        out is Replace <==> (held >= limit && nearer),
))]
pub(super) fn sample_step(held: usize, limit: usize, nearer: bool) -> SampleStep {
    if held < limit {
        SampleStep::Take
    } else if nearer {
        SampleStep::Replace
    } else {
        SampleStep::Leave
    }
}

/// Whether a generation counts as serving its place. One that no pass has read yet does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> read != Some(false),
))]
pub(super) fn may_serve(read: Option<bool>) -> bool {
    match read {
        Some(serves) => serves,
        None => true,
    }
}

/// Whether a section is the one that a model was trained for, over the same definition of its table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (table && projection && generation == trained),
))]
pub(super) fn same_section(table: bool, projection: bool, generation: u64, trained: u64) -> bool {
    table && projection && generation == trained
}

/// Whether a search reads all `rows` of a place, so that it needs no model. A count can be below zero while an erase is
/// not yet reflected.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> flat(rows as int, most as int),
))]
pub(super) fn searched_flat(rows: i128, most: usize) -> bool {
    rows <= most as i128
}

/// Whether a large place is trained: nothing serves it, and the pause after an erase is over.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!maintained && rested),
))]
pub(super) fn needs_model(maintained: bool, rested: bool) -> bool {
    !maintained && rested
}

/// Whether the history no longer keeps the rows at the activation of a model.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> below_floor(written as int, floor_time as int, at as int, floor as int),
))]
pub(super) fn activation_lost(written: i64, floor_time: i64, at: u64, floor: u64) -> bool {
    written < floor_time || at < floor
}

/// `own` says that this owner measured the calibration, `lost` that its activation can be read no more, and `calibrated` that
/// some owner measured one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Finished <==> (own || (lost && calibrated)),
        out is Spent <==> (!own && lost && !calibrated),
))]
pub(super) fn phase(own: bool, lost: bool, calibrated: bool) -> Phase {
    if own || (lost && calibrated) {
        Phase::Finished
    } else if lost {
        Phase::Spent
    } else {
        Phase::Open
    }
}

/// A generation is activated once every file holds its section. Until then only rows without a file are worth a wait.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Activate <==> covered,
        out is AwaitFlush <==> (!covered && unflushed),
))]
pub(super) fn staged_step(covered: bool, unflushed: bool) -> StagedStep {
    if covered {
        StagedStep::Activate
    } else if unflushed {
        StagedStep::AwaitFlush
    } else {
        StagedStep::Wait
    }
}

/// The flat section has generation zero, and `exceptions` marks the values without coordinates.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Vector <==> generation == 0,
        out is Exception <==> (generation != 0 && generation == exceptions),
))]
pub(super) fn entry_kind(generation: u64, exceptions: u64) -> EntryKind {
    if generation == 0 {
        EntryKind::Vector
    } else if generation == exceptions {
        EntryKind::Exception
    } else {
        EntryKind::Invalid
    }
}

/// About what the vectors of a sample take: 24 bytes for each component.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == capped((points as int * dimensions as int) * 24),
))]
pub(super) fn sample_bytes(points: u64, dimensions: u64) -> u64 {
    match points.checked_mul(dimensions) {
        Some(components) => if components <= u64::MAX / 24 { components * 24 } else { u64::MAX },
        None => u64::MAX,
    }
}

/// What the erasure units of one sampled row take.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == capped(64 * (units as int)),
))]
pub(super) fn unit_bytes(units: u64) -> u64 {
    if units <= u64::MAX / 64 { units * 64 } else { u64::MAX }
}

/// What a count of one more place takes, its name with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == capped(name as int + entry as int),
))]
pub(super) fn place_bytes(name: u64, entry: u64) -> u64 {
    if name <= u64::MAX - entry { name + entry } else { u64::MAX }
}

/// How many entries a count of places goes on by. It always goes on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= 1, in_place >= 1 ==> out == in_place,
))]
pub(super) fn entries_seen(in_place: usize) -> usize {
    if in_place == 0 { 1 } else { in_place }
}

/// Whether the table that a model was trained on still stands, under the same definition.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!dropped && generation == trained),
))]
pub(super) fn table_stands(dropped: bool, generation: u64, trained: u64) -> bool {
    !dropped && generation == trained
}

/// Whether one record names all the models that it may.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> named >= most,
))]
pub(super) fn names_enough(named: usize, most: usize) -> bool {
    named >= most
}
