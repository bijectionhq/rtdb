//! What a reduction of a series may ask, and which cells its answer may hold.
//!
//! `verification/verus/w40_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::series_axis::Method;

/// What one cell of an answer holds, as far as a reduction constrains it.
#[derive(Clone, Copy)]
pub(super) enum Cell {
    Null,
    Int(i64),
    Float,
    Decimal,
    Text,
    /// An instant in microseconds.
    At(i64),
    Other,
}

/// What a measure of a pane answers.
#[derive(Clone, Copy)]
pub(super) enum Wants {
    /// A count of the samples of a pane that is answered, so there is one.
    Positive,
    /// A count that may find none.
    Natural,
    /// The text of an exact sum.
    Exact,
    Number,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn numeric(cell: Cell) -> bool {
    cell is Null || cell is Int || cell is Float || cell is Decimal
}

pub(super) open spec fn fitting(wants: Wants, cell: Cell) -> bool {
    match wants {
        Wants::Positive => match cell { Cell::Int(count) => count > 0, _ => false },
        Wants::Natural => match cell { Cell::Int(count) => count >= 0, _ => false },
        Wants::Exact => cell is Null || cell is Text,
        Wants::Number => numeric(cell),
    }
}

/// A reading at `at` says by its number which of the samples around it decided it, and names those samples alone.
pub(super) open spec fn reads(method: Method, at: int, gap: int, value: Cell, basis: int, before: Cell, after: Cell) -> bool {
    numeric(value) && match (before, after) {
        (Cell::Null, Cell::Null) => basis == 0 && value is Null,
        (Cell::At(one), Cell::At(other)) => (basis == 1 && one == at && other == at)
            || (basis == 4 && method is Linear && one < at < other && other - one <= gap && (value is Null || value is Float)),
        (Cell::At(one), Cell::Null) => basis == 2 && method is Previous && one < at && at - one < gap,
        (Cell::Null, Cell::At(other)) => basis == 3 && method is Next && at < other && other - at < gap,
        _ => false,
    }
}
}

/// Whether a reduction may bound the span of its frames so. Only one over frames has a span to bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (span matches Some(span) && (!frames || span < 0)),
))]
pub(super) fn takes_span(span: Option<i64>, frames: bool) -> bool {
    match span {
        Some(span) => frames && span >= 0,
        None => true,
    }
}

/// Whether a fold takes `count` measures of the `most` that one may have.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 1 <= count <= most))]
pub(super) fn is_measured(count: usize, most: usize) -> bool {
    count > 0 && count <= most
}

/// A fold reads one series at one known place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (ids == 1 && places == Some(1))))]
pub(super) fn is_one_series(ids: usize, places: Option<usize>) -> bool {
    ids == 1 && matches!(places, Some(1))
}

/// The selected window must cover exactly the support of the reduction.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (from == support.0 && to == Some(support.1))))]
pub(super) fn is_support(from: i64, to: Option<i64>, support: (i64, i64)) -> bool {
    from == support.0 && match to { Some(end) => end == support.1, None => false }
}

/// Whether a selection of `ids` series at `places` places over `window` is all that a reduction with this support reads.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ids == 1 && places == Some(1)
        && (window matches Some(window) && window.0 == support.0 && window.1 == Some(support.1))),
))]
pub(super) fn selects_support(
    ids: usize, places: Option<usize>, window: Option<(i64, Option<i64>)>, support: (i64, i64),
) -> bool {
    match window {
        Some((from, to)) => is_one_series(ids, places) && is_support(from, to, support),
        None => false,
    }
}

/// Whether `groups` groups answer each of the `asked` instants. Buckets ask for none, because an empty pane has no group.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (asked matches Some(asked) && groups != asked)))]
pub(super) fn answers_every(asked: Option<usize>, groups: usize) -> bool {
    match asked {
        Some(asked) => groups == asked,
        None => true,
    }
}

/// What `rows` rows of `row` bytes each are charged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires rows * row <= u64::MAX,
    ensures out == rows * row,
))]
pub(super) fn rows_bytes(rows: usize, row: u64) -> u64 {
    rows as u64 * row
}

/// Whether a group at `at` comes strictly after the one before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (last matches Some(last) && at <= last)))]
pub(super) fn follows(last: Option<i64>, at: i64) -> bool {
    match last {
        Some(last) => last < at,
        None => true,
    }
}

/// Whether a window of `span` panes that starts at the edge `start` ends at one of the `edges`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> start + span < edges))]
pub(super) fn ends_inside(start: usize, span: usize, edges: usize) -> bool {
    span < edges && start < edges - span
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> numeric(cell)))]
pub(super) fn is_numeric(cell: Cell) -> bool {
    match cell {
        Cell::Null | Cell::Int(_) | Cell::Float | Cell::Decimal => true,
        Cell::Text | Cell::At(_) | Cell::Other => false,
    }
}

/// Whether a cell can answer a measure.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> fitting(wants, cell)))]
pub(super) fn fits(wants: Wants, cell: Cell) -> bool {
    match wants {
        Wants::Positive => match cell { Cell::Int(count) => count > 0, _ => false },
        Wants::Natural => match cell { Cell::Int(count) => count >= 0, _ => false },
        Wants::Exact => match cell { Cell::Null | Cell::Text => true, _ => false },
        Wants::Number => is_numeric(cell),
    }
}

/// The microseconds from one instant to a later one. Two instants can be further apart than an `i64` says.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= to,
    ensures out == to - from,
))]
pub(super) fn distance(from: i64, to: i64) -> u64 {
    (to as i128 - from as i128) as u64
}

/// Whether the four cells of a reading at `at` belong together. `gap` is the longest that a sample is held.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> reads(method, at as int, gap as int, value, basis as int, before, after),
))]
pub(super) fn is_reading(method: Method, at: i64, gap: u64, value: Cell, basis: i64, before: Cell, after: Cell) -> bool {
    if !is_numeric(value) { return false; }
    match (before, after) {
        (Cell::Null, Cell::Null) => basis == 0 && match value { Cell::Null => true, _ => false },
        (Cell::At(one), Cell::At(other)) => if basis == 1 {
            one == at && other == at
        } else {
            basis == 4 && match method { Method::Linear => true, Method::Previous | Method::Next => false }
                && one < at && at < other && distance(one, other) <= gap
                && match value { Cell::Null | Cell::Float => true, _ => false }
        },
        (Cell::At(one), Cell::Null) => basis == 2
            && match method { Method::Previous => true, Method::Next | Method::Linear => false }
            && one < at && distance(one, at) < gap,
        (Cell::Null, Cell::At(other)) => basis == 3
            && match method { Method::Next => true, Method::Previous | Method::Linear => false }
            && at < other && distance(at, other) < gap,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> supported && (asked matches Some(n) ==> n == groups),
))]
pub(super) fn group_count(supported: bool, asked: Option<usize>, groups: usize) -> bool {
    supported && answers_every(asked, groups)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (start matches Ok(i) && i + span < edges && cells == measures),
))]
pub(super) fn pane_shape(start: Result<usize, usize>, span: usize, edges: usize, cells: usize, measures: usize) -> bool {
    match start {
        Ok(i) => ends_inside(i, span, edges) && cells == measures,
        Err(_) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> expected == Some(at),
))]
pub(super) fn grid_cell(expected: Option<i64>, at: i64) -> bool {
    match expected { Some(t) => t == at, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> records != Some(0u64) && samples != Some(0u64) && bytes != Some(0u64),
))]
pub(super) fn positive_limits(records: Option<u64>, samples: Option<u64>, bytes: Option<u64>) -> bool {
    !matches!(records, Some(0)) && !matches!(samples, Some(0)) && !matches!(bytes, Some(0))
}
